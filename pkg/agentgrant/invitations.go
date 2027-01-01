package agentgrant

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/labstack/echo/v4"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/notification"
)

type invitationPreview struct {
	AgentID   uuid.UUID `json:"agent_id"`
	Name      string    `json:"name"`
	Slug      string    `json:"slug"`
	Role      string    `json:"role"`
	ExpiresAt time.Time `json:"expires_at"`
	ownerID   uuid.UUID
	grantID   uuid.UUID
}

func serializeChanges(ctx context.Context, tx pgx.Tx, agentID uuid.UUID) error {
	_, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended('collaboration:' || $1::text, 0))", agentID.String())
	return err
}

func lockAgent(ctx context.Context, tx pgx.Tx, agentID, ownerID uuid.UUID, admit bool) error {
	if err := serializeChanges(ctx, tx, agentID); err != nil {
		return err
	}
	return checkAgent(ctx, tx, agentID, ownerID, admit)
}

func checkAgent(ctx context.Context, tx pgx.Tx, agentID, ownerID uuid.UUID, admit bool) error {
	var enabled bool
	err := tx.QueryRow(ctx, `SELECT a.lifecycle_status='active' AND NOT a.browser_execution_profile
        AND NOT EXISTS (SELECT 1 FROM runtime_agent_execution_profiles ep WHERE ep.agent_id=a.id AND ep.execution_profile='browser')
        FROM agents a WHERE a.id=$1 AND a.creator_id=$2 FOR SHARE`, agentID, ownerID).Scan(&enabled)
	if err != nil {
		return err
	}
	if admit {
		if !enabled {
			return httpx.Conflict("此 Agent 暂不支持协作邀请")
		}
		err = tx.QueryRow(ctx, `SELECT invitations_enabled FROM agent_owner_settings WHERE agent_id=$1 FOR SHARE`, agentID).Scan(&enabled)
		if errors.Is(err, pgx.ErrNoRows) || (err == nil && !enabled) {
			return httpx.Conflict("请先开启协作邀请")
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func expire(ctx context.Context, tx pgx.Tx, id uuid.UUID) error {
	_, err := tx.Exec(ctx, `UPDATE collaboration_grants
        SET status='expired',token_hash=NULL,expired_at=clock_timestamp(),version=version+1
        WHERE resource_id=$1 AND status IN ('invited','pending') AND expires_at<=clock_timestamp()`, id)
	return err
}

func chargeLimit(ctx context.Context, tx pgx.Tx, key string, limit int) error {
	var n int
	err := tx.QueryRow(ctx, `INSERT INTO collaboration_rate_limits AS l(key,hits,expires_at)
        VALUES($1,1,clock_timestamp()+interval '1 hour')
        ON CONFLICT(key) DO UPDATE SET
            hits=CASE WHEN l.expires_at<=clock_timestamp() THEN 1 ELSE l.hits+1 END,
            expires_at=CASE WHEN l.expires_at<=clock_timestamp() THEN clock_timestamp()+interval '1 hour' ELSE l.expires_at END
        RETURNING hits`, key).Scan(&n)
	if err != nil {
		return err
	}
	if n > limit {
		return httpx.NewError(http.StatusTooManyRequests, "INVITATION_RATE_LIMITED", "本小时邀请次数已达上限")
	}
	return nil
}

func (h *Handler) invite(c echo.Context) error {
	id, owner, err := ownerPath(c)
	if err != nil {
		return err
	}
	var body struct {
		Role string `json:"role"`
	}
	if err = read(c, &body); err != nil {
		return err
	}
	if body.Role != "caller" && body.Role != "manager" {
		return httpx.Unprocessable("邀请角色无效")
	}
	return h.change(c, http.StatusCreated, func(ctx context.Context, tx pgx.Tx) (any, error) {
		if err := lockAgent(ctx, tx, id, owner, true); err != nil {
			return nil, err
		}
		if err := h.admitting(); err != nil {
			return nil, err
		}
		if err := expire(ctx, tx, id); err != nil {
			return nil, err
		}
		if err := chargeLimit(ctx, tx, "owner:"+owner.String(), 60); err != nil {
			return nil, err
		}
		if err := chargeLimit(ctx, tx, "agent:"+id.String(), 20); err != nil {
			return nil, err
		}
		var open, active int
		if err := tx.QueryRow(ctx, `SELECT count(*) FILTER (WHERE status IN ('invited','pending')),count(*) FILTER (WHERE status='active')
            FROM collaboration_grants WHERE resource_id=$1`, id).Scan(&open, &active); err != nil {
			return nil, err
		}
		if open >= 20 || active >= 50 {
			return nil, httpx.Conflict("此 Agent 的邀请或协作者数量已达上限")
		}
		var random [32]byte
		if _, err := rand.Read(random[:]); err != nil {
			return nil, err
		}
		token := base64.RawURLEncoding.EncodeToString(random[:])
		digest := sha256.Sum256([]byte(token))
		var grant Grant
		err := tx.QueryRow(ctx, `INSERT INTO collaboration_grants(resource_id,owner_id,role,token_hash)
            VALUES($1,$2,$3,$4) RETURNING id,resource_id,role,status,version,created_at,expires_at`, id, owner, body.Role, digest[:]).
			Scan(&grant.ID, &grant.AgentID, &grant.Role, &grant.Status, &grant.Version, &grant.CreatedAt, &grant.ExpiresAt)
		if err != nil {
			return nil, err
		}
		return map[string]any{"grant": grant, "token": token}, nil
	})
}

func invitationInput(c echo.Context) (uuid.UUID, []byte, error) {
	p := auth.PrincipalFrom(c)
	if !p.WebSession() {
		return uuid.Nil, nil, hidden()
	}
	var body struct {
		Token string `json:"token"`
	}
	if err := read(c, &body); err != nil {
		return uuid.Nil, nil, err
	}
	if len(body.Token) != 43 {
		return uuid.Nil, nil, hidden()
	}
	digest := sha256.Sum256([]byte(body.Token))
	return p.UserID, digest[:], nil
}

func lookup(ctx context.Context, q db.DBTX, digest []byte) (invitationPreview, error) {
	var view invitationPreview
	err := q.QueryRow(ctx, `SELECT g.id,g.owner_id,g.resource_id,a.name,a.slug,g.role,g.expires_at
        FROM collaboration_grants g JOIN agents a ON a.id=g.resource_id AND a.creator_id=g.owner_id
        JOIN agent_owner_settings s ON s.agent_id=a.id AND s.invitations_enabled
        WHERE g.token_hash=$1 AND g.status='invited' AND g.expires_at>clock_timestamp()
           AND a.lifecycle_status='active' AND NOT a.browser_execution_profile
           AND NOT EXISTS (SELECT 1 FROM runtime_agent_execution_profiles ep WHERE ep.agent_id=a.id AND ep.execution_profile='browser')`, digest).
		Scan(&view.grantID, &view.ownerID, &view.AgentID, &view.Name, &view.Slug, &view.Role, &view.ExpiresAt)
	return view, err
}

func (h *Handler) preview(c echo.Context) error {
	_, digest, err := invitationInput(c)
	if err != nil {
		return err
	}
	view, err := lookup(c.Request().Context(), h.pool, digest)
	if err != nil {
		return translate(err)
	}
	return c.JSON(http.StatusOK, view)
}

type pendingInvitation struct {
	ID          uuid.UUID `json:"id"`
	Role        string    `json:"role"`
	ApplicantID uuid.UUID `json:"applicant_id"`
	ShortCode   string    `json:"short_code"`
	ExpiresAt   time.Time `json:"expires_at"`
}

func (h *Handler) pendingInvitations(c echo.Context) error {
	p := auth.PrincipalFrom(c)
	req := c.Request()
	if !p.WebSession() || req.URL.RawQuery != "" || req.ContentLength != 0 || len(req.TransferEncoding) != 0 {
		return hidden()
	}
	rows, err := h.pool.Query(req.Context(), `SELECT g.id, g.role, g.grantee_id, g.short_code, g.expires_at
        FROM collaboration_grants g
        JOIN users u ON u.id=g.grantee_id AND u.disabled_at IS NULL AND u.deleted_at IS NULL AND u.token_version=$2
        JOIN users owner ON owner.id=g.owner_id AND owner.disabled_at IS NULL AND owner.deleted_at IS NULL
        JOIN agents a ON a.id=g.resource_id AND a.creator_id=g.owner_id
        JOIN agent_owner_settings s ON s.agent_id=a.id AND s.invitations_enabled
        WHERE g.grantee_id=$1 AND g.status='pending' AND g.expires_at>clock_timestamp()
          AND a.lifecycle_status='active' AND NOT a.browser_execution_profile
          AND NOT EXISTS (SELECT 1 FROM runtime_agent_execution_profiles ep WHERE ep.agent_id=a.id AND ep.execution_profile='browser')
        ORDER BY g.applied_at DESC, g.id`, p.UserID, *p.JWTTokenVersion)
	if err != nil {
		return translate(err)
	}
	items, err := pgx.CollectRows(rows, pgx.RowToStructByPos[pendingInvitation])
	if err != nil {
		return translate(err)
	}
	return c.JSON(http.StatusOK, map[string]any{"items": items})
}

func notice(ctx context.Context, tx pgx.Tx, id, recipient uuid.UUID, kind string) error {
	return notification.Record(ctx, db.New(tx), notification.Occurrence{
		UserID: recipient, Kind: kind, ResourceType: "agent", ResourceID: id,
		MergeKey: "agent:" + id.String() + ":" + kind,
	})
}

func (h *Handler) apply(c echo.Context) error {
	who, digest, err := invitationInput(c)
	if err != nil {
		return err
	}
	if err = h.admitting(); err != nil {
		return err
	}
	return h.change(c, http.StatusOK, func(ctx context.Context, tx pgx.Tx) (any, error) {
		view, err := lookup(ctx, tx, digest)
		if err != nil {
			return nil, err
		}
		if who == view.ownerID {
			return nil, httpx.Conflict("不能申请自己的 Agent")
		}
		if err = lockAgent(ctx, tx, view.AgentID, view.ownerID, true); err != nil {
			return nil, err
		}
		if err = expire(ctx, tx, view.AgentID); err != nil {
			return nil, err
		}
		var current uuid.UUID
		if err = tx.QueryRow(ctx, `SELECT id FROM collaboration_grants
            WHERE id=$1 AND token_hash=$2 AND status='invited' AND expires_at>clock_timestamp() FOR UPDATE`, view.grantID, digest).Scan(&current); err != nil {
			return nil, err
		}
		var already bool
		if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM collaboration_grants
            WHERE resource_id=$1 AND grantee_id=$2 AND status IN ('pending','active'))
            FROM users WHERE id=$2 AND disabled_at IS NULL AND deleted_at IS NULL FOR SHARE`, view.AgentID, who).Scan(&already); err != nil {
			return nil, err
		}
		if already {
			return nil, httpx.Conflict("你已经申请或获得了该 Agent 的授权")
		}
		n, err := rand.Int(rand.Reader, big.NewInt(1000000))
		if err != nil {
			return nil, err
		}
		var grant Grant
		err = tx.QueryRow(ctx, `UPDATE collaboration_grants SET status='pending',token_hash=NULL,grantee_id=$2,
            applied_at=clock_timestamp(),version=version+1,short_code=$3
            WHERE id=$1 AND status='invited' AND expires_at>clock_timestamp()
            RETURNING id,resource_id,role,status,version,created_at,expires_at,short_code`, current, who, fmt.Sprintf("%06d", n)).
			Scan(&grant.ID, &grant.AgentID, &grant.Role, &grant.Status, &grant.Version, &grant.CreatedAt, &grant.ExpiresAt, &grant.ShortCode)
		if err != nil {
			return nil, err
		}
		return grant, notice(ctx, tx, grant.AgentID, view.ownerID, "collaboration_applied")
	})
}

func (h *Handler) decide(c echo.Context, action string) error {
	id, owner, err := ownerPath(c)
	if err != nil {
		return err
	}
	grantID, err := uuid.Parse(c.Param("grantId"))
	if err != nil {
		return hidden()
	}
	var body struct {
		Version int64 `json:"version"`
	}
	if err = read(c, &body); err != nil {
		return err
	}
	if body.Version < 1 {
		return httpx.Unprocessable("需要授权版本")
	}
	return h.change(c, http.StatusOK, func(ctx context.Context, tx pgx.Tx) (any, error) {
		if err := serializeChanges(ctx, tx, id); err != nil {
			return nil, err
		}
		if action == "confirm" {
			if err := h.admitting(); err != nil {
				return nil, err
			}
		}
		var prior string
		var version int64
		var grantee *uuid.UUID
		var expired bool
		if err := tx.QueryRow(ctx, `SELECT status,version,grantee_id,expires_at<=clock_timestamp()
            FROM collaboration_grants WHERE id=$1 AND resource_id=$2 AND owner_id=$3 FOR UPDATE`, grantID, id, owner).
			Scan(&prior, &version, &grantee, &expired); err != nil {
			return nil, err
		}
		if err := checkAgent(ctx, tx, id, owner, action == "confirm"); err != nil {
			return nil, err
		}
		if version != body.Version || (expired && (prior == "invited" || prior == "pending")) {
			return nil, httpx.Conflict("邀请已过期或状态已更新")
		}
		switch action {
		case "confirm", "decline":
			if prior != "pending" || grantee == nil {
				return nil, httpx.Conflict("申请已处理")
			}
			newStatus, kind := "declined", "collaboration_declined"
			if action == "confirm" {
				newStatus, kind = "active", "collaboration_confirmed"
				var valid bool
				err := tx.QueryRow(ctx, `SELECT disabled_at IS NULL AND deleted_at IS NULL FROM users WHERE id=$1 FOR SHARE`, *grantee).Scan(&valid)
				if err != nil {
					return nil, err
				}
				if !valid {
					return nil, httpx.Conflict("申请账号不可用")
				}
				var count int
				if err = tx.QueryRow(ctx, `SELECT count(*) FROM collaboration_grants WHERE resource_id=$1 AND status='active'`, id).Scan(&count); err != nil {
					return nil, err
				}
				if count >= 50 {
					return nil, httpx.Conflict("协作者数量已达上限")
				}
			}
			tag, err := tx.Exec(ctx, `UPDATE collaboration_grants SET status=$2,version=version+1,decided_by=$3,decided_at=clock_timestamp()
                WHERE id=$1 AND status='pending' AND expires_at>clock_timestamp()`, grantID, newStatus, owner)
			if err != nil {
				return nil, err
			}
			if tag.RowsAffected() != 1 {
				return nil, httpx.Conflict("邀请已过期")
			}
			if err = notice(ctx, tx, id, *grantee, kind); err != nil {
				return nil, err
			}
		case "revoke":
			if prior != "active" && prior != "invited" && prior != "pending" {
				return nil, httpx.Conflict("该授权已失效")
			}
			if prior == "active" {
				if h.canceler == nil {
					return nil, httpx.ServiceUnavailable("协作撤销暂不可用")
				}
				if err := h.canceler.CancelGrantRuns(ctx, tx, owner, grantID); err != nil {
					return nil, err
				}
			}
			if _, err := tx.Exec(ctx, `UPDATE collaboration_grants SET status='revoked',token_hash=NULL,version=version+1,
                revoked_by=$2,revoked_at=clock_timestamp() WHERE id=$1`, grantID, owner); err != nil {
				return nil, err
			}
		default:
			return nil, hidden()
		}
		grants, err := loadGrants(ctx, tx, id, owner, &grantID)
		if err != nil {
			return nil, err
		}
		if len(grants) != 1 {
			return nil, hidden()
		}
		return grants[0], nil
	})
}
