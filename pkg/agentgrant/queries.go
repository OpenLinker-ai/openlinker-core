package agentgrant

import (
	"context"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/labstack/echo/v4"

	"github.com/OpenLinker-ai/openlinker-core/pkg/agentpresence"
	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
)

const grantStopStates = `, descendants(grant_id,run_id) AS (
            SELECT b.grant_id,b.run_id FROM run_authorization_basis b JOIN focused g ON g.id=b.grant_id WHERE g.status='revoked'
            UNION
            SELECT tree.grant_id,d.child_run_id FROM descendants tree JOIN run_delegations d ON d.parent_run_id=tree.run_id
        ), states AS (
            SELECT tree.grant_id,CASE
                WHEN bool_or(c.state IN ('failed','unsupported','unconfirmed') OR
                  (c.id IS NULL AND (r.status='running' OR (r.latest_attempt_id IS NOT NULL AND attempt.finished_at IS NULL)))) THEN 'unknown'
                WHEN bool_or(c.state IN ('requested','delivered','stopping')) THEN 'requested'
                ELSE 'stopped' END AS stop_status
            FROM descendants tree JOIN runs r ON r.id=tree.run_id
            LEFT JOIN run_attempts attempt ON attempt.id=r.latest_attempt_id
            LEFT JOIN run_cancellations c ON c.run_id=r.id
            GROUP BY tree.grant_id
        )`

func RevokedStopStates(ctx context.Context, tx pgx.Tx, owner uuid.UUID, grants []uuid.UUID) (map[uuid.UUID]string, error) {
	result := map[uuid.UUID]string{}
	if len(grants) == 0 {
		return result, nil
	}
	rows, err := tx.Query(ctx, `WITH RECURSIVE focused AS (
            SELECT g.id,g.status FROM collaboration_grants g
            JOIN agents a ON a.id=g.resource_id AND a.creator_id=g.owner_id
            WHERE g.id=ANY($1::uuid[]) AND g.owner_id=$2 AND g.status='revoked'
        )`+grantStopStates+` SELECT grant_id,stop_status FROM states`, grants, owner)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id uuid.UUID
		var state string
		if err := rows.Scan(&id, &state); err != nil {
			return nil, err
		}
		result[id] = state
	}
	return result, rows.Err()
}

func loadGrants(ctx context.Context, tx pgx.Tx, id, owner uuid.UUID, only *uuid.UUID) ([]Grant, error) {
	rows, err := tx.Query(ctx, `WITH RECURSIVE focused AS (
            SELECT g.id,g.resource_id,g.role,g.status,g.version,g.created_at,g.expires_at,g.short_code,g.grantee_id
            FROM collaboration_grants g WHERE g.resource_id=$1 AND g.owner_id=$2 AND ($3::uuid IS NULL OR g.id=$3)
            ORDER BY CASE g.status WHEN 'pending' THEN 1 WHEN 'active' THEN 2 WHEN 'invited' THEN 3 ELSE 4 END,g.created_at DESC,g.id
            LIMIT 200
        )`+grantStopStates+`
        SELECT g.id,g.resource_id,g.role,g.status,g.version,g.created_at,g.expires_at,
               CASE WHEN g.status='pending' AND g.expires_at>clock_timestamp() THEN g.short_code END,u.id,
               COALESCE(u.display_name,''),COALESCE(u.email,''),COALESCE(states.stop_status,'')
        FROM focused g LEFT JOIN users u ON u.id=g.grantee_id LEFT JOIN states ON states.grant_id=g.id
        ORDER BY CASE g.status WHEN 'pending' THEN 1 WHEN 'active' THEN 2 WHEN 'invited' THEN 3 ELSE 4 END,g.created_at DESC,g.id`,
		id, owner, only)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Grant, error) {
		var g Grant
		var applicant Applicant
		var uid *uuid.UUID
		err := row.Scan(&g.ID, &g.AgentID, &g.Role, &g.Status, &g.Version, &g.CreatedAt, &g.ExpiresAt, &g.ShortCode, &uid, &applicant.Name, &applicant.Email, &g.StopStatus)
		if uid != nil {
			applicant.ID = *uid
			g.Applicant = &applicant
		}
		return g, err
	})
}

func (h *Handler) list(c echo.Context) error {
	id, owner, err := ownerPath(c)
	if err != nil {
		return err
	}
	return h.change(c, http.StatusOK, func(ctx context.Context, tx pgx.Tx) (any, error) {
		if err := lockAgent(ctx, tx, id, owner, false); err != nil {
			return nil, err
		}
		if err := expire(ctx, tx, id); err != nil {
			return nil, err
		}
		grants, err := loadGrants(ctx, tx, id, owner, nil)
		return map[string]any{"items": grants}, err
	})
}

const MissingFeature = "missing_feature"

func ConnectionState(row db.AgentConnectionSummary, requiresGrant bool) string {
	if requiresGrant && row.AttachedSessions > 0 && row.CollaborationSessions == 0 {
		return MissingFeature
	}
	summary := agentpresence.Summary{AttachedSessions: row.AttachedSessions, AcceptingSessions: row.AcceptingSessions, FreeSessions: row.FreeSessions}
	if requiresGrant {
		summary = agentpresence.Summary{AttachedSessions: row.CollaborationSessions, AcceptingSessions: row.CollaborationAccepting, FreeSessions: row.CollaborationFree}
	}
	return summary.State()
}

type SharedAgent struct {
	ID               uuid.UUID `json:"id"`
	Slug             string    `json:"slug"`
	Name             string    `json:"name"`
	Description      string    `json:"description"`
	Role             string    `json:"role"`
	ConnectionMode   string    `json:"connection_mode"`
	GrantID          uuid.UUID `json:"grant_id"`
	GrantVersion     int64     `json:"grant_version"`
	CanRun           bool      `json:"can_run"`
	ConnectionStatus string    `json:"connection_status,omitempty"`
}

func (h *Handler) shared(c echo.Context) error {
	p := auth.PrincipalFrom(c)
	if !p.WebSession() && !(userToken(p) && p.HasPermission("agents:read", "agent")) {
		return hidden()
	}
	ctx := c.Request().Context()
	slug := c.Param("slug")
	rows, err := h.pool.Query(ctx, `SELECT a.id,a.slug,a.name,a.description,g.role,a.connection_mode,g.id,g.version,
        a.visibility,COALESCE(s.invitations_enabled,false)
        FROM collaboration_grants g JOIN agents a ON a.id=g.resource_id AND a.creator_id=g.owner_id
        LEFT JOIN agent_owner_settings s ON s.agent_id=a.id
        WHERE g.grantee_id=$1 AND g.status='active' AND a.lifecycle_status='active' AND NOT a.browser_execution_profile
           AND NOT EXISTS (SELECT 1 FROM runtime_agent_execution_profiles ep WHERE ep.agent_id=a.id AND ep.execution_profile='browser')
           AND ($2::text='' OR a.slug=$2) ORDER BY a.name,a.id`, p.UserID, slug)
	if err != nil {
		return translate(err)
	}
	defer rows.Close()
	items := make([]SharedAgent, 0)
	var ids []uuid.UUID
	requiresGrant := make(map[uuid.UUID]bool)
	for rows.Next() {
		var a SharedAgent
		var visibility string
		var enabled bool
		if err := rows.Scan(&a.ID, &a.Slug, &a.Name, &a.Description, &a.Role, &a.ConnectionMode, &a.GrantID, &a.GrantVersion, &visibility, &enabled); err != nil {
			return translate(err)
		}
		if !canRead(p, a.ID, Reference{ID: a.GrantID, Version: a.GrantVersion}) {
			continue
		}
		a.CanRun = enabled && h.cfg.AgentSharingMode == "on" && canCall(p, a.ID)
		if visibility != "private" {
			a.CanRun = p.Allows("agents:run", "agent", &a.ID)
		}
		if a.ConnectionMode == "runtime" {
			ids = append(ids, a.ID)
			requiresGrant[a.ID] = visibility == "private"
		}
		items = append(items, a)
	}
	if err = rows.Err(); err != nil {
		return translate(err)
	}
	if len(ids) > 0 {
		records, err := db.New(h.pool).ListAgentConnectionSummaries(ctx, ids)
		if err != nil {
			return translate(err)
		}
		states := make(map[uuid.UUID]string, len(records))
		for _, record := range records {
			states[record.AgentID] = ConnectionState(record, requiresGrant[record.AgentID])
		}
		for i := range items {
			items[i].ConnectionStatus = states[items[i].ID]
		}
	}
	if slug != "" {
		if len(items) != 1 {
			return hidden()
		}
		return c.JSON(http.StatusOK, items[0])
	}
	return c.JSON(http.StatusOK, map[string]any{"items": items})
}

func (h *Handler) manager(c echo.Context, query func(context.Context, pgx.Tx, uuid.UUID) (any, error)) error {
	p := auth.PrincipalFrom(c)
	id, err := uuid.Parse(c.Param("agentId"))
	if err != nil || (!p.WebSession() && !(userToken(p) && p.Allows("runs:read", "run", nil) && p.Allows("agents:read", "agent", &id))) {
		return hidden()
	}
	return h.change(c, http.StatusOK, func(ctx context.Context, tx pgx.Tx) (any, error) {
		var ref Reference
		err := tx.QueryRow(ctx, `SELECT g.id,g.version FROM collaboration_grants g
            JOIN agents a ON a.id=g.resource_id AND a.creator_id=g.owner_id
            WHERE g.resource_id=$1 AND g.grantee_id=$2 AND g.status='active' AND g.role='manager'
              AND a.lifecycle_status='active' AND NOT a.browser_execution_profile
           AND NOT EXISTS (SELECT 1 FROM runtime_agent_execution_profiles ep WHERE ep.agent_id=a.id AND ep.execution_profile='browser') FOR SHARE OF g`, id, p.UserID).Scan(&ref.ID, &ref.Version)
		if err != nil {
			return nil, err
		}
		if !canRead(p, id, ref) {
			return nil, hidden()
		}
		items, err := query(ctx, tx, id)
		return map[string]any{"items": items}, err
	})
}

type runSummary struct {
	Status     string     `json:"status"`
	StartedAt  time.Time  `json:"started_at"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	CallerID   uuid.UUID  `json:"caller_id"`
	DurationMS *int32     `json:"duration_ms,omitempty"`
	ErrorCode  *string    `json:"error_code,omitempty"`
}

func (h *Handler) runs(c echo.Context) error {
	return h.manager(c, func(ctx context.Context, tx pgx.Tx, id uuid.UUID) (any, error) {
		rows, err := tx.Query(ctx, `SELECT status,started_at,finished_at,user_id,duration_ms,error_code
            FROM runs r WHERE r.agent_id=$1
            AND NOT EXISTS (SELECT 1 FROM workflow_private_children k WHERE k.run_id=r.id)
            ORDER BY r.started_at DESC,r.id DESC LIMIT 100`, id)
		if err != nil {
			return nil, err
		}
		return pgx.CollectRows(rows, pgx.RowToStructByPos[runSummary])
	})
}

type alertSummary struct {
	AlertType       string     `json:"alert_type"`
	Recovered       bool       `json:"recovered"`
	CreatedAt       time.Time  `json:"created_at"`
	RecoveredAt     *time.Time `json:"recovered_at,omitempty"`
	OccurrenceCount int        `json:"occurrence_count"`
}

func (h *Handler) alerts(c echo.Context) error {
	return h.manager(c, func(ctx context.Context, tx pgx.Tx, id uuid.UUID) (any, error) {
		rows, err := tx.Query(ctx, `SELECT a.alert_type,recovery.at IS NOT NULL,a.created_at,recovery.at,COALESCE(n.occurrence_count,1)
            FROM agent_availability_alerts a
            LEFT JOIN notifications n ON n.source_alert_id=a.id
            LEFT JOIN LATERAL (
                SELECT min(r.updated_at) AS at FROM agent_availability_alerts r
                WHERE r.agent_id=a.agent_id AND r.alert_type='availability_recovered' AND r.updated_at>=a.updated_at
            ) recovery ON true
            WHERE a.agent_id=$1 ORDER BY a.created_at DESC,a.id DESC LIMIT 100`, id)
		if err != nil {
			return nil, err
		}
		return pgx.CollectRows(rows, pgx.RowToStructByPos[alertSummary])
	})
}
