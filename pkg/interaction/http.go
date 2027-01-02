package interaction

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/labstack/echo/v4"
)

type summary struct {
	ID       uuid.UUID `json:"id"`
	Kind     string    `json:"kind"`
	Status   string    `json:"status"`
	Deadline time.Time `json:"deadline"`
}

type detail struct {
	summary
	RunID           uuid.UUID       `json:"run_id"`
	AgentID         uuid.UUID       `json:"agent_id"`
	AttemptID       uuid.UUID       `json:"attempt_id"`
	NodeID          uuid.UUID       `json:"node_id"`
	PolicyVersion   int64           `json:"policy_version"`
	ArgsBinding     string          `json:"args_binding"`
	Tool            string          `json:"tool"`
	Environment     string          `json:"environment"`
	CredentialOwner *uuid.UUID      `json:"credential_owner,omitempty"`
	Prompt          string          `json:"prompt,omitempty"`
	Arguments       *map[string]any `json:"arguments,omitempty"`
	TargetAgentID   string          `json:"target_agent_id,omitempty"`
}

func (s *Service) Register(api *echo.Group, jwt echo.MiddlewareFunc) {
	history := []echo.MiddlewareFunc{private, jwt, webPrincipal}
	api.GET("/interactions/receipts", s.receiptPage, history...)
	api.GET("/interactions/:id/receipt", s.singleReceipt, history...)
	if !s.Enabled() {
		return
	}
	live := []echo.MiddlewareFunc{private, s.ready, jwt, webPrincipal}
	api.GET("/creator/agents/:id/interaction-policy", s.policy, live...)
	api.PUT("/creator/agents/:id/interaction-policy", s.policy, live...)
	api.GET("/interactions", s.pending, live...)
	api.GET("/interactions/pending-page", s.pendingPage, live...)
	api.GET("/interactions/:id", s.read, live...)
	api.POST("/interactions/:id/answer", s.answer, live...)
	api.GET("/runs/:id/interactions", s.history, live...)
}

func (s *Service) ready(next echo.HandlerFunc) echo.HandlerFunc {
	return func(c echo.Context) error {
		if s.pool == nil || !s.Enabled() {
			return httpx.ServiceUnavailable("interaction service unavailable")
		}
		return next(c)
	}
}

func private(next echo.HandlerFunc) echo.HandlerFunc {
	return func(c echo.Context) error {
		c.Response().Header().Set("Cache-Control", "private, no-store")
		c.Response().Header().Set("Referrer-Policy", "no-referrer")
		return next(c)
	}
}

func webPrincipal(next echo.HandlerFunc) echo.HandlerFunc {
	return func(c echo.Context) error {
		if !auth.PrincipalFrom(c).WebSession() || len(c.Request().Header.Values("Authorization")) != 1 {
			return httpx.Unauthorized("authentication required")
		}
		if id := c.Param("id"); id != "" && !validUUID(id) {
			return httpx.BadRequest("invalid id")
		}
		return next(c)
	}
}

func respond(c echo.Context, data any, err error) error {
	var failure *httpx.HTTPError
	switch {
	case err == nil:
		return c.JSON(http.StatusOK, data)
	case errors.Is(err, ErrInvalid):
		return httpx.BadRequest("invalid interaction")
	case errors.As(err, &failure):
		return failure
	case errors.Is(err, pgx.ErrNoRows):
		return httpx.NotFound("interaction not found")
	case errors.Is(err, ErrStale), errors.Is(err, ErrConflict):
		return httpx.Conflict("interaction unavailable")
	default:
		return httpx.Internal("interaction service unavailable")
	}
}

func (s *Service) policy(c echo.Context) error {
	agent, _ := uuid.Parse(c.Param("id"))
	var update *Policy
	if c.Request().Method == http.MethodPut {
		update = &Policy{}
		if err := Decode(c.Request().Body, update); err != nil {
			return respond(c, nil, err)
		}
	}
	result, err := s.settings(c.Request().Context(), agent, auth.PrincipalFrom(c).UserID, update)
	return respond(c, result, err)
}

func lockPrincipal(ctx context.Context, tx pgx.Tx, p *auth.AuthPrincipal) error {
	if !p.WebSession() {
		return httpx.Unauthorized("authentication required")
	}
	var active bool
	err := tx.QueryRow(ctx, `SELECT true FROM users WHERE id=$1 AND token_version=$2
AND disabled_at IS NULL AND deleted_at IS NULL FOR SHARE`, p.UserID, *p.JWTTokenVersion).Scan(&active)
	if errors.Is(err, pgx.ErrNoRows) {
		return httpx.Unauthorized("authentication required")
	}
	if err == nil && p.LoginRef != "" {
		return auth.LockWebLogin(ctx, tx, p)
	}
	return err
}

func (s *Service) access(ctx context.Context, p *auth.AuthPrincipal, id uuid.UUID, answer *Answer) (detail, error) {
	var d detail
	actor := p.UserID
	var requestID uuid.UUID
	err := s.transact(ctx, func(tx pgx.Tx, gate modeGate) error {
		var attempt uuid.UUID
		err := tx.QueryRow(ctx, `SELECT attempt_id,request_id FROM interaction_requests WHERE id=$1 AND actor_id=$2`, id, actor).Scan(&attempt, &requestID)
		if err != nil {
			return err
		}
		a, err := s.lockAuthority(ctx, tx, attempt)
		if err != nil {
			return err
		}
		i, err := loadRecord(ctx, tx, attempt, requestID)
		if err != nil {
			return err
		}
		if i.actor != actor || i.id != id {
			return pgx.ErrNoRows
		}
		if err = lockPrincipal(ctx, tx, p); err != nil {
			return err
		}
		if i.Status != "pending" {
			return ErrStale
		}
		now, err := s.checkAt(ctx, tx, &i, a, gate, time.Time{}, answer != nil)
		if err != nil {
			return err
		}
		if p.LoginRef != "" && !now.Before(p.LoginEnd) {
			return httpx.Unauthorized("authentication required")
		}
		if answer != nil {
			if !answer.validFor(i.body.Kind) {
				return ErrInvalid
			}
			if i.ArgsBinding != answer.ArgsBinding || i.version != answer.PolicyVersion {
				return ErrStale
			}
			return saveAnswer(ctx, tx, i, a, p, gate, *answer)
		}
		d = detail{summary: summary{ID: i.id, Kind: i.body.Kind, Status: i.Status, Deadline: i.Deadline},
			RunID: a.id.RunID, AgentID: a.id.AgentID, AttemptID: a.id.AttemptID, NodeID: i.nodeID,
			PolicyVersion: a.version, ArgsBinding: i.ArgsBinding, Tool: i.body.Tool, Environment: i.body.Environment,
			Prompt: i.body.Prompt, TargetAgentID: i.body.TargetAgentID}
		if i.body.Arguments != nil {
			d.Arguments = &i.body.Arguments
		}
		if i.body.Environment == "owner_credentials" {
			d.CredentialOwner = &a.owner
		}
		return nil
	})
	if answer != nil && err == nil {
		s.wake(requestID)
	}
	return d, err
}

func saveAnswer(ctx context.Context, tx pgx.Tx, i record, a authority, p *auth.AuthPrincipal, gate modeGate, answer Answer) error {
	end := a.leaseEnd
	if p.LoginRef != "" && p.LoginEnd.Before(end) {
		end = p.LoginEnd
	}
	tag, err := tx.Exec(ctx, `UPDATE interaction_requests SET status='answered',answered_at=clock_timestamp(),
answered_by=$2,decision=$3,answer=NULLIF($4,'')
WHERE id=$1 AND actor_id=$2 AND status='pending' AND closed_reason IS NULL AND args_binding=$5 AND policy_version=$6
AND attempt_id=$7 AND request_id=$8 AND fencing_token=$9 AND deadline>clock_timestamp() AND $10::timestamptz>clock_timestamp()`,
		i.id, p.UserID, answer.Decision, answer.Answer, answer.ArgsBinding, answer.PolicyVersion, a.id.AttemptID, i.RequestID, i.fence, end)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrStale
	}
	var recorded bool
	err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM interaction_requests i JOIN interaction_receipts x ON x.request_ref=i.id
WHERE i.id=$1 AND i.status='answered' AND i.answered_by=$2 AND i.decision=$3 AND i.answer IS NOT DISTINCT FROM NULLIF($4,'')
AND x.actor_id=$2 AND x.deployment=$5 AND x.actor_generation=$6 AND x.kind=i.kind AND x.decided_at=i.answered_at
AND x.ack_state='pending' AND x.decision=CASE WHEN i.decision='answer' THEN 'responded' ELSE i.decision END)`,
		i.id, p.UserID, answer.Decision, answer.Answer, gate.deployment, a.generation(p.UserID)).Scan(&recorded)
	if err == nil && !recorded {
		return errMissingReceipt
	}
	return err
}

func (s *Service) read(c echo.Context) error {
	id, _ := uuid.Parse(c.Param("id"))
	item, err := s.access(c.Request().Context(), auth.PrincipalFrom(c), id, nil)
	if errors.Is(err, ErrStale) {
		err = pgx.ErrNoRows
	}
	return respond(c, item, err)
}

func (s *Service) answer(c echo.Context) error {
	id, _ := uuid.Parse(c.Param("id"))
	var a Answer
	if err := Decode(c.Request().Body, &a); err != nil {
		return respond(c, nil, err)
	}
	_, err := s.access(c.Request().Context(), auth.PrincipalFrom(c), id, &a)
	return respond(c, map[string]any{"id": id, "status": "answered"}, err)
}

func (s *Service) pending(c echo.Context) error {
	actor := auth.PrincipalFrom(c).UserID
	ctx := c.Request().Context()
	if _, err := s.requireMode(ctx, s.pool); err != nil {
		return respond(c, nil, err)
	}
	var run *uuid.UUID
	if query := c.QueryParam("run_id"); query != "" {
		if !validUUID(query) {
			return respond(c, nil, ErrInvalid)
		}
		id, _ := uuid.Parse(query)
		run = &id
	}
	rows, err := s.pool.Query(ctx, `SELECT id FROM interaction_requests WHERE actor_id=$1 AND status='pending' AND ($2::uuid IS NULL OR run_id=$2) ORDER BY deadline,id LIMIT 100`, actor, run)
	if err != nil {
		return respond(c, nil, err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return respond(c, nil, err)
	}
	items := make([]detail, 0, len(ids))
	for _, id := range ids {
		d, err := s.access(ctx, auth.PrincipalFrom(c), id, nil)
		if errors.Is(err, ErrStale) || errors.Is(err, pgx.ErrNoRows) {
			continue
		}
		if err != nil {
			return respond(c, nil, err)
		}
		items = append(items, d)
	}
	return respond(c, map[string]any{"items": items}, nil)
}

func (s *Service) history(c echo.Context) error {
	actor := auth.PrincipalFrom(c).UserID
	ctx := c.Request().Context()
	id, _ := uuid.Parse(c.Param("id"))
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return respond(c, nil, err)
	}
	defer tx.Rollback(ctx)
	if _, err = s.requireMode(ctx, tx); err != nil {
		return respond(c, nil, err)
	}
	var ok bool
	err = tx.QueryRow(ctx, `SELECT true FROM runs r JOIN agents g ON g.id=r.agent_id WHERE r.id=$1
AND (r.user_id=$2 OR (g.creator_id=$2 AND EXISTS(SELECT 1 FROM run_interaction_policies p WHERE p.run_id=r.id AND p.owner_id=$2)))`, id, actor).Scan(&ok)
	if err != nil {
		return respond(c, nil, err)
	}
	rows, err := tx.Query(ctx, `SELECT id,kind,status,deadline FROM interaction_requests WHERE run_id=$1 ORDER BY created_at,id LIMIT 256`, id)
	if err != nil {
		return respond(c, nil, err)
	}
	items, err := pgx.CollectRows(rows, pgx.RowToStructByPos[summary])
	if err == nil {
		err = tx.Commit(ctx)
	}
	return respond(c, map[string]any{"items": items}, err)
}
