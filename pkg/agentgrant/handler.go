package agentgrant

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/rs/zerolog/log"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
)

type RunCanceler interface {
	CancelGrantRuns(context.Context, pgx.Tx, uuid.UUID, uuid.UUID) error
}

type Handler struct {
	pool     *pgxpool.Pool
	cfg      *config.Config
	canceler RunCanceler
}

type Applicant struct {
	ID    uuid.UUID `json:"id"`
	Name  string    `json:"name"`
	Email string    `json:"email"`
}

type Grant struct {
	ID         uuid.UUID  `json:"id"`
	AgentID    uuid.UUID  `json:"agent_id"`
	Role       string     `json:"role"`
	Status     string     `json:"status"`
	Version    int64      `json:"version"`
	CreatedAt  time.Time  `json:"created_at"`
	ExpiresAt  time.Time  `json:"expires_at"`
	ShortCode  *string    `json:"short_code,omitempty"`
	Applicant  *Applicant `json:"applicant,omitempty"`
	StopStatus string     `json:"stop_status,omitempty"`
}

func NewHandler(pool *pgxpool.Pool, cfg *config.Config, canceler RunCanceler) *Handler {
	return &Handler{pool: pool, cfg: cfg, canceler: canceler}
}

func (h *Handler) Register(api *echo.Group, hybrid echo.MiddlewareFunc) {
	if h == nil || h.cfg == nil || !Readable(h.cfg.AgentSharingMode) {
		return
	}
	guard := func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			c.Response().Header().Set("Cache-Control", "private, no-store")
			c.Response().Header().Set("Referrer-Policy", "no-referrer")
			if !Readable(h.cfg.AgentSharingMode) {
				return hidden()
			}
			return next(c)
		}
	}
	const owner = "/creator/agents/:id/collaborators"
	api.GET(owner, h.list, guard, hybrid)
	api.POST(owner+"/invitations", h.invite, guard, hybrid)
	for _, action := range []string{"confirm", "decline", "revoke"} {
		api.POST(owner+"/:grantId/"+action, func(c echo.Context) error { return h.decide(c, action) }, guard, hybrid)
	}
	api.POST("/collaboration/invitations/preview", h.preview, guard, hybrid)
	api.POST("/collaboration/invitations/apply", h.apply, guard, hybrid)
	api.GET("/collaboration/invitations/pending", h.pendingInvitations, guard, hybrid)
	const shared = "/collaboration/shared-agents"
	api.GET(shared, h.shared, guard, hybrid)
	api.GET(shared+"/by-slug/:slug", h.shared, guard, hybrid)
	api.GET(shared+"/:agentId/runs", h.runs, guard, hybrid)
	api.GET(shared+"/:agentId/alerts", h.alerts, guard, hybrid)
}

func hidden() error { return httpx.NotFound("资源不存在") }

func read(c echo.Context, out any) error {
	decoder := json.NewDecoder(http.MaxBytesReader(c.Response(), c.Request().Body, 4096))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(out); err != nil || !errors.Is(decoder.Decode(new(any)), io.EOF) {
		return httpx.BadRequest("请求体格式错误")
	}
	return nil
}

func translate(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return hidden()
	}
	var httpErr *httpx.HTTPError
	if errors.As(err, &httpErr) {
		return httpErr
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		if pgErr.Code == "23505" {
			return httpx.Conflict("协作授权已存在")
		}
		log.Error().Str("code", pgErr.Code).Msg("agent collaboration transaction failed")
	} else {
		log.Error().Msg("agent collaboration operation failed")
	}
	return httpx.Internal("协作操作失败")
}

func (h *Handler) change(c echo.Context, status int, fn func(context.Context, pgx.Tx) (any, error)) error {
	ctx := c.Request().Context()
	var result any
	err := pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		if err := workauthority.CheckWrite(ctx, tx); err != nil {
			return httpx.ServiceUnavailable("")
		}
		var err error
		result, err = fn(ctx, tx)
		return err
	})
	if err != nil {
		return translate(err)
	}
	return c.JSON(status, result)
}

func ownerPath(c echo.Context) (uuid.UUID, uuid.UUID, error) {
	p := auth.PrincipalFrom(c)
	id, err := uuid.Parse(c.Param("id"))
	if err != nil || !CanManage(p, id) {
		return uuid.Nil, uuid.Nil, hidden()
	}
	return id, p.UserID, nil
}

func (h *Handler) admitting() error {
	if h.cfg.AgentSharingMode != "on" {
		return httpx.Conflict("此站点已暂停新增协作授权")
	}
	return nil
}
