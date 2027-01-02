package collaboration

import (
	"context"
	"errors"
	"io"
	"mime"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/labstack/echo/v4"
	"github.com/rs/zerolog/log"
)

type endpoint struct {
	realm   string
	kind    string
	feature string
	action  *action
	fn      func(*command) (M, error)
}

func (h *Handler) Register(api *echo.Group, authMiddleware echo.MiddlewareFunc) {
	root := api.Group("/collaboration", privateResponse, h.acceptTraffic)
	h.registerNext(api, root, authMiddleware)
	handle := func(ep endpoint) echo.HandlerFunc { return authMiddleware(h.handle(ep)) }
	for _, realm := range []string{"work", "access"} {
		prefix := ""
		if realm == "access" {
			prefix = "/access"
		}
		root.POST(prefix+"/operations", handle(endpoint{realm: realm, kind: "operations.issue", fn: (*command).sign}))
		root.GET(prefix+"/operations", handle(endpoint{realm: realm, kind: "operations.recent", fn: (*command).recent}))
		root.GET(prefix+"/operations/:op_ref", handle(endpoint{realm: realm, kind: "operations.get", fn: func(c *command) (M, error) { return c.lookup(false) }}))
		root.POST(prefix+"/operations/:op_ref/settle", handle(endpoint{realm: realm, kind: "operations.settle", fn: func(c *command) (M, error) { return c.lookup(true) }}))
	}
	root.GET("/access/terms", handle(endpoint{realm: "access", kind: "access.terms", fn: readAccess}))
	root.GET("/capabilities", handle(endpoint{realm: "work", kind: "capabilities", fn: (*command).capabilities}))
	for _, e := range reads {
		root.GET(e.path, handle(endpoint{realm: "work", kind: e.path, feature: e.feature, fn: e.read}))
	}
	for _, e := range binaries {
		root.Add(e.method, e.path, handle(endpoint{realm: "work", kind: e.path, feature: e.feature, fn: e.run}))
	}
	for _, a := range actions {
		realm := "work"
		if a.kind == "access.end" {
			realm = "access"
		}
		root.Add(a.method, a.path, handle(endpoint{realm: realm, kind: a.kind, action: a, fn: (*command).execute}))
	}
}
func privateResponse(next echo.HandlerFunc) echo.HandlerFunc {
	return func(ec echo.Context) error {
		ec.Response().Header().Set("Cache-Control", "private, no-store")
		ec.Response().Header().Set("Referrer-Policy", "no-referrer")
		ec.Response().Header().Set("X-Content-Type-Options", "nosniff")
		return next(ec)
	}
}
func commandError(ec echo.Context, err error) error {
	if ec.Response().Committed || errors.Is(ec.Request().Context().Err(), context.Canceled) {
		return nil
	}
	p := knownProblem(err)
	if p == nil {
		dbCode := "other"
		var pg *pgconn.PgError
		if errors.As(err, &pg) {
			dbCode = pg.Code
		}
		log.Error().Str("route", ec.Path()).Str("category", dbCode).Msg("collaboration request failed")
		p = &problem{status: 503, reason: "temporary_failure"}
	}
	if p.status == 429 {
		ec.Response().Header().Set("Retry-After", strconv.Itoa(max(1, p.retry)))
	}
	return ec.JSON(p.status, p.body())
}

func parseWrite(ctx echo.Context, ep endpoint, c *command) error {
	req := ctx.Request()
	if req.URL.RawQuery != "" || req.URL.ForceQuery {
		return fail(400, "unexpected_parameter")
	}
	if ep.action != nil {
		if !validTarget(ep.action, c.target) {
			return fail(404, "unavailable")
		}
		if len(req.Header.Values("X-Collaboration-Schema")) != 1 || req.Header.Get("X-Collaboration-Schema") != "1" {
			return fail(400, "invalid_schema")
		}
		keys := req.Header.Values("Idempotency-Key")
		if len(keys) != 1 || !opaquePattern.MatchString(keys[0]) {
			return fail(400, "invalid_key")
		}
		c.rawKey = keys[0]
		matches := req.Header.Values("If-Match")
		if ep.action.prefix != "" {
			if len(matches) == 0 {
				return fail(428, "condition_required")
			}
			if len(matches) != 1 || len(matches[0]) < 4 || matches[0][0] != '"' || !strings.HasSuffix(matches[0], "\"") {
				return fail(400, "invalid_condition")
			}
			c.condition = matches[0][1 : len(matches[0])-1]
			if !conditionOK(ep.action.prefix, c.condition) {
				return fail(400, "invalid_condition")
			}
		} else if len(matches) != 0 {
			return fail(400, "invalid_condition")
		}
	} else if len(req.Header.Values("If-Match")) != 0 || len(req.Header.Values("Idempotency-Key")) != 0 {
		return fail(400, "unexpected_parameter")
	}
	if c.kind == "file.chunk" {
		input, e := fileChunkInput(ctx, c.condition)
		c.input = input
		return e
	}
	media, params, err := mime.ParseMediaType(req.Header.Get("Content-Type"))
	if err != nil || media != "application/json" || params["charset"] != "" && !strings.EqualFold(params["charset"], "utf-8") {
		return fail(415, "invalid_media")
	}
	maximum := maxInput
	if c.kind == "operations.issue" {
		maximum = maxJSON
	}
	raw, e := io.ReadAll(io.LimitReader(req.Body, int64(maximum+1)))
	if e != nil {
		return fail(400, "invalid_json")
	}
	if len(raw) > maximum {
		return fail(413, "too_large")
	}
	c.input, e = decodeObject(raw)
	if e != nil {
		return e
	}
	if ep.kind == "operations.settle" && !exact(c.input) {
		return fail(422, "invalid_input")
	}
	return nil
}

func (h *Handler) handle(ep endpoint) echo.HandlerFunc {
	return func(ctx echo.Context) error {
		p := auth.PrincipalFrom(ctx)
		if !p.WebSession() {
			return commandError(ctx, fail(403, "unsupported_source"))
		}
		if h.pool == nil {
			return commandError(ctx, fail(503, "unavailable"))
		}
		r := ctx.Request()
		query, queryErr := url.ParseQuery(r.URL.RawQuery)
		if queryErr != nil || !validQuery(ep.kind, query) {
			return commandError(ctx, fail(400, "invalid_query"))
		}
		if len(r.Header.Values("Authorization")) != 1 {
			return commandError(ctx, fail(401, "signed_out"))
		}
		target := M{}
		for _, name := range ctx.ParamNames() {
			target[name] = ctx.Param(name)
		}
		base := command{ctx: r.Context(), pool: h.pool, cfg: h.cfg, runtime: h.runtime, http: ctx, query: query, realm: ep.realm, kind: ep.kind, action: ep.action,
			target: target, input: M{}, status: 200, actor: p.UserID.String(), loginVersion: *p.JWTTokenVersion}
		if r.Method != "GET" && r.Method != "HEAD" {
			if e := parseWrite(ctx, ep, &base); e != nil {
				return commandError(ctx, e)
			}
		}
		for attempt, waits := 0, 0; attempt < 3; attempt++ {
			c := base
			if attempt+waits > 0 {
				m, e := decodeObject(canonical(base.input))
				if e != nil {
					return commandError(ctx, e)
				}
				c.input = m
			} else if ep.kind == "operations.issue" {
				m, e := decodeObject(canonical(base.input))
				if e != nil {
					return commandError(ctx, e)
				}
				c.input = m
			}
			prepareFileAccess(&c)
			result, err := h.transact(&c, ep)
			if ctx.Response().Committed {
				return nil
			}
			if errors.Is(err, errNormalized) {
				if e := h.normalizeIDs(c.ctx, c.normalizedIDs); e != nil {
					if retryTransaction(e) {
						continue
					}
					return commandError(ctx, e)
				}
				base.previouslyNormalized = true
				continue
			}
			if retryTransaction(err) {
				continue
			}
			if waitForHost(base.ctx, err, waits) {
				waits++
				attempt--
				continue
			}
			if err != nil {
				return commandError(ctx, err)
			}
			return ctx.JSON(c.status, result)
		}
		return commandError(ctx, fail(503, "concurrent_update"))
	}
}
func retryTransaction(e error) bool {
	var pg *pgconn.PgError
	return errors.Is(e, errLockSetChanged) || errors.As(e, &pg) && (pg.Code == "40001" || pg.Code == "40P01")
}
func (h *Handler) transact(c *command, ep endpoint) (M, error) {
	tx, err := h.pool.Begin(c.ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(context.Background())
	c.tx = tx
	if err = c.loadMode(" FOR SHARE", false); err != nil {
		return nil, err
	}
	if c.realm == "work" && (!h.cfg.WorkItemsOn() || c.mode != "on" && c.mode != "drain" || c.feature(ep.feature) == "disabled") {
		return nil, fail(404, "unavailable")
	}
	if err = c.authenticate(); err != nil {
		return nil, err
	}
	var result M
	if c.realm == "work" && c.http.Request().Method == "GET" && len(c.target) > 0 && c.kind != "operations.get" {
		result, err = c.countedAttempt("detail", 180, func() (M, error) { return ep.fn(c) })
	} else {
		result, err = ep.fn(c)
	}
	if c.normalized && !c.http.Response().Committed {
		return nil, errNormalized
	}
	if err != nil && !c.commitError {
		return nil, err
	}
	if err == nil && len(c.changed) > 0 {
		if e := c.finishChanges(); e != nil {
			return nil, e
		}
	}
	if e := tx.Commit(c.ctx); e != nil {
		return nil, e
	}
	if err == nil {
		for _, fn := range c.postCommit {
			fn()
		}
	}
	return result, err
}
func (h *Handler) normalizeIDs(ctx context.Context, ids map[string]bool) error {
	if len(ids) == 0 {
		return errLockSetChanged
	}
	return pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		c := &command{ctx: ctx, tx: tx, pool: h.pool, cfg: h.cfg, runtime: h.runtime, realm: "work", kind: "normalized", normalizing: true}
		if e := c.loadMode(" FOR SHARE", false); e != nil {
			return e
		}
		keys := []string{}
		for k := range ids {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if _, e := c.item(k); e != nil {
				if p := knownProblem(e); p == nil || p.status != 404 {
					return e
				}
			}
		}
		return c.finishChanges()
	})
}

func (h *Handler) Tick(ctx context.Context) error {
	if h.pool == nil {
		return errors.New("collaboration storage unavailable")
	}
	var failed error
	if err := pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		c := &command{ctx: ctx, tx: tx, pool: h.pool, cfg: h.cfg, runtime: h.runtime, realm: "work", kind: "normalized", normalizing: true}
		if e := c.loadMode(" FOR SHARE", false); e != nil {
			return e
		}
		var own bool
		if err := tx.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock(182086,104)").Scan(&own); err != nil || !own {
			return err
		}
		hooks := append([]func(*command) error{(*command).sweep}, tickCallbacks...)
		if installed, err := nextTables(ctx, tx); err != nil {
			return err
		} else if installed {
			hooks = append(hooks, (*command).sweepNext)
			hooks = append(hooks, nextTicks...)
		}
		for _, hook := range hooks {
			err := pgx.BeginFunc(ctx, tx, func(step pgx.Tx) error {
				task := *c
				task.tx = step
				if e := task.resample(); e != nil {
					return e
				}
				if e := hook(&task); e != nil {
					return e
				}
				return task.finishChanges()
			})
			if err != nil {
				failed = errors.Join(failed, err)
				if ctx.Err() != nil || tx.Conn().PgConn().TxStatus() != 'T' {
					return failed
				}
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if h.cfg.WorkItemsOn() && h.cfg.WorkExtension("files") != "disabled" {
		failed = errors.Join(failed, RunFileScans(ctx, h.pool))
	}
	if h.runtime != nil && h.cfg != nil && h.cfg.WorkItemsMode == "on" && h.cfg.WorkExtension("plans") == "on" {
		failed = errors.Join(failed, DispatchPlanRuns(ctx, h.pool, h.runtime))
	}
	return failed
}

func (h *Handler) launchWorkers(ctx context.Context) {
	if h.cfg != nil {
		if e := h.nextEnlist(ctx); e != nil {
			log.Warn().Msg("collaboration instance registration deferred")
		}
		h.life.work.Go(func() { h.nextHeartbeat(ctx) })
		for _, start := range nextStarts {
			h.life.work.Go(func() { start(h, ctx) })
		}
	}
	h.life.work.Go(func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				step, cancel := context.WithTimeout(ctx, 20*time.Second)
				e := h.Tick(step)
				cancel()
				if e != nil && !errors.Is(e, context.Canceled) {
					log.Warn().Msg("collaboration maintenance deferred")
				}
			}
		}
	})
}

func validQuery(kind string, query url.Values) bool {
	for name, values := range query {
		if len(values) != 1 || len(values[0]) > 2048 || strings.ContainsRune(values[0], 0) {
			return false
		}
		allowed := false
		page := name == "limit" || name == "cursor"
		switch kind {
		case "/items":
			allowed = page || name == "view" || name == "item_code" || name == "q"
		case "operations.recent":
			allowed = page || name == "recent" && values[0] == "1" || name == "intent_id" || name == "op_ref" || name == "item_code" || name == "kind"
		case "access.terms":
			allowed = page || name == "item_code" || name == "term_code"
		case "/creations":
			allowed = page || name == "create_id" || name == "view"
		case "/offers":
			allowed = page || name == "view"
		case "/items/:item_id/activity", "/items/:item_id/blockers", "/proofs/:proof_ref":
			allowed = page
		case "capabilities", "operations.get", "/items/:item_id", "/items/:item_id/work", "/items/:item_id/blockers/:blocker_id", "/items/:item_id/staffing", "/offers/:offer_id":
			return false
		default:
			continue
		}
		if !allowed || values[0] == "" && name != "q" {
			return false
		}
	}
	return true
}
