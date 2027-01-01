package collaboration

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
	"github.com/jackc/pgx/v5"
	"github.com/labstack/echo/v4"
)

func (h *Handler) registerNext(api, root *echo.Group, web echo.MiddlewareFunc) {
	for _, serve := range nextRoutes {
		serve(h, api, web)
	}
	r := root.Group("/next")
	register := func(method, path, kind, feature string, a *action, fn func(*command) (M, error)) {
		ep := endpoint{realm: "next", kind: kind, feature: feature, action: a, fn: fn}
		r.Add(method, path, web(h.nextHandle(ep)))
	}
	register("GET", "/capabilities", "capabilities", "", nil, (*command).nextCapabilities)
	register("POST", "/operations", "operations.issue", "", nil, (*command).nextIssue)
	register("GET", "/operations", "operations.recent", "", nil, (*command).nextRecent)
	register("GET", "/operations/:op_ref", "operations.get", "", nil, func(c *command) (M, error) { return c.nextLookup(false) })
	register("POST", "/operations/:op_ref/settle", "operations.settle", "", nil, func(c *command) (M, error) { return c.nextLookup(true) })
	register("POST", "/operations/settle-intent", "operations.settle-intent", "", nil, (*command).nextSettleIntent)
	for _, read := range nextReads {
		register("GET", read.path, read.path, read.feature, nil, read.read)
	}
	for _, rule := range nextRules {
		a := rule.action
		register(a.method, a.path, a.kind, a.feature, a, (*command).nextExecute)
	}
}

func nextDescriptor(m M, index string) (int64, error) {
	n, err := strconv.ParseUint(index, 10, 16)
	size, digest := num(m, "size"), str(m, "digest")
	if err != nil || index != strconv.FormatUint(n, 10) || !exact(m, "offset", "size", "digest") || num(m, "offset") != int64(n)<<20 ||
		size < 1 || size > 1<<20 || len(digest) != 64 || strings.ToLower(digest) != digest {
		return 0, fail(400, "invalid_descriptor")
	}
	if _, err := hex.DecodeString(digest); err != nil {
		return 0, fail(400, "invalid_descriptor")
	}
	return size, nil
}

func nextChunk(req *http.Request, c *command) error {
	headers := req.Header.Values("X-Collaboration-Descriptor")
	if len(headers) != 1 || len(headers[0]) > 1024 {
		return fail(400, "invalid_descriptor")
	}
	raw, e := base64.RawURLEncoding.Strict().DecodeString(headers[0])
	if e != nil {
		return fail(400, "invalid_descriptor")
	}
	m, e := decodeNextObject(raw)
	if e != nil {
		return e
	}
	n, e := nextDescriptor(m, str(c.target, "index"))
	if e != nil {
		return e
	}
	if req.ContentLength >= 0 && req.ContentLength != n {
		return fail(400, "invalid_chunk_size")
	}
	h := sha256.New()
	data, e := io.ReadAll(io.TeeReader(io.LimitReader(req.Body, n+1), h))
	if e != nil || int64(len(data)) != n || hex.EncodeToString(h.Sum(nil)) != str(m, "digest") {
		return fail(400, "invalid_chunk")
	}
	c.input = M{"descriptor": m}
	c.nextBinary = data
	return nil
}

func (c *command) nextParse(ep endpoint) error {
	req := c.http.Request()
	hdr := req.Header
	ver := hdr.Values("X-Collaboration-Schema")
	if ep.kind == "capabilities" {
		if len(c.query) != 1 || c.query.Get("schema") != "2" {
			return fail(400, "invalid_schema")
		}
		if len(ver) == 0 {
			ver = []string{"2"}
		}
	}
	if len(ver) != 1 || ver[0] != "2" {
		return fail(400, "invalid_schema")
	}
	for k, v := range c.query {
		if len(v) != 1 || len(v[0]) > 2048 || k == "" || !safeRunes(v[0]) {
			return fail(400, "invalid_query")
		}
	}
	for name, value := range c.target {
		ref := value.(string)
		if !opaquePattern.MatchString(ref) || strings.HasSuffix(name, "_id") && !isID(ref) {
			return fail(404, "unavailable")
		}
	}
	if req.URL.RawPath != "" || req.URL.EscapedPath() != req.URL.Path {
		return fail(400, "invalid_path")
	}
	keys, conditions := hdr.Values("Idempotency-Key"), hdr.Values("If-Match")
	if ep.action != nil {
		if len(keys) != 1 || len(keys[0]) != 43 || !opaquePattern.MatchString(keys[0]) {
			return fail(400, "invalid_key")
		}
		c.rawKey = keys[0]
		if ep.action.prefix != "" {
			if len(conditions) == 0 {
				return fail(428, "condition_required")
			}
			if len(conditions) != 1 || len(conditions[0]) < 4 || conditions[0][0] != '"' || !strings.HasSuffix(conditions[0], `"`) {
				return fail(400, "invalid_condition")
			}
			c.condition = conditions[0][1 : len(conditions[0])-1]
		} else if len(conditions) != 0 {
			return fail(400, "unexpected_condition")
		}
	} else if len(keys)+len(conditions) != 0 {
		return fail(400, "unexpected_parameter")
	}
	if c.kind != "proposal.chunk" && len(hdr.Values("X-Collaboration-Descriptor")) > 0 {
		return fail(400, "unexpected_descriptor")
	}
	if req.Method == "GET" {
		if req.ContentLength != 0 || len(req.TransferEncoding) > 0 {
			return fail(400, "unexpected_body")
		}
		return nil
	}
	if req.URL.RawQuery != "" || req.URL.ForceQuery {
		return fail(400, "unexpected_parameter")
	}
	if len(hdr.Values("Content-Type")) != 1 || len(hdr.Values("Content-Encoding")) != 0 {
		return fail(415, "invalid_media")
	}
	typ, params, e := mime.ParseMediaType(hdr.Get("Content-Type"))
	if e != nil {
		return fail(415, "invalid_media")
	}
	if c.kind == "proposal.chunk" {
		if typ != "application/octet-stream" || len(params) != 0 {
			return fail(415, "invalid_media")
		}
		return nextChunk(req, c)
	}
	if typ != "application/json" || len(params) > 1 || len(params) == 1 && !strings.EqualFold(params["charset"], "utf-8") {
		return fail(415, "invalid_media")
	}
	if req.ContentLength > 1<<20 {
		return fail(413, "too_large")
	}
	raw, e := io.ReadAll(io.LimitReader(req.Body, (1<<20)+1))
	if e != nil {
		return fail(400, "invalid_json")
	}
	c.input, e = decodeNextObject(raw)
	if e != nil {
		return e
	}
	if ep.action != nil {
		return nextShape(c, nextRules[ep.kind])
	}
	return nil
}

func (h *Handler) nextHandle(ep endpoint) echo.HandlerFunc {
	return func(ec echo.Context) error {
		req := ec.Request()
		ec.Response().Header().Set("X-Collaboration-Schema", "2")
		p := auth.PrincipalFrom(ec)
		if !p.WebSession() {
			return commandError(ec, fail(403, "unsupported_source"))
		}
		if h.pool == nil || h.cfg == nil {
			return commandError(ec, fail(503, "unavailable"))
		}
		origins := req.Header.Values("Origin")
		if len(origins) > 1 || len(origins) == 1 && config.WebLoginOrigin(origins[0], h.cfg.FrontendURL, h.cfg.WorkLoginAllowedOrigins) == "" || len(origins) == 0 && req.Method != "GET" {
			return commandError(ec, fail(403, "unsupported_source"))
		}
		if len(req.Header.Values("Authorization")) != 1 {
			return commandError(ec, fail(401, "signed_out"))
		}
		query, e := url.ParseQuery(req.URL.RawQuery)
		if e != nil {
			return commandError(ec, fail(400, "invalid_query"))
		}
		base := command{http: ec, ctx: req.Context(), pool: h.pool, cfg: h.cfg, runtime: h.runtime, realm: "next", query: query, kind: ep.kind, action: ep.action,
			actor: p.UserID.String(), loginVersion: *p.JWTTokenVersion, status: 200, nextInstance: h.nextID, target: M{}, metadata: M{}}
		for _, name := range ec.ParamNames() {
			base.target[name] = ec.Param(name)
		}
		if e = base.nextParse(ep); e != nil {
			return commandError(ec, e)
		}
		raw := canonical(base.input)
		for attempt, waits := 0, 0; attempt < 3; attempt++ {
			c := base
			if attempt+waits > 0 {
				if base.input != nil {
					c.input, e = decodeNextObject(raw)
					if e != nil {
						return commandError(ec, e)
					}
				}
				c.metadata = M{}
			}
			result, err := h.nextTransaction(&c, ep)
			if errors.Is(err, errNormalized) {
				if e = h.normalizeIDs(c.ctx, c.normalizedIDs); e != nil && !retryTransaction(e) {
					return commandError(ec, e)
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
				return commandError(ec, err)
			}
			if c.status == http.StatusNoContent {
				return ec.NoContent(c.status)
			}
			return ec.JSON(c.status, result)
		}
		return commandError(ec, fail(503, "concurrent_update"))
	}
}

func (c *command) nextAuthorize() error {
	if err := workauthority.CheckWrite(c.ctx, c.tx); err != nil {
		return fail(503, "recovery_unverified")
	}
	if err := c.loadMode(" FOR SHARE", false); err != nil {
		return err
	}
	if !c.cfg.WorkItemsOn() || c.mode != "on" && c.mode != "drain" {
		return fail(404, "unavailable")
	}
	if err := c.authenticate(); err != nil {
		return err
	}
	if nextLoginCheck != nil {
		if err := nextLoginCheck(c); err != nil {
			return err
		}
	} else if auth.PrincipalFrom(c.http).LoginRef != "" {
		return fail(503, "login_unavailable")
	}
	if err := c.loadNextPolicy(); err != nil {
		return err
	}
	if !c.nextState.initialized {
		if c.kind == "capabilities" {
			for _, mode := range c.cfg.WorkNextModes() {
				if mode != "disabled" {
					return fail(503, "not_initialized")
				}
			}
			return fail(404, "unavailable")
		}
		return fail(503, "not_initialized")
	}
	return c.resample()
}

func (h *Handler) nextTransaction(c *command, ep endpoint) (M, error) {
	if ep.action != nil && len(nextRules[ep.kind].preflight) > 0 {
		if err := c.nextPrepareRemote(nextRules[ep.kind]); err != nil {
			return nil, err
		}
	}
	options := pgx.TxOptions{}
	aggregate := ep.kind == "/desk" || strings.HasPrefix(ep.kind, "/desk/") || ep.kind == "/handover" || strings.HasPrefix(ep.kind, "/closeout")
	if aggregate {
		options.BeginQuery = "BEGIN ISOLATION LEVEL REPEATABLE READ; SET LOCAL lock_timeout='900ms'"
	}
	tx, e := c.pool.BeginTx(c.ctx, options)
	if e != nil {
		return nil, e
	}
	defer tx.Rollback(context.Background())
	c.tx = tx
	if e = c.nextAuthorize(); e != nil {
		return nil, e
	}
	if c.http.Request().Method == "GET" && ep.feature != "" {
		if !c.nextState.coherent {
			return nil, fail(503, "instance_unavailable")
		}
		if !c.nextState.eligible || c.nextMode(ep.feature) == "disabled" {
			return nil, fail(404, "unavailable")
		}
	}
	result, e := ep.fn(c)
	if c.normalized {
		return nil, errNormalized
	}
	if e != nil && !c.commitError {
		return nil, e
	}
	if e = nextCommit(c, tx, e); e != nil {
		return nil, e
	}
	return result, nil
}

func nextCommit(c *command, tx pgx.Tx, commandErr error) error {
	if e := tx.Commit(c.ctx); e != nil {
		return e
	}
	if commandErr == nil {
		for _, fn := range c.postCommit {
			fn()
		}
	}
	return commandErr
}
