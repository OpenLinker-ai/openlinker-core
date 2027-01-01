package collaboration

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/url"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
	"github.com/jackc/pgx/v5"
	"github.com/labstack/echo/v4"
)

func init() {
	nextServe(func(h *Handler, api *echo.Group, web echo.MiddlewareFunc) {
		root := api.Group("/connection-links", privateResponse, h.acceptTraffic)
		for path, kind := range map[string]string{"": "link", "/:connection_ref/confirm": "confirm", "/:connection_ref/disconnect": "disconnect"} {
			root.POST(path, web(func(ec echo.Context) error { return h.checkLink(ec, kind) }))
		}
		root.POST("/:connection_ref/events", h.checkWebhook)
	})
}

func checkUserTx(c *command, perform func() error) error {
	return pgx.BeginFunc(c.ctx, c.pool, func(tx pgx.Tx) error {
		c.tx = tx
		c.nextState = nil
		defer func() { c.tx = nil }()
		if e := workauthority.CheckWrite(c.ctx, c.tx); e != nil {
			return fail(503, "recovery_unverified")
		}
		if e := c.loadMode(" FOR SHARE", false); e != nil {
			return e
		}
		if e := c.authenticate(); e != nil {
			return e
		}
		if nextLoginCheck != nil {
			if e := nextLoginCheck(c); e != nil {
				return e
			}
		} else if auth.PrincipalFrom(c.http).LoginRef != "" {
			return fail(503, "login_unavailable")
		}
		if !c.eligible {
			return fail(404, "unavailable")
		}
		if c.kind != "disconnect" {
			if e := c.loadNextPolicy(); e != nil {
				return e
			}
			if c.mode != "on" || c.nextMode("tracking") != "on" {
				return fail(404, "unavailable")
			}
		}
		return perform()
	})
}

func (h *Handler) checkLink(ec echo.Context, kind string) error {
	r := ec.Request()
	p := auth.PrincipalFrom(ec)
	origin := r.Header.Get("Origin")
	if sites := r.Header.Values("Sec-Fetch-Site"); len(sites) > 1 || len(sites) == 1 && sites[0] != "same-origin" {
		return commandError(ec, fail(403, "unsupported_source"))
	}
	if h.cfg == nil || h.pool == nil || !p.WebSession() || len(r.Header.Values("Authorization")) != 1 || len(r.Header.Values("Origin")) != 1 || origin == "" || origin != config.WebLoginOrigin(origin, h.cfg.FrontendURL, h.cfg.WorkLoginAllowedOrigins) {
		return commandError(ec, fail(403, "unsupported_source"))
	}
	ref := ec.Param("connection_ref")
	if kind != "link" && !isID(ref) {
		return commandError(ec, fail(404, "unavailable"))
	}
	c := &command{ctx: r.Context(), pool: h.pool, cfg: h.cfg, actor: p.UserID.String(), loginVersion: *p.JWTTokenVersion, http: ec, kind: kind, realm: "next", status: 200}
	c.nextInstance = h.nextID
	if e := parseWrite(ec, endpoint{kind: kind}, c); e != nil {
		return commandError(ec, e)
	}
	var response M
	var pending checkLinkClaim
	e := checkUserTx(c, func() error {
		if kind == "disconnect" {
			if !exact(c.input, "version") || num(c.input, "version") < 1 {
				return fail(422, "invalid_version")
			}
			if e := checkDisconnect(c, ref, num(c.input, "version")); e != nil {
				return e
			}
			response = M{"disconnected": true}
			return nil
		}
		cat, e := checkCatalogLoad(c.cfg)
		if e != nil {
			return e
		}
		if kind == "link" {
			c.status = 201
			response, e = checkLinkIssue(c, cat, origin)
			return e
		}
		pending, e = checkLinkConsume(c, cat, ref, origin)
		return e
	})
	if e != nil {
		return commandError(ec, e)
	}
	if kind == "confirm" {
		verified, e := checkRemoteObject(c.ctx, str(pending.install, "identity_endpoint")+"/v1/identity/confirm", checkSecret(pending.install, "identity_env"), pending.request)
		if e != nil {
			return commandError(ec, fail(403, "confirmation_denied"))
		}
		e = checkUserTx(c, func() error {
			var e error
			response, e = pending.complete(c, verified)
			return e
		})
		if e != nil {
			return commandError(ec, e)
		}
	}
	return ec.JSON(c.status, response)
}

func checkLinkIssue(c *command, cat *checkCatalog, site string) (M, error) {
	m := c.input
	if !exact(m, "provider_ref", "intent_id") || !isID(str(m, "intent_id")) || !isID(str(m, "provider_ref")) {
		return nil, fail(422, "invalid_link")
	}
	inst := cat.installations[str(m, "provider_ref")]
	if !checkCredAvailable(inst) {
		return nil, fail(404, "unavailable")
	}
	generation, e := checkGeneration(c, false)
	if e != nil {
		return nil, e
	}
	if e = c.limit("check_link", c.actor, time.Hour, 20); e != nil {
		return nil, e
	}
	link, state := id(), id()+id()
	expires := c.now.Add(5 * time.Minute)
	t, e := c.tx.Exec(c.ctx, `INSERT INTO work_check_links(id,deployment,actor,epoch,incarnation,provider_ref,intent_id,site,state_digest,generation,created_at,expires_at)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) ON CONFLICT DO NOTHING`, link, c.deployment, c.actor, c.epoch, c.incarnation, m["provider_ref"], m["intent_id"], site, c.digest("checks.link", []any{link, state, c.nextLogin(), inst}), generation, c.now, expires)
	if e != nil {
		return nil, e
	}
	if t.RowsAffected() != 1 {
		return nil, fail(409, "intent_consumed")
	}
	query := url.Values{"link_ref": {link}, "state": {state}, "redirect_uri": {site + "/my/workbench/connection-callback"}, "actor_ref": {c.digest("checks.external_actor", []any{c.actor, c.epoch})}}
	return M{"link_ref": link, "authorization_url": str(inst, "authorize_url") + "?" + query.Encode(), "expires_at": expires}, nil
}

type checkLinkClaim struct {
	install, request M
	epoch            int64
	expires          time.Time
	generation       string
}

func checkLinkConsume(c *command, cat *checkCatalog, ref, site string) (checkLinkClaim, error) {
	var claim checkLinkClaim
	if !exact(c.input, "state", "code") || !opaquePattern.MatchString(str(c.input, "state")) || !validText(str(c.input, "code"), 2048) {
		return claim, fail(422, "invalid_confirmation")
	}
	var provider, digest string
	var used *time.Time
	e := c.tx.QueryRow(c.ctx, `SELECT provider_ref::text,COALESCE(state_digest,''),expires_at,used_at,generation FROM work_check_links
 WHERE id=$1 AND deployment=$2 AND actor=$3 AND epoch=$4 AND site=$5 AND incarnation=$6 FOR UPDATE`, ref, c.deployment, c.actor, c.epoch, site, c.incarnation).Scan(&provider, &digest, &claim.expires, &used, &claim.generation)
	if e != nil {
		return claim, e
	}
	if used != nil {
		return claim, fail(409, "intent_consumed")
	}
	claim.install = cat.installations[provider]
	if !checkCredAvailable(claim.install) || !hmac.Equal([]byte(digest), []byte(c.digest("checks.link", []any{ref, c.input["state"], c.nextLogin(), claim.install}))) {
		return claim, fail(403, "invalid_confirmation")
	}
	if e = c.resample(); e != nil {
		return claim, e
	}
	if !c.now.Before(claim.expires) {
		return claim, fail(410, "link_expired")
	}
	claim.epoch = c.epoch
	claim.request = M{"link_ref": ref, "actor_ref": c.digest("checks.external_actor", []any{c.actor, c.epoch}), "state": c.input["state"], "code": c.input["code"], "site": site, "installation": claim.install["installation"]}
	_, e = c.tx.Exec(c.ctx, "UPDATE work_check_links SET state_digest=NULL,used_at=$2 WHERE id=$1", ref, c.now)
	return claim, e
}

func checkResourceGrants(in M, inst M, cat *checkCatalog) (map[string][]string, error) {
	invalid := fail(403, "confirmation_denied")
	out := map[string][]string{}
	for _, raw := range list(in, "resources") {
		m, _ := raw.(M)
		key := str(m, "target_ref")
		target := cat.targets[key]
		if !exact(m, "target_ref", "purposes") || out[key] != nil || target == nil || str(target, "provider_ref") != str(inst, "provider_ref") {
			return nil, invalid
		}
		purposes := map[string]bool{}
		for _, raw := range list(m, "purposes") {
			p, _ := raw.(string)
			switch p {
			case "read", "configure", "disclose", "execute", "checkout", "charge", "inspect":
			default:
				return nil, invalid
			}
			if purposes[p] {
				return nil, invalid
			}
			purposes[p] = true
			out[key] = append(out[key], p)
		}
		if len(purposes) == 0 {
			return nil, invalid
		}
	}
	return out, nil
}

func (claim checkLinkClaim) complete(c *command, v M) (M, error) {
	refused := fail(403, "confirmation_denied")
	gen, e := checkGeneration(c, false)
	if e != nil {
		return nil, e
	}
	if claim.generation != gen || claim.epoch != c.epoch {
		return nil, refused
	}
	cat, e := checkCatalogLoad(c.cfg)
	if e != nil {
		return nil, e
	}
	provider := str(claim.install, "provider_ref")
	inst := cat.installations[provider]
	if !hmac.Equal(canonical(inst), canonical(claim.install)) || str(v, "actor_ref") != str(claim.request, "actor_ref") || str(v, "link_ref") != str(claim.request, "link_ref") || num(v, "installation") != num(inst, "installation") || num(v, "scope_epoch") < 1 {
		return nil, refused
	}
	for _, key := range []string{"subject", "credential_ref", "evidence_ref"} {
		if !opaquePattern.MatchString(str(v, key)) {
			return nil, refused
		}
	}
	grants, e := checkResourceGrants(v, inst, cat)
	if e != nil || len(grants) == 0 {
		return nil, refused
	}
	expires, e := checkTime(str(v, "expires_at"))
	if e != nil {
		return nil, refused
	}
	if e = c.lockSubject("check_connections", c.actor); e != nil {
		return nil, e
	}
	if !c.now.Before(claim.expires) || !c.now.Before(expires) {
		return nil, fail(410, "link_expired")
	}
	var count int
	if e = c.tx.QueryRow(c.ctx, `SELECT count(*) FROM work_check_connections WHERE actor=$1 AND revoked_at IS NULL AND expires_at>$2`, c.actor, c.now).Scan(&count); e != nil {
		return nil, e
	}
	if count >= 20 {
		return nil, retryAfter(60)
	}
	ref := id()
	_, e = c.tx.Exec(c.ctx, `INSERT INTO work_check_connections(id,deployment,actor,epoch,incarnation,provider_ref,installation,installation_epoch,link_ref,external_subject,credential_ref,evidence_ref,scope_epoch,verified_at,expires_at)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)`, ref, c.deployment, c.actor, c.epoch, c.incarnation, provider, inst["installation"], inst["epoch"], v["link_ref"], v["subject"], v["credential_ref"], v["evidence_ref"], v["scope_epoch"], c.now, expires)
	if e != nil {
		return nil, e
	}
	for key, purposes := range grants {
		resource := cat.targets[key]
		_, e = c.tx.Exec(c.ctx, `INSERT INTO work_connection_grants(connection_ref,scope_epoch,target_ref,repository,pull_id,purpose,evidence_ref,verified_at,expires_at)
  SELECT $1,$2,$3,$4,$5,unnest($6::text[]),$7,$8,$9`, ref, v["scope_epoch"], key, resource["repository"], resource["pull_id"], purposes, v["evidence_ref"], c.now, expires)
		if e != nil {
			return nil, e
		}
	}
	if e = c.resample(); e != nil {
		return nil, e
	}
	if !c.now.Before(expires) || !c.now.Before(claim.expires) {
		return nil, fail(410, "link_expired")
	}
	return M{"connection_ref": ref, "version": 1}, nil
}

func checkDisconnect(c *command, ref string, version int64) error {
	var actual int64
	var revoked *time.Time
	if e := c.tx.QueryRow(c.ctx, `SELECT version,revoked_at FROM work_check_connections WHERE id=$1 AND actor=$2 AND epoch=$3 AND deployment=$4 FOR UPDATE`, ref, c.actor, c.epoch, c.deployment).Scan(&actual, &revoked); e != nil {
		return e
	}
	if revoked != nil && (actual == version+1 || actual == version) {
		return nil
	}
	if actual != version {
		return fail(409, "stale_revision")
	}
	if e := c.resample(); e != nil {
		return e
	}
	if _, e := c.tx.Exec(c.ctx, "UPDATE work_check_connections SET revoked_at=$2,version=version+1,credential_ref=NULL WHERE id=$1", ref, c.now); e != nil {
		return e
	}
	if _, e := c.tx.Exec(c.ctx, "UPDATE work_connection_grants SET revoked_at=$2 WHERE connection_ref=$1 AND revoked_at IS NULL", ref, c.now); e != nil {
		return e
	}
	return checkRevokeBindings(c, ref)
}

func (h *Handler) checkWebhook(ec echo.Context) error {
	req := ec.Request()
	ref, delivery := ec.Param("connection_ref"), req.Header.Get("X-GitHub-Delivery")
	if !isID(ref) || !isID(delivery) || len(req.Header.Values("X-GitHub-Delivery")) != 1 || len(req.Header.Values("X-GitHub-Event")) != 1 || req.URL.RawQuery != "" {
		return commandError(ec, fail(400, "invalid_event"))
	}
	if h.pool == nil || h.cfg == nil {
		return commandError(ec, fail(503, "unavailable"))
	}
	raw, e := io.ReadAll(io.LimitReader(req.Body, maxJSON+1))
	if e != nil || len(raw) > maxJSON {
		return commandError(ec, fail(413, "too_large"))
	}
	cat, e := checkCatalogLoad(h.cfg)
	if e != nil {
		return commandError(ec, e)
	}
	ctx := req.Context()
	e = pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		c, e := checkBackground(h, ctx, tx, h.nextID)
		if e != nil {
			return e
		}
		if e = c.loadNextPolicy(); e != nil {
			return e
		}
		if c.nextMode("tracking") == "disabled" {
			return fail(404, "unavailable")
		}
		var provider string
		var generation int64
		e = tx.QueryRow(ctx, `SELECT provider_ref::text,installation_epoch FROM work_check_connections WHERE id=$1 AND deployment=$2 AND incarnation=$3 AND revoked_at IS NULL AND expires_at>$4 FOR SHARE`, ref, c.deployment, c.incarnation, c.now).Scan(&provider, &generation)
		if e != nil {
			return e
		}
		inst := cat.installations[provider]
		secret := checkSecret(inst, "webhook_env")
		mac := hmac.New(sha256.New, []byte(secret))
		_, _ = mac.Write(raw)
		if len(req.Header.Values("X-Hub-Signature-256")) != 1 || secret == "" || generation != num(inst, "epoch") || !hmac.Equal([]byte(req.Header.Get("X-Hub-Signature-256")), []byte("sha256="+hex.EncodeToString(mac.Sum(nil)))) {
			return fail(403, "invalid_signature")
		}
		event, e := decodeObject(raw)
		if e != nil {
			return e
		}
		repo := num(obj(event, "repository"), "id")
		if num(obj(event, "installation"), "id") != num(inst, "installation") || repo < 1 {
			return fail(422, "invalid_event")
		}
		pulls := []int64{}
		switch req.Header.Get("X-GitHub-Event") {
		case "pull_request", "pull_request_review", "pull_request_review_comment":
			pulls = append(pulls, num(obj(event, "pull_request"), "id"))
		case "check_run", "check_suite":
			entity := obj(event, req.Header.Get("X-GitHub-Event"))
			if _, ok := entity["pull_requests"].([]any); !ok || num(entity, "id") < 1 {
				return fail(422, "invalid_event")
			}
			for _, raw := range list(entity, "pull_requests") {
				x, _ := raw.(M)
				pulls = append(pulls, num(x, "id"))
			}
		default:
			return fail(422, "invalid_event")
		}
		for _, pull := range pulls {
			if pull < 1 {
				return fail(422, "invalid_event")
			}
		}
		tag, e := tx.Exec(ctx, "INSERT INTO work_check_receipts(connection_ref,installation_epoch,delivery_id) VALUES($1,$2,$3) ON CONFLICT DO NOTHING", ref, generation, delivery)
		if e != nil || tag.RowsAffected() == 0 {
			return e
		}
		_, e = tx.Exec(ctx, `UPDATE work_check_targets t SET dirty_seq=t.dirty_seq+1,freshness='syncing',
   next_check_at=CASE WHEN t.attempts>0 THEN t.next_check_at ELSE clock_timestamp() END
   FROM work_check_groups g WHERE g.id=t.group_id AND g.connection_ref=$1 AND g.ended_at IS NULL AND t.freshness<>'unauthorized' AND t.repository=$2
    AND (cardinality($3::bigint[])=0 OR t.pull_id=ANY($3::bigint[]))`, ref, repo, pulls)
		return e
	})
	if e != nil {
		if errors.Is(e, pgx.ErrNoRows) {
			e = fail(403, "invalid_signature")
		}
		return commandError(ec, e)
	}
	return ec.JSON(202, M{"accepted": true})
}
