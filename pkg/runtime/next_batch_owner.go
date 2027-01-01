package runtime

import (
	"context"
	"crypto/hmac"
	"encoding/hex"
	"errors"
	"net/http"
	"net/url"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/labstack/echo/v4"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
)

type batchOwner struct {
	*Service
	ctx        context.Context
	actor, key uuid.UUID
	version    int64
	kind       string
	digest     []byte
}

type batchReceipt struct {
	Intent  uuid.UUID  `json:"launch_intent"`
	Preview uuid.UUID  `json:"preview_ref"`
	Ref     *uuid.UUID `json:"authorization_ref,omitempty"`
	State   string     `json:"state"`
	Expires time.Time  `json:"expires_at"`
	Start   time.Time  `json:"start_by"`
	Finish  time.Time  `json:"finish_by"`
	Run     *uuid.UUID `json:"run_id,omitempty"`
	Batch   *batchView `json:"batch,omitempty"`
	Pending bool       `json:"pending_stop"`
	Allowed []string   `json:"allowed"`
}

func (h *Handler) RegisterDelegationBatches(ctx context.Context, api *echo.Group, jwt echo.MiddlewareFunc) {
	s, ok := h.svc.(*Service)
	if !ok || s.cfg == nil || s.pool == nil || jwt == nil {
		return
	}
	routes := api.Group("/runtime", jwt)
	routes.GET("/delegation-options", s.batchOwnerHandler("options"))
	routes.POST("/delegation-previews", s.batchOwnerHandler("preview"))
	routes.POST("/delegation-authorizations", s.batchOwnerHandler("authorize"))
	routes.POST("/authorized-runs", s.batchOwnerHandler("launch"))
	routes.GET("/delegation-authorizations", s.batchOwnerHandler("history"))
	routes.GET("/delegation-authorizations/:ref", s.batchOwnerHandler("detail"))
	routes.POST("/delegation-authorizations/:ref/revoke", s.batchOwnerHandler("revoke"))
	if h.runtime != nil {
		if leases, ok := h.runtime.dependencies.Leases.(*RuntimeLeaseService); ok {
			leases.batchDeployment = s.cfg.WorkDeploymentID
		}
		api.POST("/agent-runtime/runs/:id/delegation-batches", h.runtime.batchExchange)
	}
	if ctx != nil && s.cfg.WorkDeploymentID != "" {
		go s.runBatchControl(ctx)
	}
}

func batchOwnerFailure(err error) error {
	var httpErr *httpx.HTTPError
	switch {
	case errors.Is(err, errBatchNotFound):
		return httpx.NotFound("授权记录不存在")
	case errors.Is(err, errBatchExpired):
		return httpx.NewError(410, "DELEGATION_EXPIRED", "预览或授权已过期")
	case errors.Is(err, errBatchDenied), errors.Is(err, pgx.ErrNoRows), errors.Is(err, errBatchLimit):
		return httpx.Conflict("委派条件已变化，请重新核对")
	case errors.As(err, &httpErr):
		return httpErr
	default:
		return httpx.NewError(503, "DELEGATION_UNAVAILABLE", "委派核对暂不可用")
	}
}

func (s *Service) batchOwnerHandler(kind string) echo.HandlerFunc {
	return func(c echo.Context) error {
		c.Response().Header().Set("Cache-Control", "private, no-store")
		principal := auth.PrincipalFrom(c)
		if !principal.WebSession() {
			return httpx.Unauthorized("请重新登录")
		}
		if err := auth.RequireAnyPermission(c, "agents:run", "agent"); err != nil {
			return err
		}
		r := c.Request()
		q, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil || len(q) > 1 {
			return httpx.BadRequest("查询参数无效")
		}
		var locator uuid.UUID
		if len(q) > 0 {
			param := "intent_id"
			if kind == "options" {
				param = "agent_id"
			}
			if (kind != "options" && kind != "history") || len(q[param]) != 1 {
				return httpx.BadRequest("查询参数无效")
			}
			var ok bool
			locator, ok = batchUUID(q.Get(param))
			if !ok {
				return httpx.BadRequest("引用无效")
			}
		}
		if kind == "revoke" || kind == "detail" {
			var ok bool
			locator, ok = batchUUID(c.Param("ref"))
			if !ok {
				return httpx.BadRequest("引用无效")
			}
		}
		o := batchOwner{Service: s, actor: principal.UserID, version: *principal.JWTTokenVersion, kind: kind}
		var body any
		switch kind {
		case "preview":
			body = &batchPlan{}
		case "authorize":
			body = &batchApproval{}
		case "launch":
			body = &batchLaunch{}
		case "revoke":
			body = &struct{}{}
		}
		if body != nil {
			var ok bool
			o.key, ok = batchUUID(r.Header.Get("Idempotency-Key"))
			if !ok || len(r.Header.Values("Idempotency-Key")) != 1 || !batchReadBody(r, body) {
				return httpx.BadRequest("请求号或内容无效")
			}
			o.digest = s.batchDigest(kind, []any{locator, body})
		}
		if s.cfg.WorkDeploymentID == "" {
			if kind == "options" {
				return c.JSON(200, map[string]any{"parents": []batchParent{}, "as_of": time.Now().UTC()})
			}
			return batchOwnerFailure(errBatchDenied)
		}
		o.ctx, err = workauthority.Admit(r.Context(), s.pool)
		if err != nil {
			return batchOwnerFailure(err)
		}
		installed, err := batchInstalled(o.ctx, s.pool)
		if err != nil {
			return batchOwnerFailure(err)
		}
		if !installed {
			if kind == "options" {
				return c.JSON(200, map[string]any{"parents": []batchParent{}, "as_of": time.Now().UTC()})
			}
			return batchOwnerFailure(errBatchDenied)
		}
		if launch, ok := body.(*batchLaunch); ok {
			result, code, err := o.launch(*launch)
			if err != nil {
				return batchOwnerFailure(err)
			}
			return c.JSON(code, result)
		}
		var response any
		code := http.StatusOK
		err = pgx.BeginFunc(o.ctx, s.pool, func(tx pgx.Tx) error {
			if err := o.identify(tx); err != nil {
				return err
			}
			switch kind {
			case "options":
				response, err = o.options(tx, locator)
			case "history", "detail":
				response, err = o.lookup(tx, locator)
			case "preview":
				response, code, err = o.preview(tx, *body.(*batchPlan))
			case "authorize":
				response, code, err = o.authorize(tx, *body.(*batchApproval))
			case "revoke":
				err = o.revoke(tx, locator)
			}
			return err
		})
		if err != nil {
			return batchOwnerFailure(err)
		}
		if kind == "revoke" {
			if err = s.reconcileBatchAuthorization(o.ctx, locator); err != nil {
				return batchOwnerFailure(err)
			}
			response, err = o.getReceipt(locator)
			if err != nil {
				return batchOwnerFailure(err)
			}
		}
		return c.JSON(code, response)
	}
}

func (o batchOwner) identify(tx pgx.Tx) error {
	if err := batchMode(o.ctx, tx, o.cfg.WorkDeploymentID); err != nil {
		return err
	}
	if o.key != uuid.Nil {
		if _, err := tx.Exec(o.ctx, `SELECT pg_advisory_xact_lock(hashtextextended('delegation-owner:'||$1::text,0))`, o.actor.String()); err != nil {
			return err
		}
	}
	var current int64
	err := tx.QueryRow(o.ctx, `SELECT token_version FROM users WHERE id=$1 AND disabled_at IS NULL AND deleted_at IS NULL FOR SHARE`, o.actor).Scan(&current)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && current != o.version {
		return errBatchNotFound
	}
	return err
}

func (o batchOwner) options(tx pgx.Tx, only uuid.UUID) (any, error) {
	parents := []batchParent{}
	p, err := batchPolicyFor(o.ctx, tx, o.cfg.WorkDeploymentID, o.actor)
	if errors.Is(err, errBatchDenied) {
		return map[string]any{"parents": parents, "as_of": time.Now().UTC()}, nil
	}
	if err != nil {
		return nil, err
	}
	rows, err := tx.Query(o.ctx, `SELECT parent_agent_id,array_agg(target_agent_id ORDER BY target_agent_id)
        FROM runtime_delegation_targets WHERE deployment_id=$1 AND readonly_verified
            AND ($2::uuid IS NULL OR parent_agent_id=$2) GROUP BY parent_agent_id
            HAVING count(*) BETWEEN 2 AND 32 ORDER BY parent_agent_id LIMIT 100`, p.deployment, batchID(only))
	if err != nil {
		return nil, err
	}
	type option struct {
		Parent  uuid.UUID
		Targets []uuid.UUID
	}
	choices, err := pgx.CollectRows(rows, pgx.RowToStructByPos[option])
	if err != nil {
		return nil, err
	}
	for _, candidate := range choices {
		parent, e := batchAgentFor(o.ctx, tx, p.actor, candidate.Parent, uuid.Nil, true, nil, "", agentWorking)
		if errors.Is(e, errBatchDenied) {
			continue
		}
		if e != nil {
			return nil, e
		}
		group := batchParent{batchAgent: parent}
		for _, id := range candidate.Targets {
			child, e := batchTargetFor(o.ctx, tx, p, parent, id, true, nil, agentWorking)
			if errors.Is(e, errBatchDenied) {
				continue
			}
			if e != nil {
				return nil, e
			}
			if child.Cost <= min(p.userCost, p.parentCost, p.globalCost) {
				group.Targets = append(group.Targets, child)
			}
		}
		if len(group.Targets) >= 2 {
			group.Max = min(len(group.Targets), p.max)
			parents = append(parents, group)
		}
	}
	return map[string]any{"parents": parents, "as_of": p.now.UTC()}, nil
}

func batchID(id uuid.UUID) *uuid.UUID {
	if id == uuid.Nil {
		return nil
	}
	return &id
}

func (o batchOwner) operation(tx pgx.Tx, a batchAuthorization) (bool, error) {
	var fingerprint []byte
	var version, incarnation int64
	var ref uuid.UUID
	var kind string
	err := tx.QueryRow(o.ctx, `SELECT kind,fingerprint,token_version,incarnation,preview_ref FROM runtime_delegation_operations
        WHERE deployment_id=$1 AND actor_id=$2 AND request_id=$3`, a.deployment, o.actor, o.key).Scan(&kind, &fingerprint, &version, &incarnation, &ref)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if kind != o.kind || version != o.version || incarnation != a.incarnation || ref != a.preview || !hmac.Equal(o.digest, fingerprint) {
		return false, errBatchDenied
	}
	return true, nil
}

func (o batchOwner) record(tx pgx.Tx, a batchAuthorization) error {
	tag, err := tx.Exec(o.ctx, `INSERT INTO runtime_delegation_operations(deployment_id,actor_id,request_id,preview_ref,kind,fingerprint,incarnation,token_version)
        VALUES($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT DO NOTHING`, a.deployment, o.actor, o.key, a.preview, o.kind, o.digest, a.incarnation, o.version)
	if err == nil && tag.RowsAffected() != 1 {
		return errBatchDenied
	}
	return err
}

func (o batchOwner) preview(tx pgx.Tx, plan batchPlan) (any, int, error) {
	ctx := o.ctx
	p, err := batchPolicyFor(ctx, tx, o.cfg.WorkDeploymentID, o.actor)
	if err != nil {
		return nil, 0, err
	}
	parent, err := batchEvaluate(ctx, tx, p, plan)
	if err != nil {
		return nil, 0, err
	}
	a, err := lockBatchAuthorization(ctx, tx, "deployment_id=$1 AND actor_id=$2 AND launch_intent=$3", p.deployment, p.actor, plan.Intent)
	code := 200
	if errors.Is(err, errBatchNotFound) {
		code = 201
		if err = tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&p.now); err != nil {
			return nil, 0, err
		}
		start, finish, e := plan.bounds(p.now)
		if e != nil {
			return nil, 0, e
		}
		expires := p.now.Add(5 * time.Minute)
		if start.Before(expires) {
			expires = start
		}
		a = batchAuthorization{preview: uuid.New(), deployment: p.deployment, incarnation: p.incarnation, expires: expires}
		_, err = tx.Exec(ctx, `INSERT INTO runtime_delegation_authorizations
            (preview_ref,deployment_id,incarnation,control_epoch,actor_id,token_version,account_epoch,policy_generation,pilot_generation,
            parent_agent_id,parent_operator_id,launch_intent,plan_hash,launch_hash,machine_hash,min_parallel,max_parallel,slot_count,cost_cap,
            issued_at,expires_at,start_by,finish_by,state) VALUES
            ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,'previewed')`,
			a.preview, p.deployment, p.incarnation, p.control, p.actor, p.token, p.epoch, p.policy, p.pilot, parent.ID, parent.Operator, plan.Intent,
			o.batchDigest("plan", plan), o.batchDigest("input", plan.Launch), o.batchDigest("submission", plan.submission()),
			plan.Min, plan.Max, len(plan.Children), plan.Cost, p.now, expires, start, finish)
		if err != nil {
			return nil, 0, err
		}
		for i, t := range parent.Targets {
			item := plan.Children[i]
			_, err = tx.Exec(ctx, `INSERT INTO runtime_delegation_approved_slots
                (preview_ref,deployment_id,parent_agent_id,ordinal,slot,target_agent_id,target_generation,operator_id,input_hash,cost_units)
                VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`, a.preview, p.deployment, parent.ID, i+1, item.Slot, t.ID, t.generation,
				t.Operator, o.batchDigest("slot", item.batchChild), t.Cost)
			if err != nil {
				return nil, 0, err
			}
		}
		if err = o.record(tx, a); err != nil {
			return nil, 0, err
		}
	} else {
		if err != nil {
			return nil, 0, err
		}
		replay, e := o.operation(tx, a)
		if e != nil {
			return nil, 0, e
		}
		if !replay || a.state != "previewed" || !hmac.Equal(a.planHash, o.batchDigest("plan", plan)) {
			return nil, 0, errBatchDenied
		}
		if err = a.check(ctx, tx, p, true, nil); err != nil {
			return nil, 0, err
		}
	}
	return map[string]any{"preview_ref": a.preview, "expires_at": a.expires.UTC(), "plan": plan, "actor_ref": o.actor,
		"parent": parent.batchAgent, "targets": parent.Targets, "return_fields": []string{"summary"}, "isolation": "native_readonly_v1", "payer_ref": o.actor}, code, nil
}

func (o batchOwner) authorize(tx pgx.Tx, body batchApproval) (any, int, error) {
	ctx := o.ctx
	p, err := batchPolicyFor(ctx, tx, o.cfg.WorkDeploymentID, o.actor)
	if err != nil {
		return nil, 0, err
	}
	a, err := lockBatchAuthorization(ctx, tx, "actor_id=$1 AND deployment_id=$2 AND preview_ref=$3", o.actor, p.deployment, body.Preview)
	if err != nil {
		return nil, 0, err
	}
	replay, err := o.operation(tx, a)
	if err != nil {
		return nil, 0, err
	}
	if !hmac.Equal(a.planHash, o.batchDigest("plan", body.Plan)) {
		return nil, 0, errBatchDenied
	}
	if err = a.check(ctx, tx, p, true, nil); err != nil {
		return nil, 0, err
	}
	if replay {
		result, e := o.receipt(tx, a)
		return result, 200, e
	}
	if a.state != "previewed" {
		return nil, 0, errBatchDenied
	}
	if _, err = batchEvaluate(ctx, tx, p, body.Plan); err != nil {
		return nil, 0, err
	}
	ref := uuid.New()
	tag, err := tx.Exec(ctx, `UPDATE runtime_delegation_authorizations SET authorization_ref=$2,
        state='authorized',authorized_at=clock_timestamp(),revision=revision+1
        WHERE preview_ref=$1 AND state='previewed' AND expires_at>clock_timestamp()`, a.preview, ref)
	if err != nil {
		return nil, 0, err
	}
	if tag.RowsAffected() != 1 {
		return nil, 0, errBatchExpired
	}
	a.ref = &ref
	a.state = "authorized"
	if err = o.record(tx, a); err != nil {
		return nil, 0, err
	}
	result, err := o.receipt(tx, a)
	return result, 201, err
}

func (o batchOwner) launch(body batchLaunch) (batchReceipt, int, error) {
	var a batchAuthorization
	validate := func(ctx context.Context, tx pgx.Tx) error {
		if err := o.identify(tx); err != nil {
			return err
		}
		p, err := batchPolicyFor(ctx, tx, o.cfg.WorkDeploymentID, o.actor)
		if err != nil {
			return err
		}
		a, err = lockBatchAuthorization(ctx, tx, "actor_id=$1 AND deployment_id=$2 AND authorization_ref=$3", o.actor, p.deployment, body.Ref)
		if err != nil {
			return err
		}
		replay, err := o.operation(tx, a)
		if err != nil {
			return err
		}
		if a.intent != body.Intent || !hmac.Equal(o.batchDigest("input", body.Launch), a.launchHash) || a.parent != body.Launch.AgentID {
			return errBatchDenied
		}
		if a.state != "authorized" && !(replay && a.state == "consumed") {
			return errBatchDenied
		}
		if err = a.check(ctx, tx, p, true, nil); err != nil {
			return err
		}
		return batchCheckInput(ctx, tx, a.parent, body.Launch.Input)
	}
	if err := pgx.BeginFunc(o.ctx, o.pool, func(tx pgx.Tx) error { return validate(o.ctx, tx) }); err != nil {
		return batchReceipt{}, 0, err
	}
	key := "authorized-run-" + hex.EncodeToString(o.batchDigest("launch-intent", []any{o.actor, body.Intent}))
	request := &RunRequest{AgentID: body.Launch.AgentID.String(), Input: body.Launch.Input.value(), IdempotencyKey: key,
		CreationProtocol: "authorized", CreationMethod: "authorized-runs"}
	_, response, err := o.createRunningRun(o.ctx, o.actor, request, "web", createRunOptions{
		batchRole: "parent", beforeCreate: validate, singleAcceptedExecution: true,
		beforeReplay: func(ctx context.Context, id uuid.UUID) error {
			return pgx.BeginFunc(ctx, o.pool, func(tx pgx.Tx) error {
				if e := validate(ctx, tx); e != nil {
					return e
				}
				if a.run == nil || *a.run != id {
					return errBatchDenied
				}
				return nil
			})
		},
		afterCreate: func(ctx context.Context, tx pgx.Tx, id uuid.UUID) error {
			tag, e := tx.Exec(ctx, `UPDATE runtime_delegation_authorizations SET state='consumed',parent_run_id=$2,
                consumed_at=clock_timestamp(),revision=revision+1 WHERE preview_ref=$1 AND state='authorized'
                AND parent_run_id IS NULL AND expires_at>clock_timestamp()`, a.preview, id)
			if e != nil {
				return e
			}
			if tag.RowsAffected() != 1 {
				return errBatchExpired
			}
			return o.record(tx, a)
		},
	})
	if err != nil {
		return batchReceipt{}, 0, err
	}
	code := 202
	if response.Replayed {
		code = 200
	}
	result, err := o.getReceipt(body.Ref)
	return result, code, err
}

func (o batchOwner) revoke(tx pgx.Tx, ref uuid.UUID) error {
	a, err := lockBatchAuthorization(o.ctx, tx, "actor_id=$1 AND deployment_id=$2 AND authorization_ref=$3", o.actor, o.cfg.WorkDeploymentID, ref)
	if err != nil {
		return err
	}
	replay, err := o.operation(tx, a)
	if err != nil || replay {
		return err
	}
	if a.state != "authorized" && a.state != "consumed" {
		return errBatchDenied
	}
	_, err = tx.Exec(o.ctx, `UPDATE runtime_delegation_authorizations SET state='revoked',
        closed_at=clock_timestamp(),revision=revision+1 WHERE preview_ref=$1`, a.preview)
	if err != nil {
		return err
	}
	return o.record(tx, a)
}
