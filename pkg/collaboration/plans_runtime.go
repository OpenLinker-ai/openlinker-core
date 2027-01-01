package collaboration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/OpenLinker-ai/openlinker-core/pkg/attachment"
	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/inputschema"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func planAgentTarget(c *command, owner string, template M) error {
	if c.runtime == nil {
		return fail(503, "runtime_unavailable")
	}
	if e := runtime.RequireRuntimeClusterOperation(c.ctx, c.tx, runtime.RuntimeClusterNewRun); e != nil {
		return fail(503, "runtime_unavailable")
	}
	agent, e := uuid.Parse(str(template, "agent_id"))
	input := obj(template, "input")
	if e != nil || agent == uuid.Nil || input == nil {
		return fail(422, "invalid_target")
	}
	for key := range input {
		if attachment.IsAttachmentField(key) {
			return fail(422, "invalid_target")
		}
	}
	var active bool
	e = c.tx.QueryRow(c.ctx, `SELECT true FROM agents a WHERE a.id=$1 AND a.lifecycle_status='active'
		AND NOT a.browser_execution_profile AND (a.creator_id=$2 OR a.visibility IN ('public','unlisted'))
		AND NOT EXISTS(SELECT 1 FROM runtime_agent_execution_profiles ep WHERE ep.agent_id=a.id AND ep.execution_profile='browser')
		FOR SHARE OF a`, agent, owner).Scan(&active)
	if e != nil {
		return e
	}
	target, e := db.New(c.tx).GetAgentRunTargetByID(c.ctx, agent)
	if e != nil {
		return e
	}
	if target.CapabilityVersion != nil {
		var schema M
		decoder := json.NewDecoder(bytes.NewReader(target.CapabilityInputSchema))
		decoder.UseNumber()
		if *target.CapabilityVersion < 1 || decoder.Decode(&schema) != nil || schema == nil || inputschema.ValidateInputSchema(schema) != nil || inputschema.ValidateInput(input, schema) != nil {
			return fail(422, "invalid_target")
		}
	}
	return c.resample()
}

func planRequest(occurrence string, template M) *runtime.RunRequest {
	return &runtime.RunRequest{
		AgentID: str(template, "agent_id"), Input: obj(template, "input"),
		IdempotencyKey: "plan/" + occurrence, CreationProtocol: "plan", CreationMethod: "plans.run",
	}
}

func planRunEvidence(c *command, owner string) error {
	rows, e := c.tx.Query(c.ctx, `SELECT o.run_id FROM work_plan_occurrences o
		JOIN work_plans p ON p.id=o.plan_id JOIN runs r ON r.id=o.run_id AND r.user_id=p.owner_id
		WHERE o.resolved_at IS NULL AND o.run_id IS NOT NULL AND r.status<>'running' AND r.finished_at IS NOT NULL
		AND ($1::uuid IS NULL OR p.owner_id=$1)
		AND (o.next_attempt_at IS NULL OR o.next_attempt_at<=$2 OR $1::uuid IS NOT NULL)
		ORDER BY o.next_attempt_at NULLS FIRST,o.id LIMIT 128 FOR UPDATE OF o SKIP LOCKED`, planOptional(owner), c.now)
	if e != nil {
		return e
	}
	ids, e := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if e != nil || len(ids) == 0 {
		return e
	}
	evidence, e := runtime.WorkFlowChildStops(c.ctx, c.tx, ids)
	if e != nil {
		return e
	}
	for _, rid := range ids {
		outcome := evidence[rid]
		settled := outcome == "natural" || outcome == "stopped"
		_, e = c.tx.Exec(c.ctx, `UPDATE work_plan_occurrences o SET status=CASE WHEN $2 THEN 'created' ELSE 'needs_check' END,
			resolved_at=CASE WHEN $2 THEN r.finished_at END,
			next_attempt_at=CASE WHEN NOT $2 THEN clock_timestamp()+interval '15 minutes' END
			FROM runs r WHERE o.run_id=r.id AND r.id=$1 AND o.resolved_at IS NULL AND r.finished_at IS NOT NULL
			AND ($2 OR o.status='created' OR o.next_attempt_at IS NULL OR o.next_attempt_at<=clock_timestamp())`, rid, settled)
		if e != nil {
			return e
		}
	}
	return nil
}

func planRunBudget(c *command, owner, except string) error {
	if e := planRunEvidence(c, owner); e != nil {
		return e
	}
	var count int
	e := c.tx.QueryRow(c.ctx, `SELECT count(*) FROM work_plan_occurrences o
		JOIN work_plans p ON p.id=o.plan_id
		WHERE p.owner_id=$1 AND p.goal='agent' AND o.id IS DISTINCT FROM $2::uuid AND o.resolved_at IS NULL
		AND o.status IN ('pending','needs_check','created')`, owner, planOptional(except)).Scan(&count)
	if e != nil {
		return e
	}
	if count >= 10 {
		return retryAfter(15)
	}
	return nil
}

type planLaunch struct {
	ID, Plan, Claim, Owner string
	Deadline               time.Time
	Key, Fingerprint       []byte
	Template               M
	Service                *runtime.Service
}

func (l *planLaunch) validate(c *command) error {
	p, e := planLoad(c, l.Plan, true)
	if e != nil {
		return e
	}
	var key, fingerprint []byte
	var chosen, deadline time.Time
	var template M
	e = c.tx.QueryRow(c.ctx, `SELECT o.chosen_at,o.launch_deadline,o.launch_key_hash,o.launch_fingerprint,r.template
		FROM work_plan_occurrences o JOIN work_plan_rules r ON r.plan_id=o.plan_id AND r.version=o.rule_version
		WHERE o.id=$1 AND o.plan_id=$2 AND o.status='pending' AND ($3::uuid IS NULL OR o.claim_id=$3) FOR UPDATE OF o`, l.ID, l.Plan, planOptional(l.Claim)).Scan(&chosen, &deadline, &key, &fingerprint, &template)
	if e != nil {
		return e
	}
	if p.Goal != "agent" || !planCurrent(c, p) || chosen.Before(p.Active) || !c.now.Before(deadline) {
		return fail(409, "period_closed")
	}
	if e = p.qualified(c); e != nil {
		return e
	}
	if e = planAgentTarget(c, p.Owner, template); e != nil {
		return e
	}
	if e = planAccountBudget(c, p.Owner); e != nil {
		return e
	}
	if e = planRunBudget(c, p.Owner, l.ID); e != nil {
		return e
	}
	if l.Service == nil {
		return fail(503, "runtime_unavailable")
	}
	identity, e := l.Service.PrepareRunCreationIdentity(planRequest(l.ID, template), "api")
	if e != nil || !bytes.Equal(identity.IdempotencyKeyHash, key) || !bytes.Equal(identity.CreationFingerprint, fingerprint) {
		return fail(409, "identity_conflict")
	}
	if l.Claim == "" {
		l.Owner, l.Deadline, l.Key, l.Fingerprint, l.Template = p.Owner, deadline, key, fingerprint, template
	} else if l.Owner != p.Owner || !l.Deadline.Equal(deadline) || !bytes.Equal(l.Key, key) || !bytes.Equal(l.Fingerprint, fingerprint) {
		return fail(409, "identity_conflict")
	}
	if e = c.resample(); e != nil {
		return e
	}
	if !c.now.Before(deadline) {
		return fail(409, "period_closed")
	}
	return nil
}

func (l *planLaunch) before(ctx context.Context, tx pgx.Tx) error {
	c := &command{ctx: ctx, tx: tx, runtime: l.Service}
	if e := c.loadMode(" FOR SHARE", false); e != nil {
		return e
	}
	return l.validate(c)
}

func (l *planLaunch) after(ctx context.Context, tx pgx.Tx, runID uuid.UUID) error {
	tag, e := tx.Exec(ctx, `WITH bound AS (UPDATE work_plan_occurrences o SET status='created',run_id=r.id,claim_id=NULL,next_attempt_at=NULL
		FROM runs r WHERE o.id=$1 AND o.claim_id=$2 AND o.status='pending' AND o.plan_id=$3
		AND r.id=$4 AND r.user_id=$5 AND r.agent_id=$6 AND r.source='api'
		AND r.idempotency_key_hash=o.launch_key_hash AND r.idempotency_fingerprint=o.launch_fingerprint
		AND o.launch_deadline>clock_timestamp() RETURNING o.plan_id,o.period_key)
		UPDATE work_plan_periods p SET revision=revision+1 FROM bound b WHERE p.plan_id=b.plan_id AND p.period_key=b.period_key`, l.ID, l.Claim, l.Plan, runID, l.Owner, str(l.Template, "agent_id"))
	if e != nil {
		return e
	}
	if tag.RowsAffected() != 1 {
		return fail(409, "period_closed")
	}
	return nil
}

func (l *planLaunch) settle(ctx context.Context, tx pgx.Tx, cause error) error {
	status := "pending"
	var apiErr *httpx.HTTPError
	if p := knownProblem(cause); p != nil {
		switch {
		case p.reason == "identity_conflict":
			status = "needs_check"
		case p.status < 500 && p.status != 429:
			status = "missed"
		}
	} else if errors.As(cause, &apiErr) && apiErr.Status < 500 && apiErr.Status != 429 {
		status = "missed"
	}
	if cause == nil {
		status = "needs_check"
	}
	_, e := tx.Exec(ctx, `WITH check_launch AS (
		SELECT o.id,CASE
		WHEN EXISTS (SELECT 1 FROM runs r WHERE r.user_id=p.owner_id AND r.idempotency_key_hash=o.launch_key_hash) THEN 'needs_check'
		WHEN $3::text='pending' AND o.launch_deadline<=clock_timestamp() THEN 'missed'
		ELSE $3 END AS outcome
		FROM work_plan_occurrences o JOIN work_plans p ON p.id=o.plan_id
		WHERE o.id=$1 AND o.status='pending' AND ($2::uuid IS NULL OR o.claim_id=$2)
		FOR UPDATE OF o
	) UPDATE work_plan_occurrences o SET status=a.outcome,claim_id=NULL,
		next_attempt_at=CASE WHEN a.outcome='pending' THEN LEAST(o.launch_deadline,clock_timestamp()+interval '15 seconds') END,
		resolved_at=CASE WHEN a.outcome='missed' THEN clock_timestamp() END
		FROM check_launch a WHERE o.id=a.id AND o.status='pending' AND ($2::uuid IS NULL OR o.claim_id=$2)`, l.ID, planOptional(l.Claim), status)
	return e
}

func DispatchPlanRuns(ctx context.Context, pool *pgxpool.Pool, service *runtime.Service) error {
	if pool == nil {
		return fail(503, "unavailable")
	}
	l := &planLaunch{Service: service}
	e := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		c := &command{ctx: ctx, tx: tx, pool: pool, runtime: service}
		if e := c.loadMode(" FOR SHARE", false); e != nil {
			return e
		}
		err := tx.QueryRow(ctx, `SELECT o.id::text,p.id::text FROM work_plan_occurrences o
			JOIN work_plans p ON p.id=o.plan_id WHERE o.status='pending' AND o.next_attempt_at<=$1
			ORDER BY o.next_attempt_at,o.id LIMIT 1 FOR UPDATE OF p SKIP LOCKED`, c.now).Scan(&l.ID, &l.Plan)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if err = l.validate(c); err != nil {
			if knownProblem(err) == nil {
				return err
			}
			return l.settle(ctx, tx, err)
		}
		var existing bool
		if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM runs WHERE user_id=$1 AND idempotency_key_hash=$2)`, l.Owner, l.Key).Scan(&existing); err != nil {
			return err
		}
		if existing {
			return l.settle(ctx, tx, nil)
		}
		l.Claim = id()
		tag, err := tx.Exec(ctx, `UPDATE work_plan_occurrences SET claim_id=$2,
			next_attempt_at=LEAST(launch_deadline,clock_timestamp()+interval '30 seconds')
			WHERE id=$1 AND status='pending' AND launch_deadline>clock_timestamp()`, l.ID, l.Claim)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			l.Claim = ""
			return l.settle(ctx, tx, fail(409, "period_closed"))
		}
		return nil
	})
	if e != nil || l.Claim == "" {
		return e
	}
	actor, e := uuid.Parse(l.Owner)
	if e != nil {
		return e
	}
	_, launchErr := service.StartPlanRunWithFence(ctx, actor, planRequest(l.ID, l.Template), l.before, l.after)
	var retrying bool
	e = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if err := l.settle(ctx, tx, launchErr); err != nil || launchErr == nil {
			return err
		}
		return tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM work_plan_occurrences WHERE id=$1 AND status='pending' AND claim_id IS NULL)", l.ID).Scan(&retrying)
	})
	if e == nil && retrying {
		return launchErr
	}
	return e
}
