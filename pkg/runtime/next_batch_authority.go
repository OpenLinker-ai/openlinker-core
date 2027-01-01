package runtime

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
)

type batchPolicy struct {
	deployment                                        string
	actor                                             uuid.UUID
	incarnation, control, token, epoch, policy, pilot int64
	max, globalSlots, userSlots                       int
	globalCost, userCost, parentCost                  int64
	now                                               time.Time
}

type batchAuthorization struct {
	preview, actor, parent, operator, intent                    uuid.UUID
	ref, run, attempt                                           *uuid.UUID
	deployment, state                                           string
	incarnation, control, token, epoch, policy, pilot, revision int64
	min, max, count                                             int
	cost                                                        int64
	planHash, launchHash, machineHash                           []byte
	issued, expires, start, finish                              time.Time
}

type batchAgent struct {
	ID       uuid.UUID `json:"agent_id"`
	Name     string    `json:"name"`
	Operator uuid.UUID `json:"operator_ref"`
}

type batchTarget struct {
	ID         uuid.UUID `json:"target_ref"`
	Name       string    `json:"name"`
	Operator   uuid.UUID `json:"operator_ref"`
	Cost       int64     `json:"cost_cap"`
	generation int64
}

type batchParent struct {
	batchAgent
	Max     int           `json:"max_parallel"`
	Targets []batchTarget `json:"targets"`
}

func batchInstalled(ctx context.Context, q db.DBTX) (bool, error) {
	var installed bool
	err := q.QueryRow(ctx, `SELECT to_regclass('public.runtime_delegation_authorizations') IS NOT NULL
        AND to_regclass('public.runtime_delegation_joins') IS NOT NULL`).Scan(&installed)
	return installed, err
}

func batchMode(ctx context.Context, tx pgx.Tx, deployment string) error {
	if deployment == "" {
		return errBatchDenied
	}
	if err := workauthority.CheckWrite(ctx, tx); err != nil {
		return errBatchDenied
	}
	var current string
	err := tx.QueryRow(ctx, `SELECT deployment::text FROM work_mode WHERE singleton AND ready AND verified AND mode<>'blocked' FOR SHARE`).Scan(&current)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && current != deployment {
		return errBatchDenied
	}
	return err
}

func batchPolicyFor(ctx context.Context, tx pgx.Tx, deployment string, actor uuid.UUID) (batchPolicy, error) {
	p := batchPolicy{deployment: deployment, actor: actor}
	if err := batchMode(ctx, tx, deployment); err != nil {
		return p, err
	}
	err := tx.QueryRow(ctx, `SELECT w.incarnation,w.control_epoch,u.token_version,coalesce(a.epoch,0),
        p.generation,m.generation,least(p.max_parallel,m.max_parallel,p.global_slots,p.user_slots),
        p.global_slots,p.user_slots,p.global_cost,p.user_cost,p.parent_cost,clock_timestamp()
        FROM runtime_delegation_policy p JOIN runtime_delegation_pilots m USING(deployment_id)
        JOIN work_mode w ON w.deployment::text=p.deployment_id AND w.singleton
        JOIN users u ON u.id=m.user_id LEFT JOIN work_accounts a ON a.user_id=u.id
        WHERE p.deployment_id=$1 AND m.user_id=$2 AND p.mode='on' AND m.enabled
        AND u.disabled_at IS NULL AND u.deleted_at IS NULL
        AND (a.user_id IS NULL OR NOT a.erased AND a.invalidated_at IS NULL)
        FOR SHARE OF p,m,u`, deployment, actor).Scan(&p.incarnation, &p.control, &p.token, &p.epoch, &p.policy, &p.pilot,
		&p.max, &p.globalSlots, &p.userSlots, &p.globalCost, &p.userCost, &p.parentCost, &p.now)
	if errors.Is(err, pgx.ErrNoRows) {
		return p, errBatchDenied
	}
	return p, err
}

const batchAuthorizationSQL = `SELECT a.preview_ref,a.actor_id,a.parent_agent_id,a.parent_operator_id,a.launch_intent,
    a.authorization_ref,a.parent_run_id,a.parent_attempt_id,a.deployment_id,a.state,
    a.incarnation,a.control_epoch,a.token_version,a.account_epoch,a.policy_generation,a.pilot_generation,a.revision,
    a.min_parallel,a.max_parallel,a.slot_count,a.cost_cap,a.plan_hash,a.launch_hash,a.machine_hash,
    a.issued_at,a.expires_at,a.start_by,a.finish_by FROM runtime_delegation_authorizations a WHERE `

func lockBatchAuthorization(ctx context.Context, tx pgx.Tx, where string, args ...any) (batchAuthorization, error) {
	var a batchAuthorization
	err := tx.QueryRow(ctx, batchAuthorizationSQL+where+" FOR UPDATE OF a", args...).Scan(&a.preview, &a.actor, &a.parent, &a.operator, &a.intent,
		&a.ref, &a.run, &a.attempt, &a.deployment, &a.state, &a.incarnation, &a.control, &a.token, &a.epoch, &a.policy, &a.pilot, &a.revision,
		&a.min, &a.max, &a.count, &a.cost, &a.planHash, &a.launchHash, &a.machineHash, &a.issued, &a.expires, &a.start, &a.finish)
	if errors.Is(err, pgx.ErrNoRows) {
		return a, errBatchNotFound
	}
	return a, err
}

func (a batchAuthorization) allows(p batchPolicy) bool {
	return a.deployment == p.deployment && a.actor == p.actor && a.incarnation == p.incarnation &&
		a.control == p.control && a.token == p.token && a.epoch == p.epoch && a.policy == p.policy && a.pilot == p.pilot &&
		a.min <= p.max && a.cost <= min(p.parentCost, p.userCost, p.globalCost)
}

type agentHold string

const (
	agentWorking  agentHold = " FOR SHARE OF a"
	agentSettling agentHold = " FOR KEY SHARE OF a"
)

const batchAvailableAgent = `
    a.connection_mode='runtime' AND a.lifecycle_status='active' AND NOT a.browser_execution_profile
    AND (a.visibility IN ('public','unlisted') OR a.creator_id=$1)
    AND EXISTS(SELECT FROM users operator WHERE operator.id=a.creator_id AND operator.deleted_at IS NULL AND operator.disabled_at IS NULL)
    AND NOT EXISTS(SELECT FROM runtime_agent_execution_profiles ep WHERE ep.agent_id=a.id AND ep.execution_profile='browser')
    AND NOT EXISTS(SELECT FROM runtime_agent_browser_policy_intents bp WHERE bp.agent_id=a.id)
    AND NOT EXISTS(SELECT FROM interaction_policies i WHERE i.agent_id=a.id AND i.enabled)
    AND NOT EXISTS(SELECT FROM agent_mcp_bindings b WHERE b.agent_id=a.id AND b.status<>'disabled')
    AND NOT EXISTS(SELECT FROM agent_skill_package_bindings b WHERE b.agent_id=a.id AND b.status<>'disabled')
    AND (NOT $3::boolean OR NOT EXISTS(SELECT FROM agent_call_policies cp WHERE cp.agent_id=a.id
        AND (cp.callable_by='private' OR (cp.callable_by='same_creator' AND a.creator_id<>$4))))
    AND (NOT $5::boolean OR EXISTS(
        SELECT FROM runtime_sessions s
        JOIN runtime_nodes n ON n.node_id=s.node_id AND n.status='active' AND n.revoked_at IS NULL
            AND n.device_certificate_serial=s.device_certificate_serial AND n.runtime_contract_digest=s.runtime_contract_digest
        JOIN agent_tokens t ON t.id=s.credential_id AND t.agent_id=s.agent_id AND t.creator_user_id=a.creator_id
        JOIN runtime_node_bindings nb ON nb.node_id=n.node_id AND nb.credential_id=t.id AND nb.agent_id=s.agent_id
            AND nb.public_key_thumbprint=n.device_public_key_thumbprint
        JOIN runtime_session_attachments at ON at.runtime_session_id=s.runtime_session_id
            AND at.detached_at IS NULL AND at.core_instance_id=s.attached_core_instance_id
        WHERE s.agent_id=a.id AND s.status='active' AND s.protocol_version=2 AND s.runtime_contract_digest=$6
        AND s.disconnected_at IS NULL AND s.heartbeat_at>clock_timestamp()-$7::bigint*interval '1 millisecond'
        AND t.status='active_runtime' AND t.revoked_at IS NULL AND (t.expires_at IS NULL OR t.expires_at>clock_timestamp())
        AND t.scopes @> ARRAY['agent:pull']::text[] AND s.features @> $8::text[] AND n.features @> $8::text[]
        AND CASE WHEN $3 THEN public.runtime_native_matches(s.features,$10) AND public.runtime_native_matches(n.features,$10)
            ELSE (NOT ('delegation_readonly.v1'=ANY(s.features)) OR 'delegation_parent.v1'=ANY(s.features))
                AND (NOT ('delegation_readonly.v1'=ANY(n.features)) OR 'delegation_parent.v1'=ANY(n.features)) END
        AND ($9::uuid IS NULL OR s.runtime_session_id=$9)
    ))`

func batchAgentFor(ctx context.Context, tx pgx.Tx, actor, agent, caller uuid.UUID, live bool, session *uuid.UUID, binding string, hold agentHold) (batchAgent, error) {
	var target batchAgent
	features := []string{RuntimeDelegatedRunReadFeature, batchFeature, joinFeature}
	if caller != uuid.Nil {
		features = append(features, batchReadonlyFeature)
	}
	err := tx.QueryRow(ctx, `SELECT a.id,a.name,a.creator_id FROM agents a WHERE a.id=$2 AND `+batchAvailableAgent+string(hold),
		actor, agent, caller != uuid.Nil, caller, live, RuntimeContractDigest, defaultRuntimeHeartbeatTTL.Milliseconds(), features, session, binding).Scan(
		&target.ID, &target.Name, &target.Operator)
	if errors.Is(err, pgx.ErrNoRows) {
		return target, errBatchDenied
	}
	return target, err
}

func batchTargetFor(ctx context.Context, tx pgx.Tx, p batchPolicy, parent batchAgent, target uuid.UUID, live bool, session *uuid.UUID, hold agentHold) (batchTarget, error) {
	var t batchTarget
	var binding string
	err := tx.QueryRow(ctx, `SELECT t.target_agent_id,t.operator_id,t.generation,t.cost_units,b.native_binding
        FROM runtime_delegation_targets t JOIN public.runtime_native_bindings b ON b.agent_id=t.target_agent_id
            AND b.operator_id=t.operator_id AND b.generation=t.native_generation AND b.enabled
        WHERE t.deployment_id=$1 AND t.parent_agent_id=$2 AND t.target_agent_id=$3 AND t.readonly_verified FOR SHARE OF t,b`,
		p.deployment, parent.ID, target).Scan(&t.ID, &t.Operator, &t.generation, &t.Cost, &binding)
	if errors.Is(err, pgx.ErrNoRows) {
		return t, errBatchDenied
	}
	if err != nil {
		return t, err
	}
	agent, err := batchAgentFor(ctx, tx, p.actor, target, parent.Operator, live, session, binding, hold)
	if err != nil {
		return t, err
	}
	if agent.Operator != t.Operator {
		return t, errBatchDenied
	}
	t.Name = agent.Name
	return t, nil
}

func batchCheckInput(ctx context.Context, tx pgx.Tx, id uuid.UUID, input batchInput) error {
	agent, err := db.New(tx).GetAgentRunTargetByID(ctx, id)
	if err != nil {
		return err
	}
	if _, err = validateRunTargetApplicationInput(agent, input.value()); err != nil {
		return errBatchDenied
	}
	return nil
}

func batchEvaluate(ctx context.Context, tx pgx.Tx, p batchPolicy, plan batchPlan) (batchParent, error) {
	var out batchParent
	if _, _, err := plan.bounds(p.now); err != nil || plan.Min > p.max || plan.Cost > min(p.globalCost, p.userCost, p.parentCost) {
		return out, errBatchDenied
	}
	parent, err := batchAgentFor(ctx, tx, p.actor, plan.Launch.AgentID, uuid.Nil, true, nil, "", agentWorking)
	if err != nil {
		return out, err
	}
	if err = batchCheckInput(ctx, tx, parent.ID, plan.Launch.Input); err != nil {
		return out, err
	}
	out = batchParent{batchAgent: parent, Max: p.max, Targets: make([]batchTarget, len(plan.Children))}
	order := make([]int, len(plan.Children))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(i, j int) int { return batchCompareUUID(plan.Children[i].Target, plan.Children[j].Target) })
	for _, index := range order {
		slot := plan.Children[index]
		t, e := batchTargetFor(ctx, tx, p, parent, slot.Target, true, nil, agentWorking)
		if e != nil {
			return out, e
		}
		if t.Cost != slot.Cost {
			return out, errBatchDenied
		}
		if err = batchCheckInput(ctx, tx, slot.Target, slot.Input); err != nil {
			return out, err
		}
		out.Targets[index] = t
	}
	return out, nil
}

func batchCompareUUID(a, b uuid.UUID) int {
	for i := range a {
		if a[i] != b[i] {
			return int(a[i]) - int(b[i])
		}
	}
	return 0
}

func (a batchAuthorization) target(ctx context.Context, tx pgx.Tx, p batchPolicy, id uuid.UUID, live bool, session *uuid.UUID, hold agentHold) error {
	t, err := batchTargetFor(ctx, tx, p, batchAgent{ID: a.parent, Operator: a.operator}, id, live, session, hold)
	if err != nil {
		return err
	}
	var approved bool
	err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM runtime_delegation_approved_slots
        WHERE preview_ref=$1 AND target_agent_id=$2 AND target_generation=$3 AND operator_id=$4 AND cost_units=$5)`,
		a.preview, id, t.generation, t.Operator, t.Cost).Scan(&approved)
	if err == nil && !approved {
		return errBatchDenied
	}
	return err
}

func (a batchAuthorization) check(ctx context.Context, tx pgx.Tx, p batchPolicy, all bool, session *uuid.UUID) error {
	return a.checkHeld(ctx, tx, p, all, session, agentWorking)
}

func (a batchAuthorization) checkHeld(ctx context.Context, tx pgx.Tx, p batchPolicy, all bool, session *uuid.UUID, hold agentHold) error {
	if !a.allows(p) || a.state != "consumed" && a.state != "authorized" && a.state != "previewed" {
		return errBatchDenied
	}
	if !p.now.Before(a.finish) || a.state != "consumed" && !p.now.Before(a.expires) {
		return errBatchExpired
	}
	parent, err := batchAgentFor(ctx, tx, p.actor, a.parent, uuid.Nil, true, session, "", hold)
	if err != nil {
		return err
	}
	if parent.Operator != a.operator {
		return errBatchDenied
	}
	if !all {
		return nil
	}
	rows, err := tx.Query(ctx, `SELECT target_agent_id FROM runtime_delegation_approved_slots WHERE preview_ref=$1 ORDER BY target_agent_id`, a.preview)
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return err
	}
	if len(ids) != a.count {
		return errBatchDenied
	}
	for _, id := range ids {
		if err = a.target(ctx, tx, p, id, true, nil, hold); err != nil {
			return err
		}
	}
	return nil
}
