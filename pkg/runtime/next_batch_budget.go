package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type batchBudget struct {
	free, keys int
	remaining  int64
}

func batchGroupKey(parent uuid.UUID, key string) []byte {
	sum := sha256.Sum256([]byte(parent.String() + "\x00" + key))
	fixed, _ := HashIdempotencyKey("native-delegation-" + hex.EncodeToString(sum[:]))
	return fixed[:]
}

func batchSlotKey(work uuid.UUID) string {
	return "batch-slot-" + work.String()
}

func lockDelegationBudget(ctx context.Context, tx pgx.Tx, actor uuid.UUID) error {
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(182086,134)`); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('delegation-budget:'||$1::text,0))`, actor.String())
	return err
}

func lockDelegationAncestors(ctx context.Context, tx pgx.Tx, actor, parent, target uuid.UUID, depth int32, strict bool) error {
	if depth <= 0 {
		depth = defaultRuntimeDelegationDepth
	}
	rows, err := tx.Query(ctx, `WITH RECURSIVE tree(id,depth) AS (
        SELECT $1::uuid,0 UNION ALL SELECT d.parent_run_id,t.depth+1 FROM tree t
        JOIN run_delegations d ON d.child_run_id=t.id WHERE t.depth<$2
    ) SELECT r.id,r.agent_id,r.user_id,r.status='running',r.cancel_request_id IS NOT NULL OR r.cancel_state IS NOT NULL,
        r.request_metadata #> '{_openlinker_runtime_authority,delegation_role}' IS NOT NULL
        FROM tree t JOIN runs r ON r.id=t.id ORDER BY t.depth DESC FOR UPDATE OF r`, parent, depth)
	if err != nil {
		return err
	}
	defer rows.Close()
	n := 0
	closed := false
	for rows.Next() {
		var runID, agentID, userID uuid.UUID
		var running, canceled, marked bool
		if err := rows.Scan(&runID, &agentID, &userID, &running, &canceled, &marked); err != nil {
			return err
		}
		n++
		closed = closed || !running
		strict = strict || marked
		if n > int(depth) || agentID == target || userID != actor || canceled || !running && runID == parent || closed && strict {
			return newRuntimeLeaseError(RuntimeLeaseErrorStaleLease, nil)
		}
	}
	if err = rows.Err(); err != nil {
		return err
	}
	if n == 0 {
		return errBatchDenied
	}
	return nil
}

type SingleDelegationScope uint8

const (
	OrdinarySingleDelegation SingleDelegationScope = iota + 1
	ApprovedSingleDelegation
)

func SingleDelegationTerminals(ctx context.Context, tx pgx.Tx, ids []uuid.UUID) (map[uuid.UUID]SingleDelegationScope, error) {
	scopes := make(map[uuid.UUID]SingleDelegationScope, len(ids))
	if len(ids) == 0 {
		return scopes, nil
	}
	rows, err := tx.Query(ctx, `SELECT c.child_run_id,a.parent_run_id IS NOT NULL
        FROM public.runtime_delegation_capacity c
        JOIN public.run_delegations d ON d.child_run_id=c.child_run_id AND d.parent_run_id=c.parent_run_id
        JOIN public.runs p ON p.id=c.parent_run_id AND p.agent_id=d.caller_agent_id AND p.user_id=c.actor_id
        JOIN public.run_attempts t ON t.id=c.parent_attempt_id AND t.run_id=p.id AND t.agent_id=p.agent_id
        JOIN public.runs r ON r.id=c.child_run_id AND r.user_id=c.actor_id
        LEFT JOIN public.runtime_delegation_authorizations a ON a.parent_run_id=p.id
        WHERE c.kind='single' AND c.child_run_id=ANY($1::uuid[]) AND t.accepted_at IS NOT NULL
        AND c.cost_units=c.consumed_units AND c.returned_units=0 AND c.cost_units>0
        AND r.status<>'running' AND r.terminal_event_id IS NOT NULL AND r.finished_at IS NOT NULL
        AND (a.parent_run_id IS NULL AND p.request_metadata #> '{_openlinker_runtime_authority,delegation_role}' IS NULL
            AND NOT EXISTS(SELECT FROM public.runtime_delegation_authorizations x WHERE x.parent_attempt_id=t.id)
          OR a.parent_attempt_id=t.id AND a.actor_id=c.actor_id AND a.deployment_id=c.deployment_id
            AND a.parent_agent_id=p.agent_id AND a.authorization_ref IS NOT NULL
            AND p.request_metadata #>> '{_openlinker_runtime_authority,delegation_role}'='parent')`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id uuid.UUID
		var approved bool
		if err := rows.Scan(&id, &approved); err != nil {
			return nil, err
		}
		if approved {
			scopes[id] = ApprovedSingleDelegation
		} else {
			scopes[id] = OrdinarySingleDelegation
		}
	}
	return scopes, rows.Err()
}

func releaseSingleDelegations(ctx context.Context, tx pgx.Tx) error {
	rows, err := tx.Query(ctx, `SELECT c.child_run_id,coalesce(r.error_code='STOP_UNCONFIRMED',false)
        FROM runtime_delegation_capacity c JOIN runs r ON r.id=c.child_run_id
        WHERE c.active AND c.kind='single' AND r.status<>'running'
        ORDER BY c.reserved_at,c.work_ref LIMIT 500 FOR UPDATE OF c SKIP LOCKED`)
	if err != nil {
		return err
	}
	var ids []uuid.UUID
	var id uuid.UUID
	var unknown bool
	reported := make(map[uuid.UUID]bool)
	_, err = pgx.ForEachRow(rows, []any{&id, &unknown}, func() error {
		ids = append(ids, id)
		reported[id] = unknown
		return nil
	})
	if err != nil || len(ids) == 0 {
		return err
	}
	scopes, err := SingleDelegationTerminals(ctx, tx, ids)
	if err != nil {
		return err
	}
	released := make([]uuid.UUID, 0, len(ids))
	approved := make([]uuid.UUID, 0, len(ids))
	for _, id := range ids {
		if scopes[id] == OrdinarySingleDelegation {
			released = append(released, id)
		} else if scopes[id] == ApprovedSingleDelegation && !reported[id] {
			approved = append(approved, id)
		}
	}
	proofs, err := WorkFlowChildStops(ctx, tx, approved)
	if err != nil {
		return err
	}
	for _, id := range approved {
		if proofs[id] == "natural" || proofs[id] == "stopped" {
			released = append(released, id)
		}
	}
	if len(released) == 0 {
		return nil
	}
	_, err = tx.Exec(ctx, `UPDATE runtime_delegation_capacity SET active=false,released_at=clock_timestamp()
        WHERE kind='single' AND active AND child_run_id=ANY($1::uuid[])`, released)
	return err
}

func delegationAvailability(ctx context.Context, tx pgx.Tx, actor uuid.UUID, limit int32) (int, error) {
	if err := releaseSingleDelegations(ctx, tx); err != nil {
		return 0, err
	}
	if limit <= 0 {
		limit = defaultRuntimeDelegationRunning
	}
	var free int
	err := tx.QueryRow(ctx, `WITH active AS (
        SELECT c.actor_id,c.kind='slot' OR EXISTS(
            SELECT FROM runtime_delegation_authorizations a WHERE a.parent_run_id=c.parent_run_id OFFSET 0
        ) AS approved FROM runtime_delegation_capacity c
        WHERE c.active
    ), usage AS (
        SELECT count(*) AS used,count(*) FILTER(WHERE actor_id=$1) AS own,
            bool_or(approved) AS outstanding,bool_or(approved) FILTER(WHERE actor_id=$1) AS unsettled
        FROM active
    ), legacy AS (
        SELECT count(*) AS used,count(*) FILTER(WHERE user_id=$1) AS own FROM (
            SELECT r.user_id FROM runs r WHERE r.status='running'
            AND EXISTS(SELECT FROM run_delegations d WHERE d.child_run_id=r.id OFFSET 0)
            AND NOT EXISTS(SELECT FROM runtime_delegation_capacity c WHERE c.child_run_id=r.id OFFSET 0)
            LIMIT $2
        ) l
    ) SELECT least(
        CASE WHEN p.mode IN ('on','finishing') OR u.outstanding THEN least(p.global_slots,$2) ELSE $2 END - u.used - l.used,
        CASE WHEN p.mode IN ('on','finishing') AND m.enabled OR u.unsettled OR EXISTS(
            SELECT FROM runtime_delegation_authorizations a WHERE a.deployment_id=p.deployment_id
            AND a.actor_id=$1 AND a.state='consumed'
        ) THEN coalesce(p.user_slots,$2) ELSE $2 END - u.own - l.own)
    FROM work_mode w LEFT JOIN runtime_delegation_policy p ON p.deployment_id=w.deployment::text
    LEFT JOIN runtime_delegation_pilots m ON m.deployment_id=p.deployment_id AND m.user_id=$1
    CROSS JOIN usage u CROSS JOIN legacy l WHERE w.singleton`, actor, limit).Scan(&free)
	return free, err
}

func delegationBudget(ctx context.Context, tx pgx.Tx, actor, parent uuid.UUID, limit int32) (batchBudget, error) {
	free, err := delegationAvailability(ctx, tx, actor, limit)
	result := batchBudget{free: free}
	if err != nil {
		return result, err
	}
	var family []uuid.UUID
	err = tx.QueryRow(ctx, `WITH RECURSIVE ancestry(id,depth) AS (
        SELECT $1::uuid,0 UNION ALL SELECT d.parent_run_id,a.depth+1 FROM ancestry a
        JOIN run_delegations d ON d.child_run_id=a.id WHERE a.depth<8
    ), subtree(id,depth) AS (
        SELECT id,0 FROM ancestry ORDER BY depth DESC LIMIT 1
    ), descendants(id,depth) AS (
        SELECT id,depth FROM subtree UNION ALL SELECT d.child_run_id,t.depth+1 FROM descendants t
        CROSS JOIN LATERAL (SELECT child_run_id FROM run_delegations WHERE parent_run_id=t.id ORDER BY created_at OFFSET 0) d WHERE t.depth<8
    ) SELECT array_agg(id) FROM descendants`, parent).Scan(&family)
	if err != nil {
		return result, err
	}
	err = tx.QueryRow(ctx, `WITH costs AS (
        SELECT actor_id,kind,parent_run_id,parent_attempt_id,deployment_id,cost_units-returned_units AS units,true AS recent
        FROM runtime_delegation_capacity
        WHERE kind<>'group' AND (CASE WHEN released_at IS NULL THEN 'infinity'::timestamptz ELSE reserved_at END)
            > statement_timestamp()-interval '24 hours'
        UNION ALL
        SELECT actor_id,kind,parent_run_id,parent_attempt_id,deployment_id,cost_units-returned_units,false
        FROM runtime_delegation_capacity WHERE kind<>'group' AND parent_run_id=ANY($3::uuid[])
    ), usage AS (
        SELECT coalesce(sum(c.units) FILTER(WHERE c.recent),0) AS cost,
            coalesce(sum(c.units) FILTER(WHERE c.recent AND c.actor_id=$1),0) AS own_cost,
            coalesce(sum(c.units) FILTER(WHERE NOT c.recent),0) AS parent_cost
        FROM costs c WHERE c.kind='slot' OR EXISTS(
            SELECT FROM runtime_delegation_authorizations a WHERE a.parent_run_id=c.parent_run_id
            AND a.parent_attempt_id=c.parent_attempt_id AND a.actor_id=c.actor_id AND a.deployment_id=c.deployment_id OFFSET 0
        )
    ) SELECT (SELECT count(*) FROM runtime_delegation_capacity c WHERE c.parent_run_id=$2)
        +(SELECT count(*) FROM run_delegations d WHERE d.parent_run_id=$2
            AND NOT EXISTS(SELECT FROM runtime_delegation_capacity c WHERE c.child_run_id=d.child_run_id OFFSET 0)),
        least(coalesce(p.global_cost,9007199254740991)-u.cost,coalesce(p.user_cost,9007199254740991)-u.own_cost,
            coalesce(p.parent_cost,9007199254740991)-u.parent_cost)::bigint
    FROM work_mode w LEFT JOIN runtime_delegation_policy p ON p.deployment_id=w.deployment::text AND p.mode IN ('on','finishing')
    CROSS JOIN usage u WHERE w.singleton`, actor, parent, family).Scan(&result.keys, &result.remaining)
	return result, err
}

func (s *RuntimeDelegationService) guardDelegationCaller(ctx context.Context, tx pgx.Tx, cap RuntimeInvocationCapability, owner uuid.UUID) error {
	if err := rejectFreshSessionChild(ctx, tx, cap.RunID); err != nil {
		return err
	}
	role, err := batchRole(ctx, tx, cap.RunID)
	if err != nil {
		return err
	}
	if role == "" {
		return nil
	}
	if role != "parent" || s.runtime == nil || s.runtime.cfg == nil {
		return errBatchDenied
	}
	p, err := batchPolicyFor(ctx, tx, s.runtime.cfg.WorkDeploymentID, owner)
	if err != nil {
		return err
	}
	a, err := lockBatchAuthorization(ctx, tx, "a.parent_run_id=$1 AND a.parent_attempt_id=$2", cap.RunID, cap.AttemptID)
	if err != nil {
		return err
	}
	if err = a.check(ctx, tx, p, false, &cap.RuntimeSessionID); err != nil {
		return err
	}
	return batchParentLive(ctx, tx, a)
}

func (s *RuntimeDelegationService) singleBeforeCreate(ctx context.Context, tx pgx.Tx, owner uuid.UUID, auth RuntimeDelegationAuthorization,
	cap RuntimeInvocationCapability, request CallAgentRequest, bound bool) (uuid.UUID, error) {
	if err := s.guardDelegationCaller(ctx, tx, cap, owner); err != nil {
		return uuid.Nil, err
	}
	if !bound {
		var allowed bool
		err := tx.QueryRow(ctx, `SELECT t.lifecycle_status='active' AND (t.creator_id=$3 OR t.visibility IN ('public','unlisted')) AND
            NOT EXISTS(SELECT FROM agent_call_policies cp WHERE cp.agent_id=t.id AND
                (cp.callable_by='private' OR cp.callable_by='same_creator' AND t.creator_id<>a.creator_id))
            FROM agents a JOIN agents t ON t.id=$2 WHERE a.id=$1 FOR SHARE OF t,a`, cap.AgentID, request.TargetAgentID, owner).Scan(&allowed)
		if err != nil {
			return uuid.Nil, err
		}
		if !allowed {
			return uuid.Nil, errBatchDenied
		}
	}
	installed, err := batchInstalled(ctx, tx)
	if err != nil {
		return uuid.Nil, err
	}
	if !installed {
		count, e := db.New(tx).CountRunningDelegations(ctx)
		if e == nil && s.maxRunningChildren > 0 && count >= s.maxRunningChildren {
			e = errBatchLimit
		}
		return uuid.Nil, e
	}
	key, err := HashIdempotencyKey(auth.IdempotencyKey)
	if err != nil || strings.HasPrefix(auth.IdempotencyKey, "batch-slot-") {
		return uuid.Nil, errBatchDenied
	}
	var existing string
	err = tx.QueryRow(ctx, `SELECT kind FROM runtime_delegation_capacity WHERE parent_run_id=$1 AND key_hash=$2`, cap.RunID, key[:]).Scan(&existing)
	if err == nil {
		if existing != "single" {
			return uuid.Nil, errBatchDenied
		}
		return uuid.Nil, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, err
	}
	role, err := batchRole(ctx, tx, cap.RunID)
	if err != nil {
		return uuid.Nil, err
	}
	var b batchBudget
	if role == "parent" {
		b, err = delegationBudget(ctx, tx, owner, cap.RunID, s.maxRunningChildren)
	} else {
		b.free, err = delegationAvailability(ctx, tx, owner, s.maxRunningChildren)
	}
	if err != nil {
		return uuid.Nil, err
	}
	if b.free < 1 || role == "parent" && (b.remaining < 1 || b.keys >= 64) {
		return uuid.Nil, errBatchLimit
	}
	work := uuid.New()
	_, err = tx.Exec(ctx, `INSERT INTO runtime_delegation_capacity(work_ref,deployment_id,actor_id,parent_run_id,parent_attempt_id,kind,key_hash,cost_units,active)
        SELECT $1,deployment::text,$2,$3,$4,'single',$5,1,true FROM work_mode WHERE singleton`, work, owner, cap.RunID, cap.AttemptID, key[:])
	return work, err
}

func bindDelegatedChild(ctx context.Context, tx pgx.Tx, work, run uuid.UUID, permit *batchPermit) error {
	if work == uuid.Nil {
		return nil
	}
	tag, err := tx.Exec(ctx, `UPDATE runtime_delegation_capacity SET child_run_id=$2,consumed_units=cost_units
        WHERE work_ref=$1 AND active AND child_run_id IS NULL AND released_at IS NULL`, work, run)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return errBatchDenied
	}
	if permit == nil {
		return nil
	}
	tag, err = tx.Exec(ctx, `UPDATE runtime_delegation_slots SET child_run_id=$2,state='running',permit_until=NULL
        WHERE work_ref=$1 AND state='starting' AND child_run_id IS NULL AND fence=$3 AND permit_until>clock_timestamp()
        AND EXISTS(SELECT FROM runtime_delegation_batches b WHERE b.batch_ref=runtime_delegation_slots.batch_ref
            AND b.sealed_at IS NULL AND b.finish_by>clock_timestamp())`, work, run, permit.fence)
	if err == nil && tag.RowsAffected() != 1 {
		return errBatchDenied
	}
	return err
}

func delegationGuardError(err error) error {
	switch {
	case err == nil:
		return nil
	case batchDenied(err):
		return newRuntimeTransportError(RuntimeErrorConflict, "delegation unavailable", err)
	case errors.Is(err, errBatchLimit):
		return runtimeRateLimitedError()
	default:
		return err
	}
}
