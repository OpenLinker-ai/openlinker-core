package runtime

import (
	"context"
	"crypto/hmac"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func (c batchCaller) reserveGroup(ctx context.Context, tx pgx.Tx, a batchAuthorization, p batchPolicy, body batchSubmission, cap RuntimeInvocationCapability) (uuid.UUID, error) {
	var ref uuid.UUID
	var storedKey, storedBody []byte
	key := batchGroupKey(cap.RunID, body.Key)
	digest := c.runtime.batchDigest("tool", body)
	err := tx.QueryRow(ctx, `SELECT batch_ref,request_key_hash,request_hash FROM runtime_delegation_batches
        WHERE parent_run_id=$1 AND parent_attempt_id=$2 FOR UPDATE`, cap.RunID, cap.AttemptID).Scan(&ref, &storedKey, &storedBody)
	if err == nil {
		if !hmac.Equal(storedKey, key) || !hmac.Equal(storedBody, digest) {
			return uuid.Nil, errBatchDenied
		}
		return ref, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, err
	}
	if a.ref == nil || len(body.Children) != a.count || !p.now.Before(a.start) {
		return uuid.Nil, errBatchDenied
	}
	if err = a.check(ctx, tx, p, true, &cap.RuntimeSessionID); err != nil {
		return uuid.Nil, err
	}
	var available bool
	err = tx.QueryRow(ctx, `SELECT NOT EXISTS(SELECT FROM run_delegations WHERE child_run_id=$1)
        AND NOT EXISTS(SELECT FROM runtime_delegation_capacity WHERE parent_run_id=$1 AND key_hash=$2)
        AND NOT EXISTS(SELECT FROM run_delegations d JOIN runs r ON r.id=d.child_run_id
            WHERE d.parent_run_id=$1 AND r.idempotency_key_hash=$2)`, cap.RunID, key).Scan(&available)
	if err != nil {
		return uuid.Nil, err
	}
	if !available {
		return uuid.Nil, errBatchDenied
	}
	for _, slot := range body.Children {
		if err = batchCheckInput(ctx, tx, slot.Target, slot.Input); err != nil {
			return uuid.Nil, err
		}
	}
	budget, err := delegationBudget(ctx, tx, c.owner, cap.RunID, c.maxRunningChildren)
	if err != nil {
		return uuid.Nil, err
	}
	if budget.keys+1+a.count > 64 || budget.remaining < a.cost {
		return uuid.Nil, errBatchLimit
	}
	ref = uuid.New()
	tag, err := tx.Exec(ctx, `WITH at_time AS MATERIALIZED (SELECT clock_timestamp() AS now)
        INSERT INTO runtime_delegation_batches(batch_ref,preview_ref,authorization_ref,parent_run_id,parent_attempt_id,
            request_key_hash,request_hash,reserved_at,admit_by,finish_by)
        SELECT $1,$2,$3,r.id,r.active_attempt_id,$4,$5,t.now,
            least(t.now+interval '60 seconds',$6::timestamptz,r.run_deadline_at,r.attempt_deadline_at),
            least($7::timestamptz,r.run_deadline_at,r.attempt_deadline_at)
        FROM runs r CROSS JOIN at_time t WHERE r.id=$8 AND r.active_attempt_id=$9 AND r.status='running'
        AND least($6::timestamptz,r.run_deadline_at,r.attempt_deadline_at,r.lease_expires_at)>t.now
        AND r.cancel_request_id IS NULL`, ref, a.preview, *a.ref, key, digest, a.start, a.finish, cap.RunID, cap.AttemptID)
	if err != nil {
		return uuid.Nil, err
	}
	if tag.RowsAffected() != 1 {
		return uuid.Nil, errBatchDenied
	}
	_, err = tx.Exec(ctx, `INSERT INTO runtime_delegation_capacity(work_ref,deployment_id,actor_id,parent_run_id,parent_attempt_id,kind,key_hash,batch_ref,cost_units)
        VALUES($1,$2,$3,$4,$5,'group',$6,$1,0)`, ref, a.deployment, c.owner, cap.RunID, cap.AttemptID, key)
	if err != nil {
		return uuid.Nil, err
	}
	for index, child := range body.Children {
		work := uuid.New()
		hash, e := HashIdempotencyKey(batchSlotKey(work))
		if e != nil {
			return uuid.Nil, e
		}
		tag, err = tx.Exec(ctx, `WITH reserved AS (
            INSERT INTO runtime_delegation_capacity(work_ref,deployment_id,actor_id,parent_run_id,parent_attempt_id,kind,key_hash,batch_ref,cost_units)
            SELECT $1,$2,$3,$4,$5,'slot',$6,$7,cost_units FROM runtime_delegation_approved_slots
            WHERE preview_ref=$8 AND ordinal=$9 AND slot=$10 AND target_agent_id=$11 AND input_hash=$12
            RETURNING work_ref,batch_ref
        ) INSERT INTO runtime_delegation_slots(work_ref,batch_ref,preview_ref,ordinal,slot,target_agent_id)
            SELECT work_ref,batch_ref,$8,$9,$10,$11 FROM reserved`,
			work, a.deployment, c.owner, cap.RunID, cap.AttemptID, hash[:], ref, a.preview, index+1, child.Slot, child.Target, c.runtime.batchDigest("slot", child))
		if err != nil {
			return uuid.Nil, err
		}
		if tag.RowsAffected() != 1 {
			return uuid.Nil, errBatchDenied
		}
	}
	_, err = tx.Exec(ctx, `INSERT INTO runtime_delegation_queue(deployment_id) VALUES($1) ON CONFLICT DO NOTHING`, a.deployment)
	return ref, err
}

func (c batchCaller) keepWait(ctx context.Context, tx pgx.Tx, id, ref uuid.UUID, remaining time.Duration) error {
	ttl := min(remaining, time.Second).Milliseconds()
	if ttl < 1 {
		return nil
	}
	_, err := tx.Exec(ctx, `WITH sampled AS MATERIALIZED (SELECT clock_timestamp() AS now)
        INSERT INTO runtime_delegation_waiters(wait_ref,batch_ref,attachment_id,checked_at,expires_at)
        SELECT $1,b.batch_ref,$3,t.now,t.now+$4::bigint*interval '1 millisecond'
        FROM runtime_delegation_batches b CROSS JOIN sampled t
        WHERE b.batch_ref=$2 AND b.finished_at IS NULL AND b.sealed_at IS NULL AND b.finish_by>t.now
        AND EXISTS(SELECT FROM runtime_delegation_slots s WHERE s.batch_ref=b.batch_ref AND s.state='reserved')
        AND NOT EXISTS(SELECT FROM runtime_delegation_slots s WHERE s.batch_ref=b.batch_ref AND s.needs_input)
        ON CONFLICT(wait_ref) DO UPDATE SET checked_at=excluded.checked_at,expires_at=excluded.expires_at
        WHERE runtime_delegation_waiters.batch_ref=excluded.batch_ref AND runtime_delegation_waiters.attachment_id=excluded.attachment_id`, id, ref, c.principal.AttachmentID, ttl)
	return err
}

func (c batchCaller) forgetWait(ctx context.Context, id uuid.UUID) {
	end, cancel := context.WithTimeout(context.WithoutCancel(ctx), 150*time.Millisecond)
	defer cancel()
	_ = pgx.BeginFunc(end, c.pool, func(tx pgx.Tx) error {
		if err := batchMode(end, tx, c.runtime.cfg.WorkDeploymentID); err != nil {
			return err
		}
		_, err := tx.Exec(end, `DELETE FROM runtime_delegation_waiters WHERE wait_ref=$1 AND attachment_id=$2`, id, c.principal.AttachmentID)
		return err
	})
}

func batchQueueTurn(ctx context.Context, tx pgx.Tx, p batchPolicy, ref uuid.UUID) (bool, error) {
	var front uuid.UUID
	err := tx.QueryRow(ctx, `WITH queue AS MATERIALIZED (
        SELECT last_actor_id FROM runtime_delegation_queue WHERE deployment_id=$1 FOR UPDATE
    ), contenders AS MATERIALIZED (
        SELECT (classid::bigint<<32) | objid::bigint AS request_ref FROM pg_catalog.pg_locks
        WHERE locktype='advisory' AND objsubid=1 AND granted AND mode='ShareLock'
        AND database=(SELECT oid FROM pg_catalog.pg_database WHERE datname=current_database())
    ), eligible AS (
        SELECT b.batch_ref,a.actor_id,a.authorized_at,q.last_actor_id,
            (SELECT count(*) FROM runtime_delegation_capacity c WHERE c.actor_id=a.actor_id AND c.active)
                +CASE WHEN b.first_admitted_at IS NULL THEN a.min_parallel ELSE 1 END <= $3 AS actor_capacity,
            row_number() OVER(PARTITION BY a.actor_id ORDER BY a.authorized_at,b.reserved_at,b.batch_ref) AS ordinal
        FROM runtime_delegation_batches b JOIN runtime_delegation_authorizations a USING(preview_ref)
        JOIN runtime_delegation_pilots m ON m.deployment_id=a.deployment_id AND m.user_id=a.actor_id
        JOIN users u ON u.id=a.actor_id AND u.deleted_at IS NULL AND u.disabled_at IS NULL AND u.token_version=a.token_version
        LEFT JOIN work_accounts wa ON wa.user_id=a.actor_id
        JOIN runs r ON r.id=b.parent_run_id AND r.active_attempt_id=b.parent_attempt_id
        JOIN runtime_sessions rs ON rs.runtime_session_id=r.runtime_session_id AND rs.disconnected_at IS NULL
        JOIN runtime_nodes n ON n.node_id=rs.node_id AND n.status IN ('active','draining') AND n.revoked_at IS NULL
        JOIN agent_tokens c ON c.id=rs.credential_id AND c.status='active_runtime' AND c.revoked_at IS NULL
            AND (c.expires_at IS NULL OR c.expires_at>clock_timestamp())
        CROSS JOIN queue q
        WHERE a.deployment_id=$1 AND a.state='consumed' AND m.enabled AND m.generation=a.pilot_generation
            AND a.policy_generation=$4 AND a.incarnation=$5 AND a.control_epoch=$6
            AND a.account_epoch=coalesce(wa.epoch,0) AND (wa.user_id IS NULL OR NOT wa.erased AND wa.invalidated_at IS NULL)
            AND (hashtextextended('delegation-request:'||b.parent_run_id::text,0) IN (SELECT request_ref FROM contenders)
                OR EXISTS(SELECT FROM runtime_delegation_waiters w JOIN runtime_session_attachments att
                    ON att.id=w.attachment_id AND att.runtime_session_id=r.runtime_session_id AND att.detached_at IS NULL
                    WHERE w.batch_ref=b.batch_ref AND w.expires_at>clock_timestamp()))
            AND r.cancel_request_id IS NULL AND r.status='running' AND r.lease_expires_at>clock_timestamp()
            AND b.finished_at IS NULL AND b.sealed_at IS NULL AND b.finish_by>clock_timestamp()
            AND (b.first_admitted_at IS NOT NULL OR b.admit_by>clock_timestamp())
            AND EXISTS(SELECT FROM runtime_delegation_slots s WHERE s.batch_ref=b.batch_ref AND s.state='reserved')
            AND NOT EXISTS(SELECT FROM runtime_delegation_slots s WHERE s.batch_ref=b.batch_ref AND s.needs_input)
            AND (SELECT count(*) FROM runtime_delegation_capacity c WHERE c.batch_ref=b.batch_ref AND c.active)<least(a.max_parallel,m.max_parallel,$2)
    ) SELECT batch_ref FROM eligible WHERE ordinal=1 AND actor_capacity
        ORDER BY CASE WHEN last_actor_id IS NULL OR actor_id>last_actor_id THEN 0 ELSE 1 END,actor_id,authorized_at,batch_ref LIMIT 1`,
		p.deployment, min(p.globalSlots, p.userSlots), p.userSlots, p.policy, p.incarnation, p.control).Scan(&front)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return front == ref, err
}

func (c batchCaller) admit(ctx context.Context, tx pgx.Tx, a batchAuthorization, p batchPolicy, ref uuid.UUID,
	cap RuntimeInvocationCapability, waiting bool) (bool, error) {
	var first, open bool
	var active int
	var finish time.Time
	err := tx.QueryRow(ctx, `SELECT b.first_admitted_at IS NULL,b.sealed_at IS NULL AND b.finished_at IS NULL
        AND (b.first_admitted_at IS NOT NULL OR b.admit_by>clock_timestamp()) AND b.finish_by>clock_timestamp(),
        (SELECT count(*) FROM runtime_delegation_capacity c WHERE c.batch_ref=b.batch_ref AND c.active),
        b.finish_by FROM runtime_delegation_batches b WHERE batch_ref=$1 FOR UPDATE`, ref).Scan(&first, &open, &active, &finish)
	if err != nil || !open {
		return false, err
	}
	maxActive := min(p.max, a.max)
	if active >= maxActive {
		return false, nil
	}
	free, err := delegationAvailability(ctx, tx, c.owner, c.maxRunningChildren)
	if err != nil {
		return false, err
	}
	count := min(free, maxActive-active)
	if count < 1 || first && count < a.min {
		return false, nil
	}
	turn, err := batchQueueTurn(ctx, tx, p, ref)
	if err != nil || !turn {
		return false, err
	}
	type queued struct {
		Work   uuid.UUID
		Target uuid.UUID
	}
	rows, err := tx.Query(ctx, `SELECT work_ref,target_agent_id FROM runtime_delegation_slots WHERE batch_ref=$1 AND state='reserved' AND NOT needs_input
        ORDER BY ordinal LIMIT $2 FOR UPDATE`, ref, count)
	if err != nil {
		return false, err
	}
	candidates, err := pgx.CollectRows(rows, pgx.RowToStructByPos[queued])
	if err != nil {
		return false, err
	}
	if len(candidates) == 0 || first && len(candidates) < a.min {
		return false, nil
	}
	for _, candidate := range candidates {
		if err = a.target(ctx, tx, p, candidate.Target, true, nil, agentWorking); err != nil {
			return false, err
		}
	}
	if err = batchParentLive(ctx, tx, a); err != nil {
		return false, err
	}
	tag, err := tx.Exec(ctx, `UPDATE runtime_delegation_batches SET state='running',first_admitted_at=coalesce(first_admitted_at,clock_timestamp())
        WHERE batch_ref=$1 AND (first_admitted_at IS NOT NULL OR admit_by>clock_timestamp()) AND sealed_at IS NULL
        AND finish_by>clock_timestamp() AND finished_at IS NULL`, ref)
	if err != nil || tag.RowsAffected() != 1 {
		return false, err
	}
	lifetime := 10
	if waiting {
		lifetime = 2
	}
	for _, candidate := range candidates {
		tag, err = tx.Exec(ctx, `UPDATE runtime_delegation_slots SET state='admitted',fence=fence+1,
            permit_until=least(clock_timestamp()+$3::integer*interval '1 second',$2::timestamptz)
            WHERE work_ref=$1 AND state='reserved' AND child_run_id IS NULL AND NOT needs_input`, candidate.Work, finish, lifetime)
		if err != nil {
			return false, err
		}
		if tag.RowsAffected() != 1 {
			return false, errBatchDenied
		}
		tag, err = tx.Exec(ctx, `UPDATE runtime_delegation_capacity SET active=true WHERE work_ref=$1 AND NOT active
            AND child_run_id IS NULL AND released_at IS NULL AND consumed_units=0 AND returned_units=0`, candidate.Work)
		if err != nil {
			return false, err
		}
		if tag.RowsAffected() != 1 {
			return false, errBatchDenied
		}
	}
	_, err = tx.Exec(ctx, `UPDATE runtime_delegation_queue SET last_actor_id=$2,granted_at=clock_timestamp() WHERE deployment_id=$1`, p.deployment, c.owner)
	return true, err
}

func (c batchCaller) permits(ctx context.Context, tx pgx.Tx, ref uuid.UUID, cap RuntimeInvocationCapability, body batchSubmission) ([]batchPermit, error) {
	rows, err := tx.Query(ctx, `SELECT s.work_ref,s.ordinal,s.target_agent_id,s.fence
 FROM runtime_delegation_slots s JOIN runtime_delegation_capacity a USING(work_ref,batch_ref)
 WHERE s.batch_ref=$1 AND s.state='admitted' AND s.child_run_id IS NULL AND s.permit_until>clock_timestamp()
 AND a.active AND a.parent_run_id=$2 AND a.parent_attempt_id=$3 AND a.actor_id=$4
 ORDER BY s.ordinal FOR UPDATE OF s`, ref, cap.RunID, cap.AttemptID, c.owner)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (batchPermit, error) {
		p := batchPermit{ref: ref, principal: c.principal, attachment: c.principal.AttachmentID, capability: cap}
		var i int
		var target uuid.UUID
		if err := row.Scan(&p.work, &i, &target, &p.fence); err != nil {
			return p, err
		}
		if i < 1 || i > len(body.Children) || target != body.Children[i-1].Target {
			return p, errBatchDenied
		}
		p.child = body.Children[i-1]
		return p, nil
	})
}
