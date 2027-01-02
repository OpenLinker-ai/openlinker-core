package runtime

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type batchSlotRecord struct {
	Work              uuid.UUID
	State             string
	Child             *uuid.UUID
	Target            uuid.UUID
	Permit            *time.Time
	Status, ErrorCode string
	Related           bool
}

func batchSettled(state string) bool {
	return state == "succeeded" || state == "failed" || state == "canceled"
}

func sealBatch(ctx context.Context, tx pgx.Tx, ref uuid.UUID, reason string) error {
	tag, err := tx.Exec(ctx, `UPDATE runtime_delegation_batches SET state='stopping',sealed_at=clock_timestamp(),
        seal_reason=$2,revision=revision+1 WHERE batch_ref=$1 AND sealed_at IS NULL AND finished_at IS NULL`, ref, reason)
	if err != nil || tag.RowsAffected() == 0 {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE runtime_delegation_slots SET state='stop_requested',fence=fence+1,permit_until=NULL,needs_input=false
        WHERE batch_ref=$1 AND finished_at IS NULL AND state<>'stop_requested'`, ref)
	return err
}

func batchMarkPending(ctx context.Context, tx pgx.Tx, id uuid.UUID, state string) error {
	_, err := tx.Exec(ctx, `UPDATE runtime_delegation_slots SET state=$2,fence=fence+1,permit_until=NULL,needs_input=false
        WHERE work_ref=$1 AND state<>$2 AND finished_at IS NULL`, id, state)
	return err
}

func batchCloseSlot(ctx context.Context, tx pgx.Tx, s batchSlotRecord, state string) error {
	tag, err := tx.Exec(ctx, `UPDATE runtime_delegation_slots SET state=$2,finished_at=clock_timestamp(),
        fence=fence+1,permit_until=NULL,needs_input=false WHERE work_ref=$1 AND finished_at IS NULL`, s.Work, state)
	if err != nil || tag.RowsAffected() == 0 {
		return err
	}
	tag, err = tx.Exec(ctx, `UPDATE runtime_delegation_capacity SET active=false,released_at=clock_timestamp(),
        returned_units=cost_units-consumed_units WHERE work_ref=$1 AND released_at IS NULL
        AND child_run_id IS NOT DISTINCT FROM $2::uuid`, s.Work, s.Child)
	if err == nil && tag.RowsAffected() != 1 {
		return errBatchDenied
	}
	return err
}

func reconcileUnstarted(ctx context.Context, tx pgx.Tx, a batchAuthorization, s batchSlotRecord, now time.Time, reason string, denied bool) error {
	expired := s.Permit != nil && !now.Before(*s.Permit)
	if !expired && reason == "" && !denied && s.State != "stop_requested" {
		return nil
	}
	key, err := HashIdempotencyKey(batchSlotKey(s.Work))
	if err != nil {
		return err
	}
	var found bool
	err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM runs WHERE user_id=$1 AND idempotency_key_hash=$2)
        OR EXISTS(SELECT FROM runtime_delegation_capacity WHERE work_ref=$3 AND child_run_id IS NOT NULL)`, a.actor, key[:], s.Work).Scan(&found)
	if err != nil {
		return err
	}
	if found {
		return batchMarkPending(ctx, tx, s.Work, "unknown")
	}
	if denied || reason == "admission_timeout" || reason == "denied" {
		return batchCloseSlot(ctx, tx, s, "denied")
	}
	if reason != "" || s.State == "stop_requested" {
		return batchCloseSlot(ctx, tx, s, "canceled")
	}
	tag, err := tx.Exec(ctx, `UPDATE runtime_delegation_slots SET state='reserved',permit_until=NULL,fence=fence+1,needs_input=true
        WHERE work_ref=$1 AND child_run_id IS NULL AND permit_until<=clock_timestamp()
        AND state IN ('admitted','starting','unknown')`, s.Work)
	if err != nil || tag.RowsAffected() == 0 {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE runtime_delegation_capacity SET active=false WHERE work_ref=$1 AND child_run_id IS NULL
        AND released_at IS NULL AND consumed_units=0`, s.Work)
	return err
}

func reconcileBatch(ctx context.Context, tx pgx.Tx, a batchAuthorization, p *batchPolicy) error {
	var ref uuid.UUID
	var state, reason string
	var admitted *time.Time
	var admitBy, finish, now time.Time
	err := tx.QueryRow(ctx, `SELECT batch_ref,state,coalesce(seal_reason,''),first_admitted_at,admit_by,finish_by,clock_timestamp()
        FROM runtime_delegation_batches WHERE preview_ref=$1 FOR UPDATE`, a.preview).Scan(&ref, &state, &reason, &admitted, &admitBy, &finish, &now)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil || batchSettled(state) {
		return err
	}
	if reason == "" {
		switch {
		case a.state != "consumed" || p == nil:
			reason = "revoked"
		case admitted == nil && !now.Before(admitBy):
			reason = "admission_timeout"
		case !now.Before(finish):
			reason = "finish_timeout"
		}
		if reason != "" {
			if err = sealBatch(ctx, tx, ref, reason); err != nil {
				return err
			}
		}
	}
	rows, err := tx.Query(ctx, `SELECT s.work_ref,s.state,s.child_run_id,s.target_agent_id,s.permit_until,
        coalesce(r.status,''),coalesce(r.error_code,''),
        s.child_run_id IS NULL OR coalesce(d.parent_run_id=$2 AND d.caller_agent_id=$3 AND r.user_id=$4
            AND r.agent_id=s.target_agent_id AND c.child_run_id=s.child_run_id AND c.active,false)
        FROM runtime_delegation_slots s JOIN runtime_delegation_capacity c ON c.work_ref=s.work_ref
        LEFT JOIN runs r ON r.id=s.child_run_id LEFT JOIN run_delegations d ON d.child_run_id=s.child_run_id
        WHERE s.batch_ref=$1 AND s.finished_at IS NULL ORDER BY s.ordinal FOR UPDATE OF s,c`, ref, a.run, a.parent, a.actor)
	if err != nil {
		return err
	}
	slots, err := pgx.CollectRows(rows, pgx.RowToStructByPos[batchSlotRecord])
	if err != nil {
		return err
	}
	ids := make([]uuid.UUID, 0, len(slots))
	for _, s := range slots {
		if s.Child != nil && s.Related && s.Status != "running" {
			ids = append(ids, *s.Child)
		}
	}
	proof, err := WorkFlowChildStops(ctx, tx, ids)
	if err != nil {
		return err
	}
	for _, s := range slots {
		if !s.Related {
			if err = batchMarkPending(ctx, tx, s.Work, "unknown"); err != nil {
				return err
			}
			continue
		}
		denied := false
		if p != nil && reason == "" {
			e := a.target(ctx, tx, *p, s.Target, false, nil, agentWorking)
			if e != nil && !batchDenied(e) {
				return e
			}
			denied = e != nil
		}
		if s.Child == nil {
			if err = reconcileUnstarted(ctx, tx, a, s, now, reason, denied); err != nil {
				return err
			}
			continue
		}
		if s.Status == "running" {
			if denied || reason != "" {
				if err = batchMarkPending(ctx, tx, s.Work, "stop_requested"); err != nil {
					return err
				}
			}
			continue
		}
		stop := proof[*s.Child]
		if s.ErrorCode == "STOP_UNCONFIRMED" || stop != "natural" && stop != "stopped" {
			next := "stop_requested"
			if stop == "unknown" || s.ErrorCode == "STOP_UNCONFIRMED" {
				next = "unknown"
			}
			if err = batchMarkPending(ctx, tx, s.Work, next); err != nil {
				return err
			}
			continue
		}
		end := "failed"
		switch {
		case denied:
			end = "denied"
		case s.Status == "success":
			end = "succeeded"
		case s.Status == "canceled":
			end = "canceled"
		}
		if err = batchCloseSlot(ctx, tx, s, end); err != nil {
			return err
		}
	}
	var total, done, success, stopping, started int
	err = tx.QueryRow(ctx, `SELECT count(*),count(finished_at),count(*) FILTER(WHERE state='succeeded'),
        count(*) FILTER(WHERE state='stop_requested'),count(*) FILTER(WHERE state<>'reserved')
        FROM runtime_delegation_slots WHERE batch_ref=$1`, ref).Scan(&total, &done, &success, &stopping, &started)
	if err != nil {
		return err
	}
	if total != a.count {
		return errBatchDenied
	}
	next := "reserved"
	switch {
	case total == done:
		next = "failed"
		if success == total && reason == "" {
			next = "succeeded"
		} else if reason == "revoked" || reason == "parent_lost" || reason == "parent_failed" {
			next = "canceled"
		}
	case reason != "" || stopping > 0:
		next = "stopping"
	case admitted != nil || started > 0:
		next = "running"
	}
	_, err = tx.Exec(ctx, `UPDATE runtime_delegation_batches SET state=$2,
        finished_at=CASE WHEN $3 THEN clock_timestamp() ELSE NULL END,checked_at=clock_timestamp(),
        revision=revision+CASE WHEN state<>$2 THEN 1 ELSE 0 END WHERE batch_ref=$1 AND finished_at IS NULL`, ref, next, done == total)
	if err != nil || done != total {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE runtime_delegation_capacity SET released_at=clock_timestamp()
        WHERE batch_ref=$1 AND kind='group' AND released_at IS NULL`, ref)
	return err
}
