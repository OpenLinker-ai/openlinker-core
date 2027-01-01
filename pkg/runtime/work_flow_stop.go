package runtime

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
)

func StopWorkFlowChild(ctx context.Context, tx pgx.Tx, workflowRunID, runID uuid.UUID) error {
	if tx == nil || workflowRunID == uuid.Nil || runID == uuid.Nil {
		return ErrWorkflowChildStopFenceRejected
	}
	var owner uuid.UUID
	var direct bool
	err := tx.QueryRow(ctx, `WITH RECURSIVE lineage(id,user_id) AS (
			SELECT id,user_id FROM runs WHERE id=$2
			UNION
			SELECT parent.id,parent.user_id FROM lineage child
			JOIN run_delegations d ON d.child_run_id=child.id
			JOIN runs parent ON parent.id=d.parent_run_id AND parent.user_id=child.user_id AND parent.agent_id=d.caller_agent_id
			WHERE NOT EXISTS(SELECT FROM workflow_private_children m WHERE m.run_id=child.id)
		)
		SELECT w.user_id,c.run_id=$2
		FROM workflow_runs w JOIN workflow_private_runs p ON p.run_id=w.id
		JOIN workflow_private_children c ON c.workflow_run_id=w.id
		JOIN lineage a ON a.id=c.run_id AND a.user_id=w.user_id
		WHERE w.id=$1 AND (NOT p.allowed OR w.status IN ('success','failed','canceled'))
		FOR UPDATE OF w`, workflowRunID, runID).Scan(&owner, &direct)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrWorkflowChildStopFenceRejected
	}
	if err != nil {
		return err
	}
	store := &postgresRuntimeCancellationTransaction{queries: db.New(tx), tx: tx}
	locked, err := store.LockRunForResultFinalization(ctx, runID)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && locked.UserID != owner) {
		return ErrWorkflowChildStopFenceRejected
	}
	if err != nil {
		return err
	}
	if !direct {
		tag, err := tx.Exec(ctx, `INSERT INTO workflow_private_children(run_id,workflow_run_id)
			VALUES($1,$2) ON CONFLICT(run_id) DO NOTHING`, runID, workflowRunID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return ErrWorkflowChildStopFenceRejected
		}
	}
	var result RuntimeCancellationResult
	err = cancelLockedRun(ctx, store, locked, owner, "workflow execution closed", &result)
	if errors.Is(err, ErrRuntimeCancellationRunEnded) {
		return nil
	}
	return err
}

func WorkFlowChildStops(ctx context.Context, tx pgx.Tx, ids []uuid.UUID) (map[uuid.UUID]string, error) {
	out := make(map[uuid.UUID]string, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	proofs, err := ClassifyWorkflowChildStops(ctx, tx, ids)
	if err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, `SELECT c.run_id,c.state,
		c.state='stopped' AND c.stopped_at IS NOT NULL AND c.target_attempt_id IS NOT NULL
		AND c.target_attempt_id=r.latest_attempt_id AND r.status='canceled'
		AND EXISTS(SELECT FROM run_attempts a WHERE a.run_id=r.id AND a.id=c.target_attempt_id AND a.finished_at IS NOT NULL)
		AND NOT EXISTS(SELECT FROM run_attempts a WHERE a.run_id=r.id AND a.id<>c.target_attempt_id AND (a.accepted_at IS NOT NULL OR a.result_id IS NOT NULL))
		FROM run_cancellations c JOIN runs r ON r.id=c.run_id WHERE c.run_id=ANY($1::uuid[])`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	type ack struct {
		state    string
		verified bool
	}
	cancel := map[uuid.UUID]ack{}
	for rows.Next() {
		var id uuid.UUID
		var a ack
		if err := rows.Scan(&id, &a.state, &a.verified); err != nil {
			return nil, err
		}
		cancel[id] = a
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	for _, id := range ids {
		p, a := proofs[id], cancel[id]
		switch {
		case p.CancellationUnconfirmed:
			out[id] = "unknown"
		case p.RunTerminal && a.state == "stopped" && (p.State == WorkflowChildStopConfirmed || a.verified && p.Reason == "accepted_attempt_canceled"):
			out[id] = "stopped"
		case p.State == WorkflowChildStopConfirmed:
			out[id] = "natural"
		case p.State == WorkflowChildStopInProgress:
			switch a.state {
			case "delivered":
				out[id] = "sent"
			case "stopping":
				out[id] = "stopping"
			default:
				out[id] = "requested"
			}
		default:
			out[id] = "unknown"
		}
	}
	return out, nil
}
