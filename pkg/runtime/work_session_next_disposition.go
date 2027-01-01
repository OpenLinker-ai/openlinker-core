package runtime

import (
	"context"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type freshBlockedOffer struct {
	run uuid.UUID
}

func expiredFreshAttempt() *runtimeReconcileTerminal {
	return &runtimeReconcileTerminal{
		status: string(RuntimeRunTimeout), dispatchState: string(RuntimeDispatchTerminal),
		classification: RuntimeResultClassificationTimeout, errorCode: "SESSION_ATTEMPT_EXPIRED",
		errorMessage: "Session attempt expired before its outcome could be confirmed",
	}
}

func StopRevokedSessionTurns(ctx context.Context, tx pgx.Tx) error {
	var enabled bool
	if err := tx.QueryRow(ctx, `SELECT to_regclass('public.work_session_executions') IS NOT NULL`).Scan(&enabled); err != nil || !enabled {
		return err
	}
	if err := workauthority.CheckWrite(ctx, tx); err != nil {
		return err
	}
	rows, err := tx.Query(ctx, `SELECT r.id FROM work_session_executions e JOIN runs r ON r.id=e.run_id
		WHERE e.revoked_at IS NOT NULL AND r.status='running' AND r.cancel_request_id IS NULL
		ORDER BY e.revoked_at,r.id LIMIT 32 FOR UPDATE OF r SKIP LOCKED`)
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return err
	}
	for _, id := range ids {
		if err = cancelFreshRun(ctx, tx, id, "protected session access withdrawn"); err != nil {
			return err
		}
	}
	return nil
}

func (*freshBlockedOffer) Error() string {
	return "protected session cannot be offered to this worker"
}

func finishFreshOffer(ctx context.Context, tx pgx.Tx, evidence runtimeOfferEvidence, reason string) (bool, error) {
	protected, err := protectedSessionTurn(ctx, tx, evidence.RunID)
	if err != nil || !protected {
		return false, err
	}
	var retry bool
	err = tx.QueryRow(ctx, `SELECT e.kind<>'files' AND e.bound_at IS NULL AND e.revoked_at IS NULL AND e.started_at IS NULL
		AND t.accepted_at IS NULL AND t.outcome='offer_rejected' AND t.error_code=$3 AND t.finished_at IS NOT NULL
		AND r.offer_count<r.max_offer_count AND r.dispatch_deadline_at>clock_timestamp()
		FROM work_session_executions e JOIN run_attempts t ON t.run_id=e.run_id JOIN runs r ON r.id=e.run_id
		WHERE e.run_id=$1 AND t.id=$2 FOR UPDATE OF e`, evidence.RunID, evidence.AttemptID, reason).Scan(&retry)
	if err != nil {
		return false, err
	}
	if retry && (reason == string(RuntimeRejectNodeAtCapacity) || reason == string(RuntimeRejectNodeDraining)) {
		return false, nil
	}
	return true, cancelFreshRun(ctx, tx, evidence.RunID, "protected session offer not accepted")
}

func cancelFreshRun(ctx context.Context, tx pgx.Tx, run uuid.UUID, reason string) error {
	store := &postgresRuntimeCancellationTransaction{tx: tx, queries: db.New(tx)}
	locked, err := store.LockRunForResultFinalization(ctx, run)
	if err != nil || locked.Status != string(RuntimeRunRunning) {
		return err
	}
	var result RuntimeCancellationResult
	return cancelLockedRun(ctx, store, locked, locked.UserID, reason, &result)
}
