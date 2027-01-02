package runtime

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func protectedSessionTurn(ctx context.Context, tx pgx.Tx, run uuid.UUID) (bool, error) {
	var enabled, protected bool
	if err := tx.QueryRow(ctx, `SELECT to_regclass('public.work_session_scopes') IS NOT NULL`).Scan(&enabled); err != nil || !enabled {
		return false, err
	}
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM work_session_turns t JOIN work_session_scopes s ON s.session_id=t.session_id WHERE t.run_id=$1)`, run).Scan(&protected)
	return protected, err
}

func rejectFreshSessionChild(ctx context.Context, tx pgx.Tx, parentID uuid.UUID) error {
	protected, err := protectedSessionTurn(ctx, tx, parentID)
	if err != nil {
		return err
	}
	if protected {
		return &RuntimeLeaseError{Code: RuntimeLeaseErrorStaleLease}
	}
	return nil
}
