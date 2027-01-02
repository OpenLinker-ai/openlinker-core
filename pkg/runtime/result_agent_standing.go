package runtime

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func verifyResultAgentStanding(ctx context.Context, tx pgx.Tx, run uuid.UUID) error {
	role, err := batchRole(ctx, tx, run)
	if err != nil {
		return err
	}
	if role == "" {
		protected, err := protectedSessionTurn(ctx, tx, run)
		if err != nil || !protected {
			return err
		}
	}
	var standing bool
	err = tx.QueryRow(ctx, `SELECT a.lifecycle_status='active' AND a.connection_mode='runtime' AND NOT a.browser_execution_profile
		AND CASE WHEN $2<>'' THEN a.visibility IN ('public','unlisted') OR a.creator_id=r.user_id
			ELSE EXISTS(SELECT FROM run_authorization_basis b WHERE b.run_id=r.id
				AND (b.basis='owner' AND a.creator_id=r.user_id OR b.basis IN ('public','unlisted') AND a.visibility=b.basis OR b.basis='grant')) END
		AND NOT EXISTS(SELECT FROM runtime_delegation_authorizations d WHERE d.parent_run_id=r.id AND d.parent_operator_id<>a.creator_id)
		AND NOT EXISTS(SELECT FROM runtime_delegation_slots s
			JOIN runtime_delegation_approved_slots x ON x.preview_ref=s.preview_ref AND x.ordinal=s.ordinal
			WHERE s.child_run_id=r.id AND x.operator_id<>a.creator_id)
		FROM runs r JOIN agents a ON a.id=r.agent_id WHERE r.id=$1`, run, role).Scan(&standing)
	if err != nil {
		return err
	}
	if !standing {
		return newRuntimeResultError(RuntimeResultErrorStaleLease, errBatchDenied)
	}
	return nil
}
