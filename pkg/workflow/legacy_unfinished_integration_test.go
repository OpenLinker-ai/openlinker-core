package workflow_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/workflow"
)

func legacyRunFingerprint(t *testing.T, pool *pgxpool.Pool, runID uuid.UUID) string {
	t.Helper()
	var snapshot string
	require.NoError(t, pool.QueryRow(context.Background(), `
		SELECT jsonb_build_object(
			'run', (SELECT to_jsonb(r) FROM workflow_runs r WHERE r.id = $1),
			'steps', (SELECT jsonb_agg(to_jsonb(s) ORDER BY s.id) FROM workflow_run_steps s WHERE s.workflow_run_id = $1),
			'nodes', (SELECT jsonb_agg(to_jsonb(n) ORDER BY n.workflow_node_id) FROM workflow_run_nodes n WHERE n.workflow_run_id = $1),
			'children', (SELECT jsonb_agg(jsonb_build_object('id', c.id, 'status', c.status, 'dispatch_state', c.dispatch_state, 'finished_at', c.finished_at, 'cancel_requested_at', c.cancel_requested_at) ORDER BY c.id)
			             FROM runs c JOIN workflow_run_steps s ON s.run_id = c.id WHERE s.workflow_run_id = $1),
			'stops', (SELECT COUNT(*) FROM workflow_step_stops WHERE workflow_run_id = $1),
			'cancellations', (SELECT COUNT(*) FROM workflow_run_cancellations WHERE workflow_run_id = $1)
		)::text`, runID).Scan(&snapshot))
	return snapshot
}

func TestWorkflowLegacyUnfinishedStepsAreIgnoredByEveryScan(t *testing.T) {
	f := okAgentFixture(t)
	ctx := context.Background()
	done, err := f.svc.RunWorkflow(ctx, f.ownerID, f.workflowID, &workflow.RunWorkflowRequest{})
	require.NoError(t, err)
	runID := uuid.MustParse(done.ID)
	_, err = f.pool.Exec(ctx, `UPDATE workflow_runs SET status = 'failed', error_message = 'legacy' WHERE id = $1`, runID)
	require.NoError(t, err)
	_, err = f.pool.Exec(ctx, `
		UPDATE workflow_run_steps
		SET status = 'running', finished_at = NULL, output = NULL, legacy_unfinished = TRUE,
		    deadline_at = clock_timestamp() - INTERVAL '1 hour'
		WHERE workflow_run_id = $1`, runID)
	require.NoError(t, err)
	before := legacyRunFingerprint(t, f.pool, runID)

	for range 3 {
		_, err = f.svc.SettleExpiredWorkflowAttempts(ctx, 100)
		require.NoError(t, err)
		_, err = f.svc.ReconcileWorkflowStepStops(ctx, 100)
		require.NoError(t, err)
		_, err = f.svc.ReconcileWorkflowCancellations(ctx, 100)
		require.NoError(t, err)
		_, err = f.svc.RecoverExpiredWorkflowRunLeases(ctx)
		require.NoError(t, err)
		_, err = f.svc.RequeueStaleWorkflowRuns(ctx, 0)
		require.NoError(t, err)
		claimed, err := f.svc.ClaimAndRunPendingWorkflow(ctx)
		require.NoError(t, err)
		require.False(t, claimed)
	}
	require.JSONEq(t, before, legacyRunFingerprint(t, f.pool, runID))

}
