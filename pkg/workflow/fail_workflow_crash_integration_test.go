package workflow_test

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/workflow"
)

func installStopFault(t *testing.T, pool *pgxpool.Pool, event string) {
	t.Helper()
	ctx := context.Background()
	_, err := pool.Exec(ctx, `CREATE SEQUENCE IF NOT EXISTS wf_stop_fault_hits`)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `
		CREATE OR REPLACE FUNCTION wf_stop_fault() RETURNS trigger AS $f$
		BEGIN
			PERFORM nextval('wf_stop_fault_hits');
			RAISE EXCEPTION 'injected stop fault';
		END
		$f$ LANGUAGE plpgsql`)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `DROP TRIGGER IF EXISTS wf_stop_fault ON workflow_step_stops`)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `CREATE TRIGGER wf_stop_fault BEFORE `+event+` ON workflow_step_stops FOR EACH ROW EXECUTE FUNCTION wf_stop_fault()`)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `ALTER SEQUENCE wf_stop_fault_hits RESTART`)
	require.NoError(t, err)
	t.Cleanup(func() { removeStopFault(t, pool) })
}

func removeStopFault(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	_, err := pool.Exec(context.Background(), `DROP TRIGGER IF EXISTS wf_stop_fault ON workflow_step_stops`)
	require.NoError(t, err)
}

func waitStopFaultHit(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	require.Eventually(t, func() bool {
		var called bool
		err := pool.QueryRow(context.Background(), `SELECT is_called FROM wf_stop_fault_hits`).Scan(&called)
		return err == nil && called
	}, 10*time.Second, 20*time.Millisecond)
}

func runWorkerUntil(ctx context.Context, svc *workflow.Service) (context.CancelFunc, chan error) {
	workerCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		_, err := svc.ClaimAndRunPendingWorkflow(workerCtx)
		done <- err
	}()
	return cancel, done
}

func stopWorker(t *testing.T, cancel context.CancelFunc, done chan error) {
	t.Helper()
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("workflow worker did not stop")
	}
}

func TestWorkflowFailWorkflowSurvivesCrashBeforeAndAfterCommit(t *testing.T) {
	gate := make(chan struct{})
	f := newEngineFixture(t, func(_ int64, w http.ResponseWriter, _ *http.Request) {
		<-gate
		http.Error(w, "node failed", http.StatusInternalServerError)
	})
	ctx := context.Background()
	creatorID := insertWorkflowUser(t, f.pool, "wf-crash-queued-creator")
	queuedAgentID := insertWorkflowAgent(t, f.pool, creatorID, "openlinker-runtime://workflow-crash-queued")
	_, err := f.pool.Exec(ctx, `UPDATE agents SET connection_mode = 'runtime' WHERE id = $1`, queuedAgentID)
	require.NoError(t, err)
	insertQueuedRuntimeSession(t, f.pool, uuid.New(), creatorID, queuedAgentID)
	created, err := f.svc.CreateWorkflow(ctx, f.ownerID, &workflow.CreateWorkflowRequest{
		Name: "fail_workflow crash", Semantics: "v2",
		Nodes: []workflow.WorkflowNodeRequest{{Key: "a", AgentID: f.agentID}, {Key: "b", AgentID: queuedAgentID}},
		Edges: []map[string]interface{}{},
	})
	require.NoError(t, err)
	queued, err := f.svc.StartWorkflowRun(ctx, f.ownerID, uuid.MustParse(created.ID), &workflow.RunWorkflowRequest{})
	require.NoError(t, err)
	runID := uuid.MustParse(queued.ID)

	installStopFault(t, f.pool, "INSERT")
	cancel, done := runWorkerUntil(ctx, f.svc)
	var childB uuid.UUID
	require.Eventually(t, func() bool {
		return f.pool.QueryRow(ctx, `
			SELECT run_id FROM workflow_run_steps
			WHERE workflow_run_id = $1 AND node_key = 'b' AND run_id IS NOT NULL`, runID).Scan(&childB) == nil
	}, 10*time.Second, 20*time.Millisecond)
	close(gate)
	waitStopFaultHit(t, f.pool)
	stopWorker(t, cancel, done)

	var runStatus, stepB string
	var stops int
	require.NoError(t, f.pool.QueryRow(ctx, `
		SELECT r.status,
		       (SELECT status FROM workflow_run_steps WHERE workflow_run_id = r.id AND node_key = 'b'),
		       (SELECT COUNT(*) FROM workflow_step_stops WHERE workflow_run_id = r.id)
		FROM workflow_runs r WHERE r.id = $1`, runID).Scan(&runStatus, &stepB, &stops))
	require.Equal(t, "running", runStatus)
	require.Equal(t, "running", stepB)
	require.Zero(t, stops)

	removeStopFault(t, f.pool)
	_, err = f.pool.Exec(ctx, `
		UPDATE workflow_runs SET lease_owner = COALESCE(lease_owner, gen_random_uuid()),
		       lease_expires_at = clock_timestamp() - INTERVAL '1 second'
		WHERE id = $1`, runID)
	require.NoError(t, err)
	_, err = f.svc.RecoverExpiredWorkflowRunLeases(ctx)
	require.NoError(t, err)
	require.NoError(t, f.pool.QueryRow(ctx, `SELECT status FROM workflow_runs WHERE id = $1`, runID).Scan(&runStatus))
	require.Equal(t, "pending", runStatus)

	installStopFault(t, f.pool, "UPDATE")
	claimCtx, claimCancel := context.WithTimeout(ctx, 20*time.Second)
	defer claimCancel()
	claimed, err := f.svc.ClaimAndRunPendingWorkflow(claimCtx)
	require.NoError(t, err)
	require.True(t, claimed)

	run, err := f.svc.GetWorkflowRun(ctx, f.ownerID, runID)
	require.NoError(t, err)
	require.Equal(t, "failed", run.Status)
	stepStatus := map[string]string{}
	for _, step := range run.Steps {
		stepStatus[step.NodeKey] = step.Status
	}
	require.Equal(t, map[string]string{"a": "failed", "b": "canceled"}, stepStatus)
	var reason, state string
	var stopChild uuid.UUID
	require.NoError(t, f.pool.QueryRow(ctx, `
		SELECT reason, state, child_run_id FROM workflow_step_stops WHERE workflow_run_id = $1`, runID,
	).Scan(&reason, &state, &stopChild))
	require.Equal(t, "workflow_failure", reason)
	require.Equal(t, "requested", state)
	require.Equal(t, childB, stopChild)

	removeStopFault(t, f.pool)
	_, err = f.pool.Exec(ctx, `
		UPDATE workflow_runs SET lease_owner = gen_random_uuid(), lease_mode = 'execute',
		       lease_expires_at = clock_timestamp() - INTERVAL '1 second'
		WHERE id = $1`, runID)
	require.NoError(t, err)
	_, err = f.svc.RecoverExpiredWorkflowRunLeases(ctx)
	require.NoError(t, err)
	claimed, err = f.svc.ClaimAndRunPendingWorkflow(ctx)
	require.NoError(t, err)
	require.False(t, claimed)

	require.Eventually(t, func() bool {
		_, _ = f.svc.ReconcileWorkflowStepStops(ctx, 10)
		_ = f.pool.QueryRow(ctx, `SELECT state FROM workflow_step_stops WHERE workflow_run_id = $1`, runID).Scan(&state)
		return state == "stopped"
	}, 10*time.Second, 100*time.Millisecond)

	var childStatus string
	var attempts int
	require.NoError(t, f.pool.QueryRow(ctx, `
		SELECT r.status, (SELECT COUNT(*) FROM workflow_run_steps WHERE workflow_run_id = $2)
		FROM runs r WHERE r.id = $1`, childB, runID).Scan(&childStatus, &attempts))
	require.Equal(t, "canceled", childStatus)
	require.Equal(t, 2, attempts)
	run, err = f.svc.GetWorkflowRun(ctx, f.ownerID, runID)
	require.NoError(t, err)
	require.Equal(t, "failed", run.Status)
	require.False(t, run.HasUnconfirmedChildren)
}
