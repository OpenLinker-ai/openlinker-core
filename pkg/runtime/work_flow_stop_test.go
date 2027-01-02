package runtime_test

import (
	"context"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workflow"
)

func TestWorkFlowStopNeedsDurablePrivateBindingAndClosedAdmission(t *testing.T) {
	if os.Getenv("WORK_FLOW_TEST_DATABASE_URL") == "" {
		t.Skip("requires an isolated PostgreSQL database with work flows")
	}
	t.Setenv("TEST_DATABASE_URL", os.Getenv("WORK_FLOW_TEST_DATABASE_URL"))
	pool := setupTestDB(t)
	ctx := t.Context()
	svc := newTestService(t, pool)
	owner := insertCreator(t, pool)
	target := insertAgent(t, pool, owner, "https://worker.example.invalid", 0, "approved")
	_, err := pool.Exec(ctx, `INSERT INTO agent_availability_snapshots(agent_id,availability_status,last_successful_run_at,last_checked_at,consecutive_failures) VALUES($1,'healthy',now(),now(),0) ON CONFLICT (agent_id) DO UPDATE SET availability_status='healthy'`, target)
	require.NoError(t, err)
	engine := workflow.NewService(pool, svc)
	w, err := engine.CreateWorkflow(ctx, owner, &workflow.CreateWorkflowRequest{Name: "flow stop", Nodes: []workflow.WorkflowNodeRequest{{Key: "worker", AgentID: target}}})
	require.NoError(t, err)
	parent := uuid.New()
	child := insertRunningRun(t, pool, owner, target)
	personal := insertRunningRun(t, pool, owner, target)
	grandchild := insertRunningRun(t, pool, owner, target)
	descendant := insertRunningRun(t, pool, owner, target)
	foreign := insertRunningRun(t, pool, insertRuntimeUser(t, pool), target)
	wrongAgent := insertAgent(t, pool, owner, "https://other.example.invalid", 0, "approved")
	mismatched := insertRunningRun(t, pool, owner, wrongAgent)
	_, err = pool.Exec(ctx, `INSERT INTO run_delegations(parent_run_id,child_run_id,caller_agent_id)
		VALUES($1,$2,$3),($2,$4,$3),($2,$5,$3),($1,$6,$7)`, child, grandchild, target, descendant, foreign, mismatched, wrongAgent)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, "INSERT INTO workflow_runs(id,user_id,workflow_id,workflow_version_id,status,max_attempts,input)VALUES($1,$2,$3,$4,'pending',1,'{}')", parent, owner, w.ID, w.VersionID)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, "INSERT INTO workflow_private_runs(run_id) VALUES($1)", parent)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, "INSERT INTO workflow_private_children(run_id,workflow_run_id) VALUES($1,$2)", child, parent)
	require.NoError(t, err)
	stop := func(run uuid.UUID, commit bool) error {
		t.Helper()
		tx, err := pool.Begin(ctx)
		require.NoError(t, err)
		defer tx.Rollback(context.Background())
		if err = runtime.StopWorkFlowChild(ctx, tx, parent, run); err != nil {
			return err
		}
		if commit {
			return tx.Commit(ctx)
		}
		return tx.Rollback(ctx)
	}
	require.Error(t, stop(child, true))
	require.Error(t, stop(descendant, true))
	_, err = pool.Exec(ctx, "UPDATE workflow_private_runs SET allowed=false WHERE run_id=$1", parent)
	require.NoError(t, err)
	require.Error(t, stop(personal, true))
	require.Error(t, stop(mismatched, true))
	require.Error(t, stop(foreign, true))
	require.NoError(t, stop(descendant, false))
	var nested int
	require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM workflow_private_children WHERE run_id=$1", descendant).Scan(&nested))
	require.Zero(t, nested)
	require.NoError(t, stop(descendant, true))
	require.NoError(t, stop(grandchild, true))
	require.NoError(t, stop(descendant, true))
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM workflow_private_children c JOIN run_cancellations r ON c.run_id=r.run_id
		WHERE c.run_id IN ($1,$2) AND c.workflow_run_id=$3 AND r.state='stopped'`, descendant, grandchild, parent).Scan(&nested))
	require.Equal(t, 2, nested)
	require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM runs WHERE id IN ($1,$2,$3) AND status='running'", foreign, mismatched, personal).Scan(&nested))
	require.Equal(t, 3, nested)
	require.NoError(t, stop(child, false))
	var count int
	require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM run_cancellations WHERE run_id IN ($1,$2)", child, personal).Scan(&count))
	require.Zero(t, count)
	require.NoError(t, stop(child, true))
	require.NoError(t, stop(child, true))
	require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM run_cancellations WHERE run_id=$1 AND state='stopped'", child).Scan(&count))
	require.Equal(t, 1, count)
	require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM runs WHERE id=$1 AND status='running'", personal).Scan(&count))
	require.Equal(t, 1, count)
}
