package workflow_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	runtimemod "github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workflow"
)

func failedRunWithOpenQueuedStop(t *testing.T) (*engineFixture, uuid.UUID) {
	t.Helper()
	var pool atomic.Pointer[engineFixture]
	f := newEngineFixture(t, func(_ int64, w http.ResponseWriter, r *http.Request) {
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			var launched bool
			_ = pool.Load().pool.QueryRow(r.Context(), `
				SELECT EXISTS (SELECT 1 FROM workflow_run_steps WHERE node_key = 'b' AND run_id IS NOT NULL)`).Scan(&launched)
			if launched {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		http.Error(w, "node failed", http.StatusInternalServerError)
	})
	pool.Store(f)
	ctx := context.Background()
	creatorID := insertWorkflowUser(t, f.pool, "wf-a4-queued-creator")
	queuedAgentID := insertWorkflowAgent(t, f.pool, creatorID, "openlinker-runtime://workflow-a4-queued")
	_, err := f.pool.Exec(ctx, `UPDATE agents SET connection_mode = 'runtime' WHERE id = $1`, queuedAgentID)
	require.NoError(t, err)
	insertQueuedRuntimeSession(t, f.pool, uuid.New(), creatorID, queuedAgentID)
	created, err := f.svc.CreateWorkflow(ctx, f.ownerID, &workflow.CreateWorkflowRequest{
		Name: "a4", Semantics: "v2",
		Nodes: []workflow.WorkflowNodeRequest{{Key: "a", AgentID: f.agentID}, {Key: "b", AgentID: queuedAgentID}},
		Edges: []map[string]interface{}{},
	})
	require.NoError(t, err)
	queued, err := f.svc.StartWorkflowRun(ctx, f.ownerID, uuid.MustParse(created.ID), &workflow.RunWorkflowRequest{})
	require.NoError(t, err)
	installStopFault(t, f.pool, "UPDATE")
	claimCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	claimed, err := f.svc.ClaimAndRunPendingWorkflow(claimCtx)
	require.NoError(t, err)
	require.True(t, claimed)
	removeStopFault(t, f.pool)
	runID := uuid.MustParse(queued.ID)
	var state string
	require.NoError(t, f.pool.QueryRow(ctx, `SELECT state FROM workflow_step_stops WHERE workflow_run_id = $1`, runID).Scan(&state))
	require.Equal(t, "requested", state)
	return f, runID
}

func TestWorkflowConcurrentCancelAndRetryNeverOverlapAnOpenStop(t *testing.T) {
	f, sourceID := failedRunWithOpenQueuedStop(t)
	ctx := context.Background()
	_, err := f.pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS wf_retry_audit (run_id uuid PRIMARY KEY, open_stops int NOT NULL);
		TRUNCATE wf_retry_audit;
		CREATE OR REPLACE FUNCTION wf_retry_audit() RETURNS trigger AS $f$
		BEGIN
			INSERT INTO wf_retry_audit
			SELECT NEW.id, COUNT(*) FROM workflow_step_stops s JOIN workflow_runs r ON r.id = s.workflow_run_id
			WHERE r.workflow_id = NEW.workflow_id AND s.state IN ('requested', 'stopping');
			RETURN NEW;
		END
		$f$ LANGUAGE plpgsql;
		DROP TRIGGER IF EXISTS wf_retry_audit ON workflow_runs;
		CREATE TRIGGER wf_retry_audit AFTER INSERT ON workflow_runs FOR EACH ROW EXECUTE FUNCTION wf_retry_audit();`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = f.pool.Exec(context.Background(), `DROP TRIGGER IF EXISTS wf_retry_audit ON workflow_runs`)
	})

	start := make(chan struct{})
	var wg sync.WaitGroup
	var retried, refused atomic.Int32
	failures := make(chan error, 64)
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for range 200 {
				_, err := f.svc.RetryWorkflowRun(ctx, f.ownerID, sourceID, nil)
				if err == nil {
					retried.Add(1)
					return
				}
				var httpErr *httpx.HTTPError
				if !errors.As(err, &httpErr) || httpErr.Code != httpx.ErrorCode("WORKFLOW_CHILDREN_STOPPING") {
					failures <- err
					return
				}
				refused.Add(1)
				time.Sleep(5 * time.Millisecond)
			}
		}()
	}
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for range 50 {
				_, err := f.svc.CancelWorkflowRun(ctx, f.ownerID, sourceID)
				var httpErr *httpx.HTTPError
				if !errors.As(err, &httpErr) || httpErr.Status != http.StatusConflict {
					failures <- err
					return
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		time.Sleep(30 * time.Millisecond)
		for range 200 {
			if _, err := f.svc.ReconcileWorkflowStepStops(ctx, 10); err != nil {
				failures <- err
				return
			}
			var state string
			if err := f.pool.QueryRow(ctx, `SELECT state FROM workflow_step_stops WHERE workflow_run_id = $1`, sourceID).Scan(&state); err != nil {
				failures <- err
				return
			}
			if state == "stopped" {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		failures <- errors.New("stop record never finished")
	}()
	close(start)
	wg.Wait()
	close(failures)
	for err := range failures {
		require.NoError(t, err)
	}

	require.EqualValues(t, 6, retried.Load())
	require.Positive(t, refused.Load())
	var audited, overlapping int
	require.NoError(t, f.pool.QueryRow(ctx, `
		SELECT COUNT(*), COUNT(*) FILTER (WHERE open_stops > 0) FROM wf_retry_audit`).Scan(&audited, &overlapping))
	require.Equal(t, 6, audited)
	require.Zero(t, overlapping)
	var sourceStatus string
	var appliedCancellations int
	require.NoError(t, f.pool.QueryRow(ctx, `
		SELECT status, (SELECT COUNT(*) FROM workflow_run_cancellations WHERE workflow_run_id = $1 AND state <> 'not_applied')
		FROM workflow_runs WHERE id = $1`, sourceID).Scan(&sourceStatus, &appliedCancellations))
	require.Equal(t, "failed", sourceStatus)
	require.Zero(t, appliedCancellations)
}

func TestWorkflowRerunInsideAConditionalBranch(t *testing.T) {
	var mu sync.Mutex
	category := "refund"
	calls := map[string]int{}
	f := newEngineFixture(t, func(_ int64, w http.ResponseWriter, r *http.Request) {
		var req runtimemod.AgentRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		key, _ := req.Input["node_key"].(string)
		mu.Lock()
		calls[key]++
		current := category
		mu.Unlock()
		if key == "classify" {
			writeAgentOutput(w, map[string]interface{}{"category": current})
			return
		}
		writeAgentOutput(w, map[string]interface{}{"handled": key})
	})
	workflowID := createV2Workflow(t, f, []workflow.WorkflowNodeRequest{{Key: "classify"}, {Key: "refund"}, {Key: "other"}},
		[]map[string]interface{}{
			{"from": "classify", "to": "refund", "when": map[string]interface{}{"path": []interface{}{"category"}, "op": "eq", "value": "refund"}},
			{"from": "classify", "to": "other", "when": map[string]interface{}{"path": []interface{}{"category"}, "op": "ne", "value": "refund"}},
		}, nil)
	ctx := context.Background()
	source, err := f.svc.RunWorkflow(ctx, f.ownerID, workflowID, &workflow.RunWorkflowRequest{})
	require.NoError(t, err)
	require.Equal(t, "success", source.Status)
	sourceID := uuid.MustParse(source.ID)

	nodeStates := func(runID uuid.UUID) map[string]string {
		rows, err := f.pool.Query(ctx, `SELECT node_key, state FROM workflow_run_nodes WHERE workflow_run_id = $1`, runID)
		require.NoError(t, err)
		defer rows.Close()
		states := map[string]string{}
		for rows.Next() {
			var key, state string
			require.NoError(t, rows.Scan(&key, &state))
			states[key] = state
		}
		require.NoError(t, rows.Err())
		return states
	}
	finish := func(rerun *workflow.WorkflowStepRerunResponse) *workflow.WorkflowRunResponse {
		claimed, err := f.svc.ClaimAndRunPendingWorkflow(ctx)
		require.NoError(t, err)
		require.True(t, claimed)
		run, err := f.svc.GetWorkflowRun(ctx, f.ownerID, uuid.MustParse(rerun.RerunRunID))
		require.NoError(t, err)
		return run
	}

	branch, err := f.svc.RerunWorkflowStep(ctx, f.ownerID, sourceID, &workflow.RerunWorkflowStepRequest{NodeKey: "refund"})
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"classify", "other"}, branch.ReusedNodeKeys)
	require.Equal(t, []string{"refund"}, branch.RerunNodeKeys)
	run := finish(branch)
	require.Equal(t, "success", run.Status)
	require.Equal(t, map[string]string{"classify": "success", "refund": "success", "other": "skipped"}, nodeStates(uuid.MustParse(run.ID)))
	require.Equal(t, []interface{}{"refund"}, run.Output["terminal_nodes"])
	mu.Lock()
	require.Equal(t, map[string]int{"classify": 1, "refund": 2}, calls)
	category = "other"
	mu.Unlock()

	root, err := f.svc.RerunWorkflowStep(ctx, f.ownerID, sourceID, &workflow.RerunWorkflowStepRequest{NodeKey: "classify"})
	require.NoError(t, err)
	require.Empty(t, root.ReusedNodeKeys)
	require.ElementsMatch(t, []string{"classify", "refund", "other"}, root.RerunNodeKeys)
	run = finish(root)
	require.Equal(t, "success", run.Status)
	require.Equal(t, map[string]string{"classify": "success", "refund": "skipped", "other": "success"}, nodeStates(uuid.MustParse(run.ID)))
	require.Equal(t, []interface{}{"other"}, run.Output["terminal_nodes"])
	mu.Lock()
	require.Equal(t, map[string]int{"classify": 2, "refund": 2, "other": 1}, calls)
	mu.Unlock()

	_, err = f.svc.RerunWorkflowStep(ctx, f.ownerID, sourceID, &workflow.RerunWorkflowStepRequest{NodeKey: "other"})
	require.NoError(t, err)
}
