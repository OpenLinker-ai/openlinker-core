package workflow

import (
	"context"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
)

func TestWorkStageSchedulerReadsItsOwnTerminalSnapshot(t *testing.T) {
	if os.Getenv("WORK_FLOW_TEST_DATABASE_URL") == "" {
		t.Skip("requires a migrated work flows database")
	}
	t.Setenv("TEST_DATABASE_URL", os.Getenv("WORK_FLOW_TEST_DATABASE_URL"))
	svc, lease := leaseTestRun(t, time.Minute)
	ctx, cancel := context.WithTimeout(withWorkflowRunLease(t.Context(), lease), 5*time.Second)
	defer cancel()
	run, err := svc.queries.GetWorkflowRunByID(ctx, lease.runID)
	require.NoError(t, err)
	_, err = svc.pool.Exec(ctx, "INSERT INTO workflow_private_runs(run_id) VALUES($1)", run.ID)
	require.NoError(t, err)
	_, err = svc.GetWorkflowRun(ctx, run.UserID, run.ID)
	var hidden *httpx.HTTPError
	require.ErrorAs(t, err, &hidden)
	require.Equal(t, http.StatusNotFound, hidden.Status)
	result, err := svc.executeWorkflowRun(ctx, db.Workflow{ID: run.WorkflowID}, nil, &workflowGraph{}, run, map[string]any{})
	require.NoError(t, err)
	require.Equal(t, run.ID.String(), result.ID)
	require.Equal(t, "success", result.Status)
	_, err = svc.GetWorkflowRun(ctx, run.UserID, run.ID)
	require.ErrorAs(t, err, &hidden)
	require.Equal(t, http.StatusNotFound, hidden.Status)
}
