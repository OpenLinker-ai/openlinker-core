package workflow_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/workflow"
)

func TestCanceledRunHidesUpstreamInputFromItsViewer(t *testing.T) {
	f := setupDerivedFixture(t)
	run, err := f.run(t, []workflow.WorkflowNodeRequest{
		{Key: "first", AgentID: f.foreign},
		{Key: "second", AgentID: f.own, Config: renamedUpstreamMapping()},
	}, nil)
	require.NoError(t, err)
	child := uuid.MustParse(run.Steps[1].RunID)
	deadline := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	waiting := f.copyRun(t, child, `{"status":"running","dispatch_state":"pending",
		"output":null,"finished_at":null,"duration_ms":null,"result_id":null,"result_fingerprint":null,"terminal_event_id":null,
		"latest_attempt_id":null,"active_attempt_id":null,"lease_id":null,"executor_type":null,"active_core_instance_id":null,
		"lease_offered_at":null,"lease_accepted_at":null,"lease_expires_at":null,"attempt_deadline_at":null,
		"attempt_count":0,"offer_count":0,"fencing_token":0,"dispatch_deadline_at":"`+deadline+`","run_deadline_at":"`+deadline+`"}`)
	_, err = f.pool.Exec(t.Context(), "UPDATE workflow_run_steps SET run_id=$1 WHERE id=$2", waiting, uuid.MustParse(run.Steps[1].ID))
	require.NoError(t, err)
	raw, err := f.runtime.GetRunUnprojected(t.Context(), f.buyer, waiting)
	require.NoError(t, err)
	require.Equal(t, derivedSourceIP, raw.Input["city"])
	canceled, err := f.runtime.CancelRun(t.Context(), f.buyer, waiting)
	require.NoError(t, err)
	require.Equal(t, "canceled", canceled.Status)
	requireNothingDerivedLeaks(t, "canceled run", canceled)
	require.Equal(t, "kept", canceled.Input["marker"])
	require.True(t, canceled.OutputRedacted)
}
