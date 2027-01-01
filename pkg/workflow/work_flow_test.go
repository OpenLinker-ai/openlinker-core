package workflow_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/workflow"
)

func newWorkStage(t *testing.T) (*engineFixture, workflow.WorkStage, *atomic.Int32) {
	t.Helper()
	f := okAgentFixture(t)
	calls := &atomic.Int32{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		writeAgentOutput(w, map[string]any{"ok": true})
	}))
	t.Cleanup(server.Close)
	agent := insertWorkflowAgent(t, f.pool, f.ownerID, server.URL)
	created, err := f.svc.CreateWorkflow(t.Context(), f.ownerID, &workflow.CreateWorkflowRequest{Name: "Private stage", Nodes: []workflow.WorkflowNodeRequest{{Key: "worker", AgentID: agent}}})
	require.NoError(t, err)
	f.workflowID = uuid.MustParse(created.ID)
	f.agentID = agent
	req := workflow.WorkStage{WorkflowID: f.workflowID, DefinitionID: uuid.MustParse(created.VersionID), Version: 1, ExpectedCurrentVersion: 1, MaxAttempts: 1}
	tx, err := f.pool.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	req.Policy, err = f.svc.CheckWorkStage(t.Context(), tx, f.ownerID, req)
	require.NoError(t, err)
	require.NotEmpty(t, req.Policy)
	require.NoError(t, tx.Commit(t.Context()))
	return f, req, calls
}

func TestWorkStageSharesCallerTransactionAndRealWorker(t *testing.T) {
	f, req, calls := newWorkStage(t)
	ctx := t.Context()
	launch := uuid.New()
	input := map[string]any{"decision": "deliver"}
	until := time.Now().Add(time.Hour)
	count := func() int {
		var n int
		require.NoError(t, f.pool.QueryRow(ctx, "SELECT count(*) FROM workflow_runs WHERE id=$1", launch).Scan(&n))
		return n
	}
	for _, commit := range []bool{false, true} {
		tx, err := f.pool.Begin(ctx)
		require.NoError(t, err)
		defer tx.Rollback(context.Background())
		require.NoError(t, f.svc.QueueWorkStage(ctx, tx, f.ownerID, launch, req, input, until))
		require.Equal(t, 0, count())
		var state, decision string
		require.NoError(t, tx.QueryRow(ctx, "SELECT status,input->>'decision' FROM workflow_runs WHERE id=$1 AND workflow_version_id=$2 AND user_id=$3 AND max_attempts=1", launch, req.DefinitionID, f.ownerID).Scan(&state, &decision))
		require.Equal(t, "pending", state)
		require.Equal(t, "deliver", decision)
		claimed, err := f.svc.ClaimAndRunPendingWorkflow(ctx)
		require.NoError(t, err)
		require.False(t, claimed)
		if commit {
			require.NoError(t, tx.Commit(ctx))
		} else {
			require.NoError(t, tx.Rollback(ctx))
		}
	}
	require.Equal(t, 1, count())
	require.Zero(t, calls.Load())
	tx, err := f.pool.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	require.Error(t, f.svc.QueueWorkStage(ctx, tx, f.ownerID, launch, req, map[string]any{"decision": "replace"}, until))
	require.NoError(t, tx.Rollback(ctx))
	claimed, err := f.svc.ClaimAndRunPendingWorkflow(ctx)
	require.NoError(t, err)
	require.True(t, claimed)
	actual, err := f.svc.GetWorkflowRun(ctx, f.ownerID, launch)
	require.NoError(t, err)
	require.Equal(t, "success", actual.Status)
	require.Len(t, actual.Steps, 1)
	require.NotEmpty(t, actual.Steps[0].RunID)
	require.EqualValues(t, 1, calls.Load())
	require.Equal(t, 1, count())
}

func TestWorkStageRefusesUnownedObsoleteAndExpiredDefinitions(t *testing.T) {
	f, req, calls := newWorkStage(t)
	ctx := t.Context()
	until := time.Now().Add(time.Hour)
	try := func(owner uuid.UUID, st workflow.WorkStage, end time.Time) {
		t.Helper()
		tx, err := f.pool.Begin(ctx)
		require.NoError(t, err)
		defer tx.Rollback(context.Background())
		err = f.svc.QueueWorkStage(ctx, tx, owner, uuid.New(), st, map[string]any{}, end)
		require.Error(t, err)
	}
	try(uuid.New(), req, until)
	try(f.ownerID, req, time.Now().Add(-time.Second))
	for _, edit := range []func(*workflow.WorkStage){
		func(r *workflow.WorkStage) { r.DefinitionID = uuid.New() },
		func(r *workflow.WorkStage) { r.ExpectedCurrentVersion = 2 },
		func(r *workflow.WorkStage) { r.Version = 2 },
		func(r *workflow.WorkStage) { r.MaxAttempts = 11 },
		func(r *workflow.WorkStage) { r.Policy = "untrusted" },
	} {
		changed := req
		edit(&changed)
		try(f.ownerID, changed, until)
	}
	_, err := f.pool.Exec(ctx, "UPDATE workflow_admission SET state='draining' WHERE singleton")
	require.NoError(t, err)
	try(f.ownerID, req, until)
	resetWorkflowAdmission(t, f.pool)
	_, err = f.pool.Exec(ctx, "UPDATE agents SET endpoint_url='https://new.example.invalid' WHERE id=$1", f.agentID)
	require.NoError(t, err)
	try(f.ownerID, req, until)
	_, err = f.svc.UpdateWorkflow(ctx, f.ownerID, f.workflowID, 1, renamedDefinition(f, "changed"))
	require.NoError(t, err)
	try(f.ownerID, req, until)
	var n int
	require.NoError(t, f.pool.QueryRow(ctx, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", f.workflowID).Scan(&n))
	require.Zero(t, n)
	require.Zero(t, calls.Load())
}

func TestWorkStageSamplesClockAfterLockWait(t *testing.T) {
	f, req, _ := newWorkStage(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	gate, err := f.pool.Begin(ctx)
	require.NoError(t, err)
	defer gate.Rollback(context.Background())
	var pid int32
	require.NoError(t, gate.QueryRow(ctx, "SELECT pg_backend_pid() FROM workflow_admission WHERE singleton FOR UPDATE").Scan(&pid))
	tx, err := f.pool.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	var deadline time.Time
	require.NoError(t, tx.QueryRow(ctx, "SELECT clock_timestamp()+interval '1 second'").Scan(&deadline))
	done := make(chan error, 1)
	go func() { done <- f.svc.QueueWorkStage(ctx, tx, f.ownerID, uuid.New(), req, map[string]any{}, deadline) }()
	backendBlockedBy(ctx, t, f, pid, "the admission gate must be read while locked")
	_, err = gate.Exec(ctx, "SELECT pg_sleep(GREATEST(EXTRACT(EPOCH FROM $1::timestamptz-clock_timestamp()),0))", deadline)
	require.NoError(t, err)
	require.NoError(t, gate.Commit(ctx))
	require.ErrorIs(t, <-done, workflow.ErrWorkStageExpired)
	require.NoError(t, tx.Commit(ctx))
}

func TestWorkStageStopUsesOriginalEngineAndCanRollback(t *testing.T) {
	f, req, calls := newWorkStage(t)
	ctx := t.Context()
	key := uuid.New()
	require.NoError(t, pgx.BeginFunc(ctx, f.pool, func(tx pgx.Tx) error {
		return f.svc.QueueWorkStage(ctx, tx, f.ownerID, key, req, map[string]any{}, time.Now().Add(time.Hour))
	}))
	for _, commit := range []bool{false, true, true} {
		tx, err := f.pool.Begin(ctx)
		require.NoError(t, err)
		defer tx.Rollback(context.Background())
		require.Error(t, f.svc.StopWorkStage(ctx, tx, uuid.New(), key))
		require.NoError(t, f.svc.StopWorkStage(ctx, tx, f.ownerID, key))
		if commit {
			require.NoError(t, tx.Commit(ctx))
		} else {
			require.NoError(t, tx.Rollback(ctx))
		}
		var state string
		var cancellations int
		require.NoError(t, f.pool.QueryRow(ctx, "SELECT status,(SELECT count(*) FROM workflow_run_cancellations WHERE workflow_run_id=$1) FROM workflow_runs WHERE id=$1", key).Scan(&state, &cancellations))
		if commit {
			require.Equal(t, "canceled", state)
			require.Equal(t, 1, cancellations)
		} else {
			require.Equal(t, "pending", state)
			require.Zero(t, cancellations)
		}
	}
	claimed, err := f.svc.ClaimAndRunPendingWorkflow(ctx)
	require.NoError(t, err)
	require.False(t, claimed)
	require.Zero(t, calls.Load())
}

func TestWorkStageMarkedSourceCannotBypassANewGate(t *testing.T) {
	f, req, _ := newWorkStage(t)
	ctx := t.Context()
	launch := uuid.New()
	require.NoError(t, pgx.BeginFunc(ctx, f.pool, func(tx pgx.Tx) error {
		return f.svc.QueueWorkStage(ctx, tx, f.ownerID, launch, req, map[string]any{"purpose": "isolated"}, time.Now().Add(time.Hour))
	}))
	claimed, err := f.svc.ClaimAndRunPendingWorkflow(ctx)
	require.NoError(t, err)
	require.True(t, claimed)
	_, err = f.pool.Exec(ctx, "INSERT INTO workflow_private_runs(run_id) VALUES($1)", launch)
	require.NoError(t, err)
	for _, override := range []bool{true, false} {
		_, err = f.svc.RerunWorkflowStep(ctx, f.ownerID, launch, &workflow.RerunWorkflowStepRequest{NodeKey: "worker", AcknowledgeUnconfirmedChildren: override})
		require.Error(t, err)
	}
	_, err = f.pool.Exec(ctx, "UPDATE workflow_runs SET status='failed' WHERE id=$1", launch)
	require.NoError(t, err)
	_, err = f.svc.RetryWorkflowRun(ctx, f.ownerID, launch, &workflow.RetryWorkflowRunRequest{AcknowledgeUnconfirmedChildren: true})
	require.Error(t, err)
	var n int
	require.NoError(t, f.pool.QueryRow(ctx, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", req.WorkflowID).Scan(&n))
	require.Equal(t, 1, n)
}

func TestWorkStageDoesNotCreateWhenInsertLockConsumesDeadline(t *testing.T) {
	f, req, _ := newWorkStage(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	gate, err := f.pool.Begin(ctx)
	require.NoError(t, err)
	defer gate.Rollback(context.Background())
	var pid int32
	require.NoError(t, gate.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid))
	_, err = gate.Exec(ctx, "LOCK workflow_runs IN SHARE MODE")
	require.NoError(t, err)
	tx, err := f.pool.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	var deadline time.Time
	require.NoError(t, tx.QueryRow(ctx, "SELECT clock_timestamp()+interval '1 second'").Scan(&deadline))
	key := uuid.New()
	done := make(chan error, 1)
	go func() { done <- f.svc.QueueWorkStage(ctx, tx, f.ownerID, key, req, map[string]any{}, deadline) }()
	backendBlockedBy(ctx, t, f, pid, "the final insert must wait for the write lock")
	_, err = gate.Exec(ctx, "SELECT pg_sleep(GREATEST(EXTRACT(EPOCH FROM $1::timestamptz-clock_timestamp()),0))", deadline)
	require.NoError(t, err)
	require.NoError(t, gate.Commit(ctx))
	require.ErrorIs(t, <-done, workflow.ErrWorkStageExpired)
	require.NoError(t, tx.Commit(ctx))
	var count int
	require.NoError(t, f.pool.QueryRow(ctx, "SELECT count(*) FROM workflow_runs WHERE id=$1", key).Scan(&count))
	require.Zero(t, count)
}
