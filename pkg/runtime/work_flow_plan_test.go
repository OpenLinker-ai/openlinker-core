package runtime_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func TestWorkPlanRunCommitsOnlyWithFenceAndDispatch(t *testing.T) {
	ctx := t.Context()
	pool := setupTestDB(t)
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"output": map[string]any{"done": true}})
	}))
	t.Cleanup(server.Close)
	actor := insertCreator(t, pool)
	agent := insertAgent(t, pool, actor, server.URL, 0, "approved")
	service := newTestService(t, pool)
	req := runtime.RunRequest{AgentID: agent.String(), CreationProtocol: "plan", CreationMethod: "plans.run", IdempotencyKey: "plan/" + uuid.NewString(), Input: map[string]any{"task": "daily"}}
	var beforeCalls, afterCalls int
	var beforeTx pgx.Tx
	before := func(ctx context.Context, tx pgx.Tx) error {
		beforeCalls++
		beforeTx = tx
		return nil
	}
	var runID uuid.UUID
	after := func(ctx context.Context, tx pgx.Tx, run uuid.UUID) error {
		afterCalls++
		require.Same(t, beforeTx, tx)
		runID = run
		var found bool
		require.NoError(t, tx.QueryRow(ctx, "SELECT EXISTS(SELECT FROM runs WHERE id=$1 AND source='api' AND user_id=$2)", run, actor).Scan(&found))
		require.True(t, found)
		require.NoError(t, pool.QueryRow(ctx, "SELECT EXISTS(SELECT FROM runs WHERE id=$1)", run).Scan(&found))
		require.False(t, found)
		require.Zero(t, calls.Load())
		return nil
	}
	for _, test := range []struct {
		name   string
		change func(*runtime.RunRequest)
	}{
		{"protocol", func(r *runtime.RunRequest) { r.CreationProtocol = "rest" }},
		{"method", func(r *runtime.RunRequest) { r.CreationMethod = "runs.create" }},
		{"identity", func(r *runtime.RunRequest) { r.IdempotencyKey = "" }},
		{"context", func(r *runtime.RunRequest) { r.A2AContext = &runtime.RunA2AContextRequest{RootContextID: "private"} }},
		{"metadata", func(r *runtime.RunRequest) { r.Metadata = map[string]any{"caller": "other"} }},
		{"callback", func(r *runtime.RunRequest) { r.TaskCallback = &runtime.TaskCallbackConfig{URL: server.URL} }},
	} {
		t.Run(test.name, func(t *testing.T) {
			bad := req
			test.change(&bad)
			_, err := service.StartPlanRunWithFence(ctx, actor, &bad, before, after)
			require.Error(t, err)
		})
	}
	_, err := service.StartPlanRunWithFence(ctx, actor, &req, nil, after)
	require.Error(t, err)
	_, err = service.StartPlanRunWithFence(ctx, actor, &req, before, nil)
	require.Error(t, err)
	require.Zero(t, beforeCalls)
	_, err = service.StartPlanRunWithFence(ctx, actor, &req, func(context.Context, pgx.Tx) error { return errors.New("expired") }, after)
	require.Error(t, err)
	require.Zero(t, afterCalls)
	_, err = service.StartPlanRunWithFence(ctx, actor, &req, before, func(ctx context.Context, tx pgx.Tx, r uuid.UUID) error {
		if e := after(ctx, tx, r); e != nil {
			return e
		}
		return errors.New("period unavailable")
	})
	require.Error(t, err)
	var n int
	require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM runs WHERE agent_id=$1", agent).Scan(&n))
	require.Zero(t, n)
	require.Zero(t, calls.Load())
	response, err := service.StartPlanRunWithFence(ctx, actor, &req, before, after)
	require.NoError(t, err)
	require.Equal(t, runID.String(), response.RunID)
	again, err := service.StartPlanRunWithFence(ctx, actor, &req, before, after)
	require.NoError(t, err)
	require.Equal(t, response.RunID, again.RunID)
	require.Equal(t, 2, beforeCalls)
	require.Equal(t, 2, afterCalls)
	require.Eventually(t, func() bool {
		var state string
		return pool.QueryRow(ctx, "SELECT status FROM runs WHERE id=$1", runID).Scan(&state) == nil && state == "success"
	}, 5*time.Second, 20*time.Millisecond)
	require.EqualValues(t, 1, calls.Load())
	require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM runtime_signal_outbox WHERE run_id=$1 AND event_type='run.available'", runID).Scan(&n))
	require.Equal(t, 1, n)
	req.Input["task"] = "changed"
	_, err = service.StartPlanRunWithFence(ctx, actor, &req, before, after)
	require.Error(t, err)
	require.Equal(t, 2, afterCalls)
}

func TestWorkPlanRunNeverAdoptsAnotherPrivateAgent(t *testing.T) {
	pool := setupTestDB(t)
	actor := insertRuntimeUser(t, pool)
	agent := insertAgent(t, pool, insertCreator(t, pool), "https://private.example.invalid/", 0, "approved")
	_, err := pool.Exec(t.Context(), "UPDATE agents SET visibility='private' WHERE id=$1", agent)
	require.NoError(t, err)
	svc := newTestService(t, pool)
	req := &runtime.RunRequest{AgentID: agent.String(), CreationProtocol: "plan", CreationMethod: "plans.run", IdempotencyKey: "plan/" + uuid.NewString(), Input: map[string]any{}}
	_, err = svc.StartPlanRunWithFence(t.Context(), actor, req, func(context.Context, pgx.Tx) error { return nil }, func(context.Context, pgx.Tx, uuid.UUID) error {
		t.Fatal("an ineligible target was dispatched")
		return nil
	})
	require.Error(t, err)
}

func TestWorkPlanRunGetsIndependentTrustedRuntimeContext(t *testing.T) {
	ctx := t.Context()
	pool := setupTestDB(t)
	resetRuntimeNodeAdminTables(t, pool)
	f := insertRuntimeNodeAdminFixture(t, pool)
	actor := insertRuntimeUser(t, pool)
	svc := newTestService(t, pool)
	req := &runtime.RunRequest{AgentID: f.agentID.String(), CreationProtocol: "plan", CreationMethod: "plans.run", IdempotencyKey: "plan/" + uuid.NewString(), Input: map[string]any{"task": "report"}}
	ids := map[string]bool{}
	for range 2 {
		req.IdempotencyKey = "plan/" + uuid.NewString()
		r, err := svc.StartPlanRunWithFence(ctx, actor, req, func(context.Context, pgx.Tx) error { return nil }, func(context.Context, pgx.Tx, uuid.UUID) error { return nil })
		require.NoError(t, err)
		var root string
		require.NoError(t, pool.QueryRow(ctx, "SELECT root_context_id FROM a2a_context_mappings WHERE run_id=$1 AND user_id=$2 AND parent_run_id IS NULL", r.RunID, actor).Scan(&root))
		require.NotEmpty(t, root)
		require.False(t, ids[root])
		ids[root] = true
	}
}

func TestWorkPlanCannotUseRuntimeBrowserProfile(t *testing.T) {
	ctx := t.Context()
	pool := setupTestDB(t)
	resetRuntimeNodeAdminTables(t, pool)
	f := insertRuntimeNodeAdminFixture(t, pool)
	var owner uuid.UUID
	require.NoError(t, pool.QueryRow(ctx, "SELECT creator_id FROM agents WHERE id=$1", f.agentID).Scan(&owner))
	_, err := pool.Exec(ctx, `INSERT INTO runtime_agent_execution_profiles(agent_id,execution_profile,classified_by_credential_id,source_runtime_session_id,interaction_policy_changed_by_user_id)
        VALUES ($1,'browser',$2,$3,$4)`, f.agentID, f.credentialID, f.sessionID, owner)
	require.NoError(t, err)
	svc := newTestService(t, pool)
	req := &runtime.RunRequest{AgentID: f.agentID.String(), CreationProtocol: "plan", CreationMethod: "plans.run", IdempotencyKey: "plan/" + uuid.NewString(), Input: map[string]any{"task": "daily"}}
	invoked := false
	_, err = svc.StartPlanRunWithFence(ctx, owner, req, func(context.Context, pgx.Tx) error { invoked = true; return nil }, func(context.Context, pgx.Tx, uuid.UUID) error { invoked = true; return nil })
	require.Error(t, err)
	require.False(t, invoked)
	var n int
	require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM runs WHERE agent_id=$1", f.agentID).Scan(&n))
	require.Zero(t, n)
}
