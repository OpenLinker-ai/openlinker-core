package workflow_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	runtimemod "github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workflow"
)

const (
	derivedUpstreamToken = "upstream-seller-token"
	derivedSourceIP      = "203.0.113.7"
)

type derivedFixture struct {
	pool       *pgxpool.Pool
	runtime    *runtimemod.Service
	svc        *workflow.Service
	buyer      uuid.UUID
	foreign    uuid.UUID
	own        uuid.UUID
	foreignBad uuid.UUID
}

func setupDerivedFixture(t *testing.T) derivedFixture {
	t.Helper()
	pool := setupWorkflowTestDB(t)
	ctx := context.Background()
	reply := func(build func(r *http.Request, input map[string]interface{}) map[string]interface{}) string {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer r.Body.Close()
			var req runtimemod.AgentRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(build(r, req.Input))
		}))
		t.Cleanup(server.Close)
		return server.URL
	}
	upstream := reply(func(r *http.Request, _ map[string]interface{}) map[string]interface{} {
		return map[string]interface{}{"output": map[string]interface{}{
			"origin": derivedSourceIP, "marker": "kept", "list": []string{r.Header.Get("X-Openlinker-Token")},
			"headers": map[string]interface{}{"Authorization": "Bearer internal-gateway-key", "X-Openlinker-Token": r.Header.Get("X-Openlinker-Token")},
		}}
	})
	echo := reply(func(_ *http.Request, input map[string]interface{}) map[string]interface{} {
		return map[string]interface{}{"output": map[string]interface{}{"echo": input, "origin": "192.0.2.10", "marker": "kept"}}
	})
	failing := reply(func(r *http.Request, _ map[string]interface{}) map[string]interface{} {
		return map[string]interface{}{"error": map[string]interface{}{
			"code": "UPSTREAM", "message": "refused " + r.Header.Get("X-Openlinker-Token"),
		}}
	})

	f := derivedFixture{pool: pool, buyer: insertWorkflowUser(t, pool, "wf-derived-buyer")}
	seller := insertWorkflowUser(t, pool, "wf-derived-seller")
	f.foreign = insertWorkflowAgent(t, pool, seller, upstream)
	f.own = insertWorkflowAgent(t, pool, f.buyer, echo)
	f.foreignBad = insertWorkflowAgent(t, pool, seller, failing)
	for _, agentID := range []uuid.UUID{f.foreign, f.own} {
		insertWorkflowAgentCapability(t, pool, agentID, `{"type":"object"}`)
	}
	_, err := pool.Exec(ctx, `UPDATE agents SET endpoint_auth_header=$2 WHERE creator_id=$1`, seller, derivedUpstreamToken)
	require.NoError(t, err)
	f.runtime = runtimemod.NewService(pool, newWorkflowRuntimeTestConfig(5, true))
	f.runtime.ConfigureCoreRuntime(uuid.New())
	f.svc = workflow.NewService(pool, f.runtime)
	return f
}

func (f derivedFixture) run(t *testing.T, nodes []workflow.WorkflowNodeRequest, edges []map[string]interface{}) (*workflow.WorkflowRunResponse, error) {
	t.Helper()
	created, err := f.svc.CreateWorkflow(context.Background(), f.buyer, &workflow.CreateWorkflowRequest{
		Name: "Derived output", Description: "derived output", Nodes: nodes, Edges: edges,
	})
	require.NoError(t, err)
	return f.svc.RunWorkflow(context.Background(), f.buyer, uuid.MustParse(created.ID), &workflow.RunWorkflowRequest{
		Input: map[string]interface{}{"topic": "derived"},
	})
}

func requireNothingDerivedLeaks(t *testing.T, label string, value interface{}) {
	t.Helper()
	encoded, err := json.Marshal(value)
	require.NoError(t, err)
	for _, leaked := range []string{derivedUpstreamToken, derivedSourceIP, "internal-gateway-key"} {
		require.NotContains(t, string(encoded), leaked, label)
	}
}

func renamedUpstreamMapping() map[string]interface{} {
	field := func(path ...interface{}) map[string]interface{} {
		return map[string]interface{}{"source": "dependency", "node_key": "first", "path": path}
	}
	return map[string]interface{}{"input_mapping": map[string]interface{}{"version": "v1", "fields": map[string]interface{}{
		"city":     field("origin"),
		"approver": field("headers", "Authorization"),
		"note":     field("headers", "X-Openlinker-Token"),
		"marker":   field("marker"),
	}}}
}

func TestSynchronousWorkflowFailureHidesUpstreamCredentials(t *testing.T) {
	f := setupDerivedFixture(t)
	_, err := f.run(t, []workflow.WorkflowNodeRequest{{Key: "first", AgentID: f.foreignBad}}, nil)
	requireWorkflowHTTPStatus(t, err, http.StatusInternalServerError)
	require.NotContains(t, err.Error(), derivedUpstreamToken)
	require.Contains(t, err.Error(), "refused [redacted]")
}

func TestRenamedUpstreamValuesStayHiddenFromWorkflowAndChildRuns(t *testing.T) {
	f := setupDerivedFixture(t)
	run, err := f.run(t, []workflow.WorkflowNodeRequest{
		{Key: "first", AgentID: f.foreign},
		{Key: "second", AgentID: f.own, Config: renamedUpstreamMapping()},
	}, nil)
	require.NoError(t, err)
	require.Equal(t, "success", run.Status)
	require.Len(t, run.Steps, 2)
	requireNothingDerivedLeaks(t, "workflow run", run)
	require.Equal(t, "kept", run.Steps[1].Input["marker"])
	require.True(t, run.Steps[1].OutputRedacted)

	ctx := context.Background()
	childID := uuid.MustParse(run.Steps[1].RunID)
	raw, err := f.runtime.GetRunUnprojected(ctx, f.buyer, childID)
	require.NoError(t, err)
	require.Equal(t, derivedSourceIP, raw.Input["city"])

	child, err := f.runtime.GetRun(ctx, f.buyer, childID)
	require.NoError(t, err)
	requireNothingDerivedLeaks(t, "child run", child)
	require.Equal(t, "kept", child.Input["marker"])
	require.Equal(t, "192.0.2.10", child.Output["origin"], "own Agent output keeps its own fields")
	require.True(t, child.OutputRedacted)

	messages, err := f.runtime.ListRunMessages(ctx, f.buyer, childID)
	require.NoError(t, err)
	require.NotEmpty(t, messages)
	requireNothingDerivedLeaks(t, "child messages", messages)
	events, err := f.runtime.ListRunEvents(ctx, f.buyer, childID, 0, 100)
	require.NoError(t, err)
	requireNothingDerivedLeaks(t, "child events", events)
	page, err := f.runtime.ListRunEventsPage(ctx, f.buyer, childID, 0, 100)
	require.NoError(t, err)
	requireNothingDerivedLeaks(t, "child event page", page)
	artifacts, err := f.runtime.ListRunArtifacts(ctx, f.buyer, childID)
	require.NoError(t, err)
	requireNothingDerivedLeaks(t, "child artifacts", artifacts)

	first, err := f.runtime.GetRun(ctx, f.buyer, uuid.MustParse(run.Steps[0].RunID))
	require.NoError(t, err)
	requireNothingDerivedLeaks(t, "first run", first)
	workflowInput, ok := first.Input["workflow_input"].(map[string]interface{})
	require.True(t, ok)
	require.Equal(t, "derived", workflowInput["topic"])
}

func TestIndependentOwnStepKeepsItsOriginalOutput(t *testing.T) {
	f := setupDerivedFixture(t)
	mapping := map[string]interface{}{"input_mapping": map[string]interface{}{"version": "v1", "fields": map[string]interface{}{
		"topic": map[string]interface{}{"source": "workflow_input", "path": []interface{}{"topic"}},
	}}}
	run, err := f.run(t, []workflow.WorkflowNodeRequest{
		{Key: "mine", AgentID: f.own, Config: mapping},
		{Key: "theirs", AgentID: f.foreign, Config: mapping},
	}, []map[string]interface{}{})
	require.NoError(t, err)
	require.Equal(t, "success", run.Status)
	requireNothingDerivedLeaks(t, "workflow run", run)
	for _, step := range run.Steps {
		if step.AgentID == f.own.String() {
			require.Equal(t, "192.0.2.10", step.Output["origin"])
			require.False(t, step.OutputRedacted)
		} else {
			require.NotContains(t, step.Output, "origin")
			require.True(t, step.OutputRedacted)
		}
	}
}

func TestOwnInputKeepsItsFieldsAfterAForeignStep(t *testing.T) {
	f := setupDerivedFixture(t)
	created, err := f.svc.CreateWorkflow(context.Background(), f.buyer, &workflow.CreateWorkflowRequest{
		Name: "Own input", Nodes: []workflow.WorkflowNodeRequest{{Key: "first", AgentID: f.foreign}, {Key: "second", AgentID: f.own}},
	})
	require.NoError(t, err)
	run, err := f.svc.RunWorkflow(context.Background(), f.buyer, uuid.MustParse(created.ID), &workflow.RunWorkflowRequest{
		Input: map[string]interface{}{"headers": map[string]interface{}{"Authorization": "Bearer callers-own-key"}},
	})
	require.NoError(t, err)
	requireNothingDerivedLeaks(t, "workflow run", run)
	child, err := f.runtime.GetRun(context.Background(), f.buyer, uuid.MustParse(run.Steps[1].RunID))
	require.NoError(t, err)
	requireNothingDerivedLeaks(t, "child run", child)
	for label, input := range map[string]map[string]interface{}{"step": run.Steps[1].Input, "child": child.Input} {
		own, ok := input["workflow_input"].(map[string]interface{})
		require.True(t, ok, label)
		require.Equal(t, map[string]interface{}{"Authorization": "Bearer callers-own-key"}, own["headers"], label)
	}
}
