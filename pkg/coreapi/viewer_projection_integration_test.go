package coreapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/a2a"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/externalexecution"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workflow"
)

const (
	projectionSellerToken = "projection-seller-token"
	projectionSourceIP    = "203.0.113.7"
)

func projectionTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	require.NoError(t, err)
	mode := func(next, timestamps string) {
		_, err := pool.Exec(ctx, `UPDATE runtime_cluster_control SET mode = $1, expected_replicas = 1, `+timestamps+`,
			version = version + 1, updated_at = clock_timestamp() WHERE singleton_id = 1`, next)
		require.NoError(t, err)
	}
	_, err = pool.Exec(ctx, `TRUNCATE workflows, runs, agents, users RESTART IDENTITY CASCADE`)
	require.NoError(t, err)
	mode("normal", "reopened_at = clock_timestamp()")
	t.Cleanup(func() {
		_, _ = pool.Exec(ctx, `TRUNCATE workflows, runs, agents, users RESTART IDENTITY CASCADE`)
		mode("hard_maintenance", "hard_maintenance_at = clock_timestamp(), reopened_at = NULL")
		pool.Close()
	})
	return pool
}

func projectionTestUser(t *testing.T, pool *pgxpool.Pool) uuid.UUID {
	t.Helper()
	id := uuid.New()
	_, err := pool.Exec(context.Background(), `
		INSERT INTO users (id, email, password_hash, display_name, is_creator, creator_verified)
		VALUES ($1, $2, 'x', 'projection', TRUE, TRUE)`, id, id.String()+"@projection.test")
	require.NoError(t, err)
	return id
}

func projectionTestAgent(t *testing.T, pool *pgxpool.Pool, creator uuid.UUID, token *string, reply http.HandlerFunc) (uuid.UUID, string) {
	t.Helper()
	server := httptest.NewServer(reply)
	t.Cleanup(server.Close)
	id := uuid.New()
	slug := "projection-" + id.String()[:8]
	ctx := context.Background()
	_, err := pool.Exec(ctx, `
		INSERT INTO agents (id, creator_id, slug, name, description, endpoint_url, endpoint_auth_header,
			price_per_call_cents, tags, lifecycle_status, visibility, certification_status)
		VALUES ($1, $2, $3, 'Projection', 'projection', $4, $5, 0, '{}', 'active', 'public', 'unreviewed')`,
		id, creator, slug, server.URL, token)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `
		INSERT INTO agent_availability_snapshots (agent_id, availability_status, last_successful_run_at, last_checked_at, consecutive_failures)
		VALUES ($1, 'healthy', NOW(), NOW(), 0)`, id)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `
		INSERT INTO agent_capabilities (agent_id, input_schema, output_schema, summary, version, published_at, updated_at)
		VALUES ($1, '{"type":"object"}', '{"type":"object"}', 'projection', 1, NOW(), NOW())`, id)
	require.NoError(t, err)
	return id, slug
}

func projectionReply(t *testing.T, build func(*http.Request, map[string]interface{}) map[string]interface{}) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var request runtime.AgentRequest
		_ = json.NewDecoder(r.Body).Decode(&request)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(build(r, request.Input))
	}
}

func projectionServices(t *testing.T, pool *pgxpool.Pool) *Services {
	t.Helper()
	resetGothGlobals(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return Register(ctx, echo.New(), pool, &config.Config{
		Env: "development", JWTSecret: "test-secret", JWTExpireHours: 24,
		APIURL: "https://api.openlinker.test", FrontendURL: "https://openlinker.test",
		RunTimeoutSeconds: 10, AllowLocalHTTPEndpoints: true, WorkflowNodeTimeoutSeconds: 10,
		WorkflowRunParallelism: 2, WorkflowMaxNodes: 10, WorkflowMaxEdges: 10,
		RuntimePKIMasterSecret: "projection-test-runtime-master-secret",
	}, Options{CoreInstanceID: uuid.New()})
}

func requireProjectionHides(t *testing.T, label string, value interface{}) {
	t.Helper()
	encoded, err := json.Marshal(value)
	require.NoError(t, err)
	require.NotContains(t, string(encoded), projectionSellerToken, label)
	require.NotContains(t, string(encoded), projectionSourceIP, label)
}

func sellerEcho(r *http.Request, _ map[string]interface{}) map[string]interface{} {
	return map[string]interface{}{"output": map[string]interface{}{
		"origin": projectionSourceIP, "marker": "kept",
		"headers": map[string]interface{}{"X-Openlinker-Token": r.Header.Get("X-Openlinker-Token")},
	}}
}

func TestExternalExecutionReadsRawResultWhilePublicReadsAreFiltered(t *testing.T) {
	pool := projectionTestPool(t)
	services := projectionServices(t, pool)
	ctx := context.Background()
	buyer, seller := projectionTestUser(t, pool), projectionTestUser(t, pool)
	token := projectionSellerToken
	agentID, _ := projectionTestAgent(t, pool, seller, &token, projectionReply(t, sellerEcho))
	created, err := services.Workflow.CreateWorkflow(ctx, buyer, &workflow.CreateWorkflowRequest{
		Name: "Projection", Description: "projection", Nodes: []workflow.WorkflowNodeRequest{{Key: "first", AgentID: agentID}},
	})
	require.NoError(t, err)
	principal := &externalexecution.Principal{CallerServiceID: "projection-test", ActorUserID: buyer}

	schema := json.RawMessage(`{"type":"object"}`)
	valid, err := services.ExternalExecution.ValidateTarget(ctx, principal, &externalexecution.TargetValidationRequest{
		TargetType: externalexecution.TargetTypeWorkflow, TargetID: created.ID, InputSchema: schema,
	})
	require.NoError(t, err)
	require.True(t, valid.Executable, valid.UnavailableReason)
	requestID := uuid.NewString()
	_, err = services.ExternalExecution.StartExecution(ctx, principal, &externalexecution.ExecutionRequest{
		ExternalRequestID: requestID, TargetType: externalexecution.TargetTypeWorkflow, TargetID: created.ID, TraceID: "projection-" + requestID,
		Input: map[string]interface{}{"topic": "x"}, ExpectedContractHash: valid.ContractHash, InputSchema: schema,
	})
	require.NoError(t, err)
	ran, err := services.Workflow.ClaimAndRunPendingWorkflow(ctx)
	require.NoError(t, err)
	require.True(t, ran)

	status, err := services.ExternalExecution.GetExecution(ctx, principal, requestID)
	require.NoError(t, err)
	require.Equal(t, projectionSourceIP, status.Output["origin"])
	require.Equal(t, projectionSellerToken, status.Output["headers"].(map[string]interface{})["X-Openlinker-Token"])
	public, err := services.Workflow.GetWorkflowRun(ctx, buyer, uuid.MustParse(status.ExecutionID))
	require.NoError(t, err)
	require.Equal(t, "kept", public.Output["marker"])
	requireProjectionHides(t, "public read", public)
}

func TestUpstreamValuesStayHiddenInA2AContextAndWorkbench(t *testing.T) {
	pool := projectionTestPool(t)
	services := projectionServices(t, pool)
	ctx := context.Background()
	buyer, seller := projectionTestUser(t, pool), projectionTestUser(t, pool)
	token := projectionSellerToken
	upstream, _ := projectionTestAgent(t, pool, seller, &token, projectionReply(t, sellerEcho))
	refusing, slug := projectionTestAgent(t, pool, buyer, nil, projectionReply(t, func(_ *http.Request, input map[string]interface{}) map[string]interface{} {
		return map[string]interface{}{"error": map[string]interface{}{"code": "REFUSED", "message": "refused " + input["context_id"].(string)}}
	}))
	upstreamToken := map[string]interface{}{
		"source": "dependency", "node_key": "first", "path": []interface{}{"headers", "X-Openlinker-Token"},
	}
	created, err := services.Workflow.CreateWorkflow(ctx, buyer, &workflow.CreateWorkflowRequest{
		Name: "Projection", Description: "projection", Nodes: []workflow.WorkflowNodeRequest{
			{Key: "first", AgentID: upstream},
			{Key: "second", AgentID: refusing, Config: map[string]interface{}{"input_mapping": map[string]interface{}{
				"version": "v1", "fields": map[string]interface{}{"context_id": upstreamToken, "a2a_context_id": upstreamToken},
			}}},
		},
	})
	require.NoError(t, err)
	_, err = services.Workflow.RunWorkflow(ctx, buyer, uuid.MustParse(created.ID), &workflow.RunWorkflowRequest{Input: map[string]interface{}{"topic": "x"}})
	require.Error(t, err)
	var childID uuid.UUID
	require.NoError(t, pool.QueryRow(ctx, `SELECT id FROM runs WHERE agent_id = $1`, refusing).Scan(&childID))

	task, err := services.A2A.GetProtocolTask(ctx, buyer, slug, childID.String(), nil)
	require.NoError(t, err)
	requireProjectionHides(t, "A2A task", task)
	tasks, err := services.A2A.ListProtocolTasks(ctx, buyer, slug, &a2a.A2ATaskListParams{})
	require.NoError(t, err)
	require.Len(t, tasks.Tasks, 1)
	requireProjectionHides(t, "A2A task list", tasks)
	probed, err := services.A2A.ListProtocolTasks(ctx, buyer, slug, &a2a.A2ATaskListParams{ContextID: token})
	require.NoError(t, err)
	require.Empty(t, probed.Tasks, "a hidden value must not be confirmed by filtering on it")
	require.Zero(t, probed.TotalSize)
	byRun, err := services.A2A.ListProtocolTasks(ctx, buyer, slug, &a2a.A2ATaskListParams{ContextID: childID.String()})
	require.NoError(t, err)
	require.Len(t, byRun.Tasks, 1)
	require.EqualValues(t, 1, byRun.TotalSize)
	events, _, _, err := services.A2A.ListProtocolTaskEvents(ctx, buyer, slug, childID.String(), 0)
	require.NoError(t, err)
	require.NotEmpty(t, events)
	requireProjectionHides(t, "A2A task events", events)

	workbench, err := services.A2A.GetRuntimeWorkbench(ctx, buyer, refusing)
	require.NoError(t, err)
	require.Len(t, workbench.RecentRuns, 1)
	require.NotNil(t, workbench.RecentRuns[0].ErrorMessage)
	requireProjectionHides(t, "runtime workbench", workbench)
	require.Contains(t, *workbench.RecentRuns[0].ErrorMessage, "refused")
}
