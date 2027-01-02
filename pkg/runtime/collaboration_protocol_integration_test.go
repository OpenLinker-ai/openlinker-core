package runtime_test

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"

	"github.com/OpenLinker-ai/openlinker-core/pkg/a2a"
	a2apb "github.com/OpenLinker-ai/openlinker-core/pkg/a2a/pb"
	"github.com/OpenLinker-ai/openlinker-core/pkg/agentgrant"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/OpenLinker-ai/openlinker-core/pkg/usertoken"
)

func (f *collaborationFixture) token(scopes ...string) string {
	f.t.Helper()
	tok, err := f.services.UserToken.Create(context.Background(), f.caller, &usertoken.CreateRequest{Name: "shared token", Scopes: scopes})
	require.NoError(f.t, err)
	return tok.PlaintextToken
}

func TestCollaborationA2ATrustedProtocolAndPrivateReads(t *testing.T) {
	f := newCollaborationFixture(t, setupTestDB(t), presenceAgent{})
	f.enable()
	f.sources()
	before := f.token("agents:read", "agents:run", "shared-agents:run", "runs:read")
	grant := f.activate("caller")
	token := f.token("agents:read", "agents:run", "shared-agents:run", "runs:read")
	missing := f.token("agents:run")
	base := "/api/v1/a2a/agents/" + f.agent.slug
	require.Equal(t, 404, f.get(base+"/.well-known/agent-card.json", uuid.Nil).Code)
	send := func(token, id string) *httptest.ResponseRecorder {
		t.Helper()
		return f.do(presenceCall{method: "POST", path: base, token: token, body: map[string]any{"id": 1, "jsonrpc": "2.0", "method": "SendMessage", "params": map[string]any{
			"message":       map[string]any{"messageId": id, "role": "user", "parts": []any{map[string]any{"text": "synthetic partner message"}}},
			"configuration": map[string]any{"returnImmediately": true},
		}}})
	}
	outsider := insertRuntimeUser(t, f.pool)
	for _, denied := range []string{presenceJWT(t, outsider), before, missing} {
		rec := send(denied, uuid.NewString())
		require.Contains(t, rec.Body.String(), `"error"`, rec.Body.String())
		require.NotContains(t, rec.Body.String(), f.agent.id.String())
	}
	require.Zero(t, f.count("SELECT count(*) FROM runs"))
	_, err := f.services.UserToken.Create(context.Background(), f.caller, &usertoken.CreateRequest{Name: "private-resource", Grants: []usertoken.GrantRequest{
		{Permission: "agents:run", ResourceID: new(f.agent.id.String())},
	}})
	require.Error(t, err)
	narrow, err := f.services.UserToken.Create(context.Background(), f.caller, &usertoken.CreateRequest{Name: "constrained", Grants: []usertoken.GrantRequest{
		{Permission: "agents:run"}, {Permission: "shared-agents:run", ResourceID: new(f.agent.id.String())},
	}})
	require.NoError(t, err)
	ids := make(map[string]string)
	for _, allowed := range []string{presenceJWT(t, f.caller), token, narrow.PlaintextToken} {
		id := uuid.NewString()
		ids[allowed] = id
		first := send(allowed, id)
		require.Equal(t, 200, first.Code, first.Body.String())
		require.NotContains(t, first.Body.String(), `"error"`, first.Body.String())
		require.NotContains(t, send(allowed, id).Body.String(), `"error"`)
	}
	require.Equal(t, 3, f.count("SELECT count(*) FROM run_authorization_basis WHERE grant_id=$1", grant["id"]))
	require.Zero(t, f.count("SELECT count(*) FROM work_run_origins"))
	tasks := f.get(base+"/tasks", f.caller)
	require.Equal(t, 200, tasks.Code, tasks.Body.String())
	var taskID string
	require.NoError(t, f.pool.QueryRow(context.Background(), `SELECT protocol_task_id FROM a2a_context_mappings WHERE agent_id=$1 ORDER BY run_id LIMIT 1`, f.agent.id).Scan(&taskID))
	detail := f.get(base+"/tasks/"+taskID, f.caller)
	require.Equal(t, 200, detail.Code, detail.Body.String())
	require.Equal(t, 404, f.get(base+"/tasks/"+taskID, outsider).Code)
	f.revoke(grant)
	require.Contains(t, send(token, uuid.NewString()).Body.String(), `"error"`)
	for caller, key := range ids {
		retry := send(caller, key)
		require.NotContains(t, retry.Body.String(), `"error"`, retry.Body.String())
		require.Contains(t, send(before, key).Body.String(), `"error"`)
		require.Contains(t, send(missing, key).Body.String(), `"error"`)
		require.Contains(t, send(presenceJWT(t, outsider), key).Body.String(), `"error"`)
	}
	require.Equal(t, 404, f.get(base+"/tasks/"+taskID, f.caller).Code)
	require.Equal(t, 3, f.count("SELECT count(*) FROM runs WHERE status='canceled'"))
}

func TestCollaborationGRPCChecksJWTAndUserTokenSnapshot(t *testing.T) {
	f := newCollaborationFixture(t, setupTestDB(t), presenceAgent{})
	f.enable()
	f.sources()
	before := f.token("agents:run", "shared-agents:run")
	grant := f.activate("caller")
	after := f.token("agents:read", "agents:run", "shared-agents:run", "runs:read")
	authenticator, err := a2a.NewBearerGRPCAuthenticatorWithUserStatus(presenceJWTSecret, f.services.UserToken, f.services.UserStatus)
	require.NoError(t, err)
	server := grpc.NewServer()
	a2apb.RegisterA2AServiceServer(server, a2a.NewGRPCServer(f.services.A2A, f.services.AgentMarket, authenticator))
	listener := bufconn.Listen(2 << 20)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })
	client, err := grpc.NewClient("passthrough:///test", grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	api := a2apb.NewA2AServiceClient(client)
	invoke := func(token string) error {
		ctx, stop := context.WithTimeout(context.Background(), 4*time.Second)
		defer stop()
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
		response, err := api.SendMessage(ctx, &a2apb.SendMessageRequest{Tenant: f.agent.slug, Message: &a2apb.Message{
			MessageId: uuid.NewString(), Role: a2apb.Role_ROLE_USER, Parts: []*a2apb.Part{{Content: &a2apb.Part_Text{Text: "synthetic rpc"}, MediaType: "text/plain"}},
		}, Configuration: &a2apb.SendMessageConfiguration{ReturnImmediately: true}})
		if err != nil {
			return err
		}
		_, err = api.GetTask(ctx, &a2apb.GetTaskRequest{Tenant: f.agent.slug, Id: response.GetTask().GetId()})
		return err
	}
	require.Error(t, invoke(before))
	require.Error(t, invoke(presenceJWT(t, insertRuntimeUser(t, f.pool))))
	require.NoError(t, invoke(presenceJWT(t, f.caller)))
	require.NoError(t, invoke(after))
	require.Zero(t, f.count("SELECT count(*) FROM work_run_origins"))
	f.revoke(grant)
	require.Error(t, invoke(after))
	require.Equal(t, 2, f.count("SELECT count(*) FROM runs WHERE status='canceled'"))
}

func TestCollaborationMCPPlatformScopedAndDirectory(t *testing.T) {
	f := newCollaborationFixture(t, setupTestDB(t), presenceAgent{})
	f.enable()
	f.sources()
	f.exec(`INSERT INTO agent_capabilities(agent_id,input_schema,output_schema) VALUES ($1,
        '{"type":"object","properties":{"text":{"type":"string","description":"PARTNER-SCHEMA"}}}'::jsonb,
        '{"type":"object"}'::jsonb)`, f.agent.id)
	early := f.token("agents:read", "agents:run", "shared-agents:run")
	grant := f.activate("caller")
	run := f.token("agents:run", "shared-agents:run")
	readOnly := f.token("agents:read")
	missing := f.token("agents:run")
	narrow, err := f.services.UserToken.Create(context.Background(), f.caller, &usertoken.CreateRequest{Name: "specific", Grants: []usertoken.GrantRequest{
		{Permission: "agents:run"}, {Permission: "shared-agents:run", ResourceID: new(f.agent.id.String())},
	}})
	require.NoError(t, err)
	scoped := "/api/v1/mcp/agents/" + f.agent.id.String()
	rpc := func(token, path, method string, arguments map[string]any) *httptest.ResponseRecorder {
		t.Helper()
		return f.do(presenceCall{method: "POST", path: path, token: token, body: map[string]any{
			"jsonrpc": "2.0", "id": 1, "method": method, "params": map[string]any{"name": "start_agent_run", "arguments": arguments},
		}})
	}
	for _, denied := range []string{early, missing} {
		rec := rpc(denied, scoped, "tools/list", nil)
		require.Equal(t, 404, rec.Code, rec.Body.String())
		require.NotContains(t, rec.Body.String(), "PARTNER-SCHEMA")
	}
	for _, allowed := range []string{readOnly, run, narrow.PlaintextToken} {
		rec := rpc(allowed, scoped, "tools/list", nil)
		require.Equal(t, 200, rec.Code, rec.Body.String())
		require.Contains(t, rec.Body.String(), "PARTNER-SCHEMA")
	}
	args := map[string]any{"input": map[string]any{"text": "MCP message"}, "idempotency_key": "scoped"}
	for _, path := range []string{scoped, "/api/v1/mcp"} {
		if path != scoped {
			args["agent_id"] = f.agent.id.String()
			args["idempotency_key"] = "general"
		}
		rec := rpc(run, path, "tools/call", args)
		require.Equal(t, 200, rec.Code, rec.Body.String())
		var out mcpRPCResponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &out))
		require.Nil(t, out.Error)
		require.False(t, out.Result.IsError, rec.Body.String())
		require.NotEmpty(t, content(out)["run_id"])
	}
	args["idempotency_key"] = "fallback"
	fallback := f.do(presenceCall{method: "POST", path: "/api/v1/mcp/start_agent_run", token: narrow.PlaintextToken, body: args})
	require.Contains(t, []int{http.StatusAccepted, http.StatusOK}, fallback.Code, fallback.Body.String())
	args["idempotency_key"] = "denied"
	require.NotEqual(t, 200, f.do(presenceCall{method: "POST", path: "/api/v1/mcp/start_agent_run", token: missing, body: args}).Code)
	require.Equal(t, 3, f.count("SELECT count(*) FROM run_authorization_basis WHERE grant_id=$1", grant["id"]))
	require.Zero(t, f.count("SELECT count(*) FROM work_run_origins"))
	require.Error(t, agentgrant.CheckDrain(context.Background(), f.pool, "off"))
	require.NoError(t, agentgrant.CheckDrain(context.Background(), f.pool, "drain"))
	f.revoke(grant)
	require.Equal(t, 404, rpc(run, scoped, "tools/list", nil).Code)
	args["idempotency_key"] = "scoped"
	delete(args, "agent_id")
	for _, denied := range []string{early, missing, readOnly} {
		require.Equal(t, 404, rpc(denied, scoped, "tools/call", args).Code)
	}
	retry := rpc(run, scoped, "tools/call", args)
	require.Equal(t, 200, retry.Code, retry.Body.String())
	var out mcpRPCResponse
	require.NoError(t, json.Unmarshal(retry.Body.Bytes(), &out))
	require.False(t, out.Result.IsError, retry.Body.String())
	require.NotEmpty(t, content(out)["run_id"])
	require.NotContains(t, retry.Body.String(), "PARTNER-SCHEMA")
	args["idempotency_key"] = "new-after-revocation"
	require.Equal(t, 404, rpc(run, scoped, "tools/call", args).Code)
	require.Equal(t, 3, f.count("SELECT count(*) FROM runs"))
	require.NoError(t, agentgrant.CheckDrain(context.Background(), f.pool, "off"))
}

type collaborationProxy struct{ agentID uuid.UUID }

func (p collaborationProxy) AuthenticateAgentRequest(echo.Context) (runtime.AuthenticatedRuntimePrincipal, *runtime.RuntimeTransportError) {
	return runtime.AuthenticatedRuntimePrincipal{AgentID: p.agentID, CredentialID: uuid.New()}, nil
}

func TestCollaborationRuntimeProxyPreservesPrivateBoundary(t *testing.T) {
	f := newCollaborationFixture(t, setupTestDB(t), presenceAgent{})
	f.enable()
	grant := f.activate("caller")
	target := insertPresenceAgent(t, f.pool, f.caller, "private")
	handler := a2a.NewHandler(f.services.A2A)
	handler.RegisterAgentRuntimeProxy(f.echo.Group("/api/v1"), a2a.AgentRuntimeProxyMiddleware(collaborationProxy{target.id}, a2a.NewSQLAgentRuntimeIdentityResolver(f.pool)))
	base := "/api/v1/agent-runtime/a2a-proxy/agents/" + f.agent.slug
	for step := 0; step < 2; step++ {
		rec := f.do(presenceCall{method: "POST", path: base, body: map[string]any{"id": 1, "jsonrpc": "2.0", "method": "SendMessage", "params": map[string]any{
			"message":       map[string]any{"messageId": uuid.NewString(), "role": "user", "parts": []any{map[string]any{"text": "synthetic proxy input"}}},
			"configuration": map[string]any{"returnImmediately": true},
		}}})
		require.NotContains(t, rec.Body.String(), `"error"`, rec.Body.String())
		require.Equal(t, step+1, f.count("SELECT count(*) FROM runs r JOIN run_authorization_basis b ON b.run_id=r.id WHERE r.agent_id=$1 AND r.user_id=$2 AND b.basis='owner'", target.id, f.caller))
		require.Zero(t, f.count("SELECT count(*) FROM runs WHERE agent_id=$1", f.agent.id))
		list := f.do(presenceCall{method: "GET", path: base + "/tasks"})
		require.Equal(t, 404, list.Code, list.Body.String())
		if step == 0 {
			f.revoke(grant)
		}
	}
}
func TestCollaborationTokenInventoryAndSnapshotLimits(t *testing.T) {
	f := newCollaborationFixture(t, setupTestDB(t), presenceAgent{})
	ctx := context.Background()
	service := f.services.UserToken
	off := usertoken.NewService(f.pool)
	for _, scope := range []string{"agent-collaborators:manage", "shared-agents:run"} {
		_, err := off.Create(ctx, f.caller, &usertoken.CreateRequest{Name: "off", Scopes: []string{scope}})
		require.Error(t, err)
	}
	first, err := service.Create(ctx, f.caller, &usertoken.CreateRequest{Name: "prior", Scopes: []string{"agents:read", "agents:run", "shared-agents:run"}})
	require.NoError(t, err)
	f.enable()
	grant := f.activate("manager")
	_, err = service.Update(ctx, f.caller, uuid.MustParse(first.ID), &usertoken.UpdateRequest{Name: new("renamed")})
	require.NoError(t, err)
	require.Zero(t, f.count("SELECT count(*) FROM user_token_collaboration_grants WHERE token_id=$1", first.ID))
	after, err := service.Create(ctx, f.caller, &usertoken.CreateRequest{Name: "current", Scopes: []string{"agents:read", "agents:run", "runs:read", "shared-agents:run"}})
	require.NoError(t, err)
	require.Equal(t, 1, f.count("SELECT count(*) FROM user_token_collaboration_grants WHERE token_id=$1 AND grant_id=$2 AND grant_version=3", after.ID, grant["id"]))
	narrowed := []string{"agents:read", "agents:run"}
	_, err = service.Update(ctx, f.caller, uuid.MustParse(after.ID), &usertoken.UpdateRequest{Scopes: &narrowed})
	require.NoError(t, err)
	require.Equal(t, 1, f.count("SELECT count(*) FROM user_token_collaboration_grants WHERE token_id=$1 AND grant_id=$2 AND grant_version=3", after.ID, grant["id"]))
	call := f.newCall("shrunken")
	call.token = after.PlaintextToken
	require.Equal(t, 403, f.do(call).Code)
	for _, permission := range []string{"agents:read", "runs:read"} {
		only := f.token(permission)
		for _, path := range []string{"/runs", "/alerts"} {
			r := f.do(presenceCall{method: "GET", path: sharedAgents + "/" + f.agent.id.String() + path, token: only})
			require.Equal(t, 404, r.Code)
		}
	}
	other := insertPresenceAgent(t, f.pool, f.owner, "private")
	_, err = service.Create(ctx, f.caller, &usertoken.CreateRequest{Name: "unshared", Grants: []usertoken.GrantRequest{{Permission: "shared-agents:run", ResourceID: new(other.id.String())}}})
	require.Error(t, err)
	f.exec(`WITH seeded AS (
  INSERT INTO agents(creator_id,slug,name,description,endpoint_url,price_per_call_cents,tags,lifecycle_status,visibility,certification_status)
    SELECT $1,'share-limit-'||i,'Limited','synthetic','https://example.test/limit',0,'{}','active','private','unreviewed'
    FROM generate_series(1,255) AS series(i) RETURNING id
 )
 INSERT INTO collaboration_grants(resource_id,owner_id,grantee_id,role,status,version,short_code,applied_at,decided_at,decided_by)
 SELECT id,$1,$2,'caller','active',3,'000100',now(),now(),$1 FROM seeded`, f.owner, f.caller)
	maximum, err := service.Create(ctx, f.caller, &usertoken.CreateRequest{Name: "max", Scopes: []string{"agents:read"}})
	require.NoError(t, err)
	require.Equal(t, 256, f.count("SELECT count(*) FROM user_token_collaboration_grants WHERE token_id=$1", maximum.ID))
	f.exec(`INSERT INTO collaboration_grants(resource_id,owner_id,grantee_id,role,status,version,short_code,applied_at,decided_at,decided_by)
 VALUES ($1,$2,$3,'caller','active',3,'000101',now(),now(),$2)`, other.id, f.owner, f.caller)
	total := f.count("SELECT count(*) FROM user_tokens WHERE user_id=$1", f.caller)
	_, err = service.Create(ctx, f.caller, &usertoken.CreateRequest{Name: "over", Scopes: []string{"agents:read"}})
	require.ErrorContains(t, err, "256")
	require.Equal(t, total, f.count("SELECT count(*) FROM user_tokens WHERE user_id=$1", f.caller))
}
