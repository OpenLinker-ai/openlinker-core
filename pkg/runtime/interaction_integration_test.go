package runtime_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/credential"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/interaction"
	"github.com/OpenLinker-ai/openlinker-core/pkg/mcpbinding"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtimepki"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"
)

type interactionFixture struct {
	*presenceHarness
	svc                         *runtime.Service
	leases                      *runtime.RuntimeLeaseService
	sessions                    *runtime.RuntimeSessionService
	signer                      *runtime.RuntimeInvocationSigner
	wake                        *runtime.RuntimeWakeHub
	principal                   runtime.RuntimeSessionPrincipal
	authenticated               runtime.AuthenticatedRuntimePrincipal
	owner, caller, other, agent uuid.UUID
	token                       string
	policyPath                  string
	offer                       *runtime.RunAssignedPayload
}

func newInteractionFixture(t *testing.T, optional ...string) *interactionFixture {
	t.Helper()
	return newInteractionLeaseFixture(t, runtime.DefaultRuntimeLeaseConfig(), optional...)
}

func newInteractionLeaseFixture(t *testing.T, config runtime.RuntimeLeaseConfig, optional ...string) *interactionFixture {
	t.Helper()
	pool := setupTestDB(t)
	prepareInteractionMode(t, pool)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	owner := insertCreator(t, pool)
	agent := insertPresenceAgent(t, pool, owner, "public")
	f := &interactionFixture{
		presenceHarness: &presenceHarness{t: t, pool: pool, echo: echo.New(), cfg: newTestConfig()},
		owner:           owner, caller: insertRuntimeUser(t, pool), other: insertRuntimeUser(t, pool), agent: agent.id,
		policyPath: "/api/v1/creator/agents/" + agent.id.String() + "/interaction-policy",
	}
	f.echo.HTTPErrorHandler = func(err error, c echo.Context) { _ = httpx.SendError(c, err) }
	var prefix string
	var err error
	f.token, prefix, err = credential.GenerateAgentToken()
	require.NoError(t, err)
	tokenID, nodeID, sessionID, coreID := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	_, err = pool.Exec(ctx, `INSERT INTO agent_tokens(id,agent_id,creator_user_id,name,prefix,token_hash,scopes,status,redeemed_at)
VALUES ($1,$2,$3,'test-interaction',$4,$5,ARRAY['agent:pull','agent:call'],'active_runtime',clock_timestamp())`, tokenID, agent.id, owner, prefix, credential.FastTokenHash(f.token))
	require.NoError(t, err)
	binder := runtimepki.NewBindingVerifier(pool)
	device, err := binder.ResolveTokenOnlyRuntimeDeviceIdentity(ctx, tokenID, nodeID)
	require.NoError(t, err)
	f.authenticated = runtime.AuthenticatedRuntimePrincipal{AgentID: agent.id, CredentialID: tokenID, Device: device}
	features := append(runtime.RuntimeRequiredFeatures(), optional...)
	sort.Strings(features)
	f.svc = runtime.NewService(pool, f.cfg)
	f.svc.ConfigureCoreRuntime(coreID)
	f.sessions = runtime.NewRuntimeSessionService(pool, coreID)
	_, err = f.sessions.CreateOrAttachSession(ctx, f.authenticated, runtime.RuntimeSessionRequest{
		RuntimeSessionIdentity: runtime.RuntimeSessionIdentity{RuntimeSessionID: sessionID, NodeID: nodeID, AgentID: agent.id, WorkerID: "interaction-worker", SessionEpoch: 1},
		NodeVersion:            "test-p3", ProtocolVersion: runtime.RuntimeProtocolVersion, RuntimeContractID: runtime.RuntimeContractID, RuntimeContractDigest: runtime.RuntimeContractDigest,
		Features: features, Capacity: 8, Transport: runtime.RuntimeTransportLongPoll,
	})
	require.NoError(t, err)
	f.principal, err = f.sessions.ResolveSessionPrincipal(ctx, f.authenticated, sessionID)
	require.NoError(t, err)
	f.signer, err = runtime.NewRuntimeInvocationSigner(strings.Repeat("interaction-test-", 3))
	require.NoError(t, err)
	f.leases = runtime.NewRuntimeLeaseService(pool, coreID, f.signer, config)
	f.wake = runtime.NewRuntimeWakeHub()
	handler := runtime.NewHandler(f.svc, f.cfg)
	handler.SetRuntimeDependencies(runtime.RuntimeHTTPDependencies{
		TokenValidator: f.svc, PrincipalBinder: binder, TokenOnlyTransport: true, Sessions: f.sessions, Leases: f.leases, CoreInstanceID: coreID,
		EventProjector: f.svc, Finalizer: runtime.NewResultFinalizer(pool, nil, nil), Resume: runtime.NewRuntimeResumeService(pool, coreID, 0), WakeHub: f.wake,
		Cancellations: runtime.NewRuntimeCancellationCoordinator(pool), Delegation: runtime.NewRuntimeDelegationService(pool, f.svc, f.signer),
	})
	api := f.echo.Group("/api/v1")
	jwt := auth.JWTMiddlewareWithUserStatus(presenceJWTSecret, auth.NewDBUserStatusChecker(pool))
	handler.RegisterProtected(api, jwt, jwt)
	handler.RegisterInteractions(ctx, api, jwt)
	handler.RegisterAgentRuntime(api)
	return f
}

func (f *interactionFixture) web(actor uuid.UUID, method, path string, body any, code int) map[string]any {
	f.t.Helper()
	rec := f.do(presenceCall{method: method, path: path, body: body, token: presenceJWT(f.t, actor)})
	require.Equal(f.t, code, rec.Code, rec.Body.String())
	if code == 200 {
		require.Equal(f.t, "private, no-store", rec.Header().Get("Cache-Control"))
	}
	return decodePresenceObject(f.t, rec.Body.Bytes())
}

func interactionSettings(question bool, bound, sandbox, decider string) map[string]any {
	rule := map[string]any{"question": question, "bound_mcp": bound, "sandbox_tool": sandbox, "sandbox_approver": decider}
	return map[string]any{"version": 0, "enabled": true, "owner": rule, "invited": rule, "public": rule}
}

func (f *interactionFixture) enable(question bool, bound, sandbox, decider string) {
	f.t.Helper()
	response := f.web(f.owner, "PUT", f.policyPath, interactionSettings(question, bound, sandbox, decider), 200)
	require.EqualValues(f.t, 1, response["version"])
}

func (f *interactionFixture) start(async bool) {
	f.t.Helper()
	ctx := context.Background()
	path := "/api/v1/runs"
	if !async {
		path = "/api/v1/run"
	}
	body := map[string]any{"agent_id": f.agent.String(), "input": map[string]any{"question": "fake", "user_id": f.other.String()},
		"metadata": map[string]any{"_openlinker_interaction": map[string]any{"can_wait": true, "version": 999}, "async": true, "policy_version": 999}}
	rec := f.do(presenceCall{method: "POST", path: path, token: presenceJWT(f.t, f.caller), body: body, headers: map[string]string{"Idempotency-Key": uuid.NewString()}})
	require.Contains(f.t, []int{200, 201, 202}, rec.Code, rec.Body.String())
	run := decodePresenceObject(f.t, rec.Body.Bytes())
	var err error
	f.offer, err = f.leases.ClaimOffer(ctx, f.principal)
	require.NoError(f.t, err)
	require.NotNil(f.t, f.offer)
	require.Equal(f.t, run["run_id"], f.offer.AttemptIdentity.RunID.String())
	again, err := f.leases.ClaimOffer(ctx, f.principal)
	require.NoError(f.t, err)
	require.Equal(f.t, f.offer, again)
	_, err = f.leases.AckAssignment(ctx, f.principal, runtime.RunAssignmentAckPayload{AttemptIdentity: f.offer.AttemptIdentity})
	require.NoError(f.t, err)
}

func (f *interactionFixture) wire(body map[string]any, code int) map[string]any {
	f.t.Helper()
	rec := f.do(presenceCall{method: "POST", path: "/api/v1/agent-runtime/runs/" + f.offer.AttemptIdentity.RunID.String() + "/interactions", token: f.token, body: body,
		headers: map[string]string{runtime.RuntimeNodeIDHeader: f.principal.NodeID.String(), runtime.RuntimeAttachmentIDHeader: f.principal.AttachmentID.String()}})
	require.Equal(f.t, code, rec.Code, rec.Body.String())
	return decodePresenceObject(f.t, rec.Body.Bytes())
}

func (f *interactionFixture) submit(request map[string]any) map[string]any {
	return map[string]any{"action": "submit", "attempt_identity": f.offer.AttemptIdentity, "request_id": uuid.NewString(), "policy_version": 1, "remaining_ms": 60000, "request": request}
}

func interactionPoll(body, response map[string]any, action string) map[string]any {
	return map[string]any{"action": action, "attempt_identity": body["attempt_identity"], "request_id": body["request_id"], "policy_version": 1, "args_binding": response["args_binding"]}
}

func interactionQuestion() map[string]any {
	return map[string]any{"kind": "question", "tool": "ask_user", "environment": "sandbox", "prompt": "private question sentinel"}
}

func (f *interactionFixture) pending(actor uuid.UUID) []any {
	f.t.Helper()
	return f.web(actor, "GET", "/api/v1/interactions", nil, 200)["items"].([]any)
}

func (f *interactionFixture) status() string {
	f.t.Helper()
	items := f.web(f.caller, "GET", "/api/v1/runs/"+f.offer.AttemptIdentity.RunID.String()+"/interactions", nil, 200)["items"].([]any)
	require.NotEmpty(f.t, items)
	raw, err := json.Marshal(items)
	require.NoError(f.t, err)
	for _, secret := range []string{"sentinel", "args_binding", "credential_owner", "arguments", "prompt", "answered_by"} {
		require.NotContains(f.t, string(raw), secret)
	}
	return items[0].(map[string]any)["status"].(string)
}

func TestInteractionQuestionsThroughConfirmedAssignment(t *testing.T) {
	f := newInteractionFixture(t, interaction.Feature, interaction.QuestionFeature)
	f.web(f.caller, "GET", f.policyPath, nil, 404)
	f.web(f.owner, "PUT", f.policyPath, interactionSettings(true, "ask", "fixed", "owner"), 409)
	f.enable(true, "fixed", "fixed", "owner")
	f.web(f.owner, "PUT", f.policyPath, interactionSettings(true, "fixed", "fixed", "owner"), 409)
	f.start(true)
	body := f.submit(interactionQuestion())
	untrusted := f.submit(interactionQuestion())
	untrusted["credential_owner"] = f.other
	f.wire(untrusted, 400)
	untrusted = f.submit(interactionQuestion())
	untrusted["remaining_ms"] = 1
	f.wire(untrusted, 409)
	untrusted = f.submit(interactionQuestion())
	untrusted["policy_version"] = 3
	f.wire(untrusted, 409)
	untrusted = f.submit(interactionQuestion())
	id := f.offer.AttemptIdentity
	id.FencingToken++
	untrusted["attempt_identity"] = id
	f.wire(untrusted, 409)
	require.Empty(t, f.pending(f.caller))
	submitted := f.wire(body, 200)
	require.Equal(t, "pending", submitted["status"])
	require.Len(t, submitted["args_binding"], 64)
	firstDeadline, err := time.Parse(time.RFC3339Nano, submitted["deadline"].(string))
	require.NoError(t, err)
	require.True(t, firstDeadline.Before(time.Now().Add(60*time.Second)))
	body["remaining_ms"] = 90000
	require.Equal(t, submitted["deadline"], f.wire(body, 200)["deadline"])
	body["remaining_ms"] = 30000
	retry := f.wire(body, 200)
	require.Equal(t, submitted["args_binding"], retry["args_binding"])
	require.NotEqual(t, submitted["deadline"], retry["deadline"])
	require.Empty(t, f.pending(f.owner))
	require.Empty(t, f.pending(f.other))
	require.Equal(t, 401, f.get("/api/v1/interactions", uuid.Nil).Code)
	items := f.pending(f.caller)
	require.Len(t, items, 1)
	item := items[0].(map[string]any)
	require.Equal(t, "private question sentinel", item["prompt"])
	path := "/api/v1/interactions/" + item["id"].(string)
	f.web(f.owner, "GET", path, nil, 404)
	f.web(f.caller, "GET", path, nil, 200)
	f.web(f.caller, "POST", path+"/answer", map[string]any{"decision": "approve", "args_binding": submitted["args_binding"], "policy_version": 1}, 400)
	answer := map[string]any{"decision": "answer", "args_binding": strings.Repeat("a", 64), "policy_version": 1, "answer": "private answer sentinel"}
	f.web(f.caller, "POST", path+"/answer", answer, 409)
	answer["args_binding"] = submitted["args_binding"]
	f.web(f.other, "POST", path+"/answer", answer, 404)
	require.Equal(t, "pending", f.status())
	wait := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		wait <- f.do(presenceCall{method: "POST", path: "/api/v1/agent-runtime/runs/" + f.offer.AttemptIdentity.RunID.String() + "/interactions", token: f.token, body: interactionPoll(body, submitted, "wait"),
			headers: map[string]string{runtime.RuntimeNodeIDHeader: f.principal.NodeID.String(), runtime.RuntimeAttachmentIDHeader: f.principal.AttachmentID.String()}})
	}()
	require.Equal(t, "answered", f.web(f.caller, "POST", path+"/answer", answer, 200)["status"])
	f.web(f.caller, "POST", path+"/answer", answer, 409)
	require.Empty(t, f.pending(f.caller))
	rec := <-wait
	require.Equal(t, 200, rec.Code, rec.Body.String())
	require.Equal(t, "private answer sentinel", decodePresenceObject(t, rec.Body.Bytes())["answer"])
	require.Equal(t, "answered", f.status())
	ack := interactionPoll(body, submitted, "ack")
	ack["args_binding"] = strings.Repeat("0", 64)
	f.wire(ack, 409)
	ack["args_binding"] = submitted["args_binding"]
	require.Equal(t, "delivered", f.wire(ack, 200)["status"])
	require.Equal(t, "delivered", f.wire(ack, 200)["status"])
	require.Equal(t, "delivered", f.status())
	var raw string
	var n int
	require.NoError(t, f.pool.QueryRow(context.Background(), `SELECT count(*) FILTER (WHERE event_type='run.interaction.waiting'),jsonb_agg(payload)::text FROM run_events WHERE run_id=$1`, id.RunID).Scan(&n, &raw))
	require.Equal(t, 1, n)
	require.NotContains(t, raw, "sentinel")
	require.NoError(t, f.pool.QueryRow(context.Background(), `SELECT COALESCE(jsonb_agg(payload)::text,'') FROM notifications`).Scan(&raw))
	require.NotContains(t, raw, "sentinel")
}

func TestInteractionRefusesUnsupportedModesAndIdentity(t *testing.T) {
	t.Run("legacy", func(t *testing.T) {
		f := newInteractionFixture(t)
		f.web(f.owner, "PUT", f.policyPath, interactionSettings(true, "fixed", "fixed", "owner"), 409)
		f.start(true)
		require.NotContains(t, f.offer.Metadata, "_openlinker_interaction")
		f.wire(f.submit(interactionQuestion()), 409)
	})
	t.Run("fixed", func(t *testing.T) {
		f := newInteractionFixture(t, interaction.Feature, interaction.QuestionFeature)
		f.start(true)
		require.Equal(t, "fixed", f.offer.Metadata["_openlinker_interaction"].(map[string]any)["mode"])
		f.wire(f.submit(interactionQuestion()), 409)
	})
	t.Run("sync", func(t *testing.T) {
		f := newInteractionFixture(t, interaction.Feature, interaction.QuestionFeature)
		f.enable(true, "fixed", "fixed", "owner")
		f.start(false)
		f.wire(f.submit(interactionQuestion()), 409)
		require.Empty(t, f.pending(f.caller))
	})
	t.Run("different body", func(t *testing.T) {
		f := newInteractionFixture(t, interaction.Feature, interaction.QuestionFeature)
		f.enable(true, "fixed", "fixed", "owner")
		f.start(true)
		msg := f.submit(interactionQuestion())
		f.wire(msg, 200)
		msg["request"].(map[string]any)["prompt"] = "other"
		f.wire(msg, 409)
		require.Equal(t, "aborted", f.status())
		require.Empty(t, f.pending(f.caller))
	})
}

func TestInteractionExpiryConflictAndRevocation(t *testing.T) {
	for _, mode := range []string{"cancel", "policy", "user", "timeout", "abandon", "cancel_pending"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			f := newInteractionFixture(t, interaction.Feature, interaction.QuestionFeature)
			f.enable(true, "fixed", "fixed", "owner")
			f.start(true)
			body := f.submit(interactionQuestion())
			if mode == "timeout" {
				body["remaining_ms"] = 1600
			}
			reply := f.wire(body, 200)
			item := f.pending(f.caller)[0].(map[string]any)
			if mode != "cancel_pending" {
				f.web(f.caller, "POST", "/api/v1/interactions/"+item["id"].(string)+"/answer", map[string]any{"decision": "answer", "answer": "lost answer sentinel", "args_binding": reply["args_binding"], "policy_version": 1}, 200)
			}
			switch mode {
			case "cancel", "cancel_pending":
				_, err := runtime.NewRuntimeCancellationCoordinator(f.pool).CancelOwnedRun(ctx, f.caller, f.offer.AttemptIdentity.RunID, "test")
				require.NoError(t, err)
			case "policy":
				settings := interactionSettings(true, "fixed", "fixed", "owner")
				settings["version"] = 1
				f.web(f.owner, "PUT", f.policyPath, settings, 200)
			case "user":
				_, err := f.pool.Exec(ctx, `UPDATE users SET disabled_at=now() WHERE id=$1`, f.owner)
				require.NoError(t, err)
			case "timeout":
				deadline, err := time.Parse(time.RFC3339Nano, reply["deadline"].(string))
				require.NoError(t, err)
				waitForRuntimeDatabaseDeadline(t, f.pool, deadline)
			case "abandon":
				f.wire(interactionPoll(body, reply, "abandon"), 200)
			}
			resp := f.wire(interactionPoll(body, reply, "ack"), 409)
			require.NotContains(t, resp, "answer")
			var status string
			require.NoError(t, f.pool.QueryRow(ctx, `SELECT status FROM interaction_requests WHERE id=$1`, item["id"]).Scan(&status))
			if mode == "cancel_pending" {
				require.Equal(t, "canceled", status)
			} else {
				require.Equal(t, "ineffective", status)
			}
		})
	}
}

func TestInteractionSandboxConcurrentDecisionAndUnknownExecution(t *testing.T) {
	f := newInteractionFixture(t, interaction.Feature, interaction.SandboxToolFeature)
	f.enable(false, "fixed", "ask", "owner")
	f.start(true)
	body := f.submit(map[string]any{"kind": "approval", "tool": "format", "environment": "sandbox", "arguments": map[string]any{"text": "private arguments sentinel"}})
	submitted := f.wire(body, 200)
	require.Empty(t, f.pending(f.caller))
	item := f.pending(f.owner)[0].(map[string]any)
	require.Equal(t, "private arguments sentinel", item["arguments"].(map[string]any)["text"])
	path := "/api/v1/interactions/" + item["id"].(string) + "/answer"
	request := map[string]any{"decision": "approve", "args_binding": submitted["args_binding"], "policy_version": 1}
	f.web(f.caller, "POST", path, request, 404)
	f.web(f.other, "POST", path, request, 404)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	secondPool, err := pgxpool.New(ctx, f.pool.Config().ConnString())
	require.NoError(t, err)
	defer secondPool.Close()
	second := &presenceHarness{t: t, pool: secondPool, echo: echo.New(), cfg: f.cfg}
	second.echo.HTTPErrorHandler = func(err error, c echo.Context) { _ = httpx.SendError(c, err) }
	handler := runtime.NewHandler(runtime.NewService(secondPool, f.cfg), f.cfg)
	handler.RegisterInteractions(ctx, second.echo.Group("/api/v1"), auth.JWTMiddlewareWithUserStatus(presenceJWTSecret, auth.NewDBUserStatusChecker(secondPool)))
	var wg sync.WaitGroup
	codes := make(chan int, 2)
	for _, h := range []*presenceHarness{f.presenceHarness, second} {
		wg.Go(func() {
			codes <- h.do(presenceCall{method: "POST", path: path, body: request, token: presenceJWT(t, f.owner)}).Code
		})
	}
	wg.Wait()
	require.ElementsMatch(t, []int{200, 409}, []int{<-codes, <-codes})
	require.Equal(t, "approve", f.wire(interactionPoll(body, submitted, "wait"), 200)["decision"])
	f.wire(interactionPoll(body, submitted, "ack"), 200)
	require.Equal(t, "execution_unknown", f.status())
}

func TestInteractionMCPApprovalConsumedWithExactChild(t *testing.T) {
	for _, beforeSend := range []string{"approved", "numbers", "changed_form", "expired", "disabled", "policy", "claimed"} {
		t.Run(beforeSend, func(t *testing.T) {
			testInteractionBoundCall(t, beforeSend)
		})
	}
}

func testInteractionBoundCall(t *testing.T, beforeSend string) {
	t.Helper()
	ctx := context.Background()
	f := newInteractionFixture(t, interaction.Feature, interaction.BoundMCPFeature, mcpbinding.Feature, runtime.RuntimeDelegatedRunReadFeature)
	var hits atomic.Int32
	args := map[string]any{"text": "MCP arguments sentinel"}
	if beforeSend == "numbers" {
		args["numbers"] = []any{json.Number("9007199254740993"), json.Number("-0.00"), json.Number("1.2300e-12")}
	}
	if beforeSend == "changed_form" {
		args["n"] = json.Number("12.00e+1")
	}
	wantJSON, err := json.Marshal(args)
	require.NoError(t, err)
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.Header.Get("Authorization") != "Bearer test-mcp-secret" {
			w.WriteHeader(403)
			return
		}
		var payload struct {
			Params struct {
				Arguments map[string]any `json:"arguments"`
				Metadata  map[string]any `json:"_meta"`
			} `json:"params"`
		}
		dec := json.NewDecoder(r.Body)
		dec.UseNumber()
		decodeErr := dec.Decode(&payload)
		gotJSON, encodeErr := json.Marshal(payload.Params.Arguments)
		if decodeErr != nil || encodeErr != nil || !bytes.Equal(gotJSON, wantJSON) || payload.Params.Metadata["a2a"] == nil {
			t.Error("MCP outbound arguments differ from approved content or lack transport metadata")
			w.WriteHeader(400)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","result":{"structuredContent":{"ok":true}}}`))
	}))
	defer endpoint.Close()
	target := insertAgent(t, f.pool, f.owner, endpoint.URL, 0, "approved")
	_, err = f.pool.Exec(ctx, `UPDATE agents SET connection_mode='mcp_server',mcp_tool_name='lookup',visibility='private',endpoint_auth_header='Bearer test-mcp-secret' WHERE id=$1`, target)
	require.NoError(t, err)
	mcpbinding.NewHandler(f.pool, f.cfg.EffectiveRuntimeMasterSecret()).Register(f.echo.Group("/api/v1"), auth.JWTMiddlewareWithUserStatus(presenceJWTSecret, auth.NewDBUserStatusChecker(f.pool)))
	path := "/api/v1/creator/agents/" + f.agent.String() + "/mcp-bindings/"
	preview := f.web(f.owner, "GET", path+"candidates/"+target.String(), nil, 200)
	tool := f.web(f.owner, "PUT", path+target.String(), map[string]any{"acknowledge_tool_access": true, "expected_binding_id": "", "expected_tool_digest": preview["digest"]}, 200)
	f.enable(false, "ask", "fixed", "owner")
	f.start(true)
	request := map[string]any{"kind": "approval", "tool": tool["name"], "environment": "owner_credentials", "arguments": args, "target_agent_id": target, "binding_id": tool["binding_id"], "binding_digest": tool["digest"], "call_key": "bounded-mcp"}
	msg := f.submit(request)
	reply := f.wire(msg, 200)
	require.Empty(t, f.pending(f.caller))
	items := f.pending(f.owner)
	require.Len(t, items, 1)
	detail := items[0].(map[string]any)
	require.Equal(t, f.owner.String(), detail["credential_owner"])
	raw, err := json.Marshal(detail)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "test-mcp-secret")
	require.NotContains(t, string(raw), endpoint.URL)
	service := runtime.NewRuntimeDelegationService(f.pool, f.svc, f.signer)
	invoke := func(key string, input map[string]any) (runtime.RunSummary, error) {
		meta := map[string]any{mcpbinding.CallMetadataKey: map[string]any{"binding_id": tool["binding_id"], "digest": tool["digest"]}}
		body, e := json.Marshal(runtime.CallAgentRequest{TargetAgentID: target, Input: input, Metadata: meta})
		require.NoError(t, e)
		proofRequest := runtime.RuntimeInvocationProofRequest{Method: "POST", Path: "/api/v1/agent-runtime/call-agent", IdempotencyKey: key, Context: f.offer.NodeEnvelope, Body: body}
		proof, e := runtime.BuildRuntimeInvocationProof(f.offer.AgentInvocationToken, proofRequest)
		require.NoError(t, e)
		return service.CallAgent(ctx, runtime.RuntimeDelegationAuthorization{Device: f.authenticated.Device, InvocationContext: f.offer.NodeEnvelope, InvocationToken: f.offer.AgentInvocationToken, InvocationProof: proof, IdempotencyKey: key, ProofRequest: proofRequest})
	}
	_, err = invoke("bounded-mcp", args)
	require.Error(t, err)
	answerPath := "/api/v1/interactions/" + detail["id"].(string) + "/answer"
	decision := map[string]any{"decision": "approve", "args_binding": reply["args_binding"], "policy_version": 1}
	f.web(f.caller, "POST", answerPath, decision, 404)
	f.web(f.owner, "POST", answerPath, decision, 200)
	_, err = invoke("bounded-mcp", args)
	require.Error(t, err)
	f.wire(interactionPoll(msg, reply, "wait"), 200)
	f.wire(interactionPoll(msg, reply, "ack"), 200)
	_, err = invoke("different-key", args)
	require.Error(t, err)
	_, err = invoke("bounded-mcp", map[string]any{"text": "changed"})
	require.Error(t, err)
	require.Zero(t, hits.Load())
	if beforeSend == "changed_form" {
		for _, alias := range []string{"120", "120.0", "1.200e2"} {
			_, err = invoke("bounded-mcp", map[string]any{"text": args["text"], "n": json.Number(alias)})
			require.Error(t, err)
			require.Zero(t, hits.Load())
		}
	}
	allowSend := beforeSend == "approved" || beforeSend == "numbers" || beforeSend == "changed_form"
	if !allowSend {
		change := map[string]string{
			"expired":  "UPDATE interaction_requests SET deadline=clock_timestamp()-interval '1 second' WHERE child_run_id=NEW.run_id",
			"disabled": "UPDATE work_mode SET extensions=jsonb_build_object('interactions','disabled') WHERE singleton",
			"policy":   "UPDATE interaction_policies SET version=version+1 WHERE agent_id=(SELECT agent_id FROM runs WHERE id=NEW.parent_run_id)",
			"claimed":  "UPDATE interaction_requests SET closed_reason='dispatch_claimed' WHERE child_run_id=NEW.run_id",
		}[beforeSend]
		_, err = f.pool.Exec(ctx, `CREATE FUNCTION interaction_test_change_before_dispatch() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN `+change+`; RETURN NULL; END $$;
CREATE TRIGGER interaction_test_change_before_dispatch AFTER INSERT ON run_mcp_tool_calls
FOR EACH ROW EXECUTE FUNCTION interaction_test_change_before_dispatch()`)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := f.pool.Exec(ctx, `DROP TRIGGER interaction_test_change_before_dispatch ON run_mcp_tool_calls;
DROP FUNCTION interaction_test_change_before_dispatch()`)
			require.NoError(t, err)
		})
	}
	child, err := invoke("bounded-mcp", args)
	require.NoError(t, err)
	if !allowSend {
		var status string
		require.Eventually(t, func() bool {
			return f.pool.QueryRow(ctx, "SELECT status FROM runs WHERE id=$1", child.RunID).Scan(&status) == nil && status != "running"
		}, 3*time.Second, 20*time.Millisecond)
		require.Zero(t, hits.Load())
		require.Equal(t, "failed", status)
		return
	}
	require.Eventually(t, func() bool { return hits.Load() == 1 }, 3*time.Second, 20*time.Millisecond)
	var reason string
	require.NoError(t, f.pool.QueryRow(ctx, "SELECT COALESCE(closed_reason,'') FROM interaction_requests WHERE child_run_id=$1", child.RunID).Scan(&reason))
	require.Equal(t, "dispatch_claimed", reason)
	replay, err := invoke("bounded-mcp", args)
	require.NoError(t, err)
	require.Equal(t, child.RunID, replay.RunID)
	if beforeSend == "changed_form" {
		_, err = invoke("bounded-mcp", map[string]any{"text": args["text"], "n": json.Number("120")})
		require.Error(t, err)
	}
	require.Equal(t, "started", f.status())
	require.EqualValues(t, 1, hits.Load())
	receiptPath := "/api/v1/interactions/" + detail["id"].(string) + "/receipt"
	receipt := f.web(f.owner, "GET", receiptPath, nil, 200)
	aprVerifyReceipt(t, receipt, detail["id"].(string), "approval", "approve", "delivered", "started")
	f.web(f.caller, "GET", receiptPath, nil, 404)
	request["call_key"] = "rotated"
	msg = f.submit(request)
	reply = f.wire(msg, 200)
	detail = f.pending(f.owner)[0].(map[string]any)
	decision["args_binding"] = reply["args_binding"]
	f.web(f.owner, "POST", "/api/v1/interactions/"+detail["id"].(string)+"/answer", decision, 200)
	f.wire(interactionPoll(msg, reply, "ack"), 200)
	_, err = f.pool.Exec(ctx, `UPDATE agents SET endpoint_auth_header='Bearer changed' WHERE id=$1`, target)
	require.NoError(t, err)
	_, err = invoke("rotated", args)
	require.Error(t, err)
	f.web(f.owner, "GET", receiptPath, nil, 404)
	require.EqualValues(t, 1, hits.Load())
}

func TestInteractionStrictInputAndAuth(t *testing.T) {
	f := newInteractionFixture(t, interaction.Feature, interaction.QuestionFeature)
	for _, raw := range []string{`{"enabled":true,"enabled":false}`, `{"uid":"x"}`, `{}` + `{}`, strings.Repeat(" ", 70000) + `{}`} {
		req := httptest.NewRequest("PUT", f.policyPath, bytes.NewBufferString(raw))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+presenceJWT(t, f.owner))
		rec := httptest.NewRecorder()
		f.echo.ServeHTTP(rec, req)
		require.Equal(t, 400, rec.Code, rec.Body.String())
	}
}

func TestInteractionDecisionsRecheckLiveAuthority(t *testing.T) {
	for _, mode := range []string{"deny", "lost_lease", "lost_token", "slot", "identity", "under_lock", "policy_version"} {
		t.Run(mode, func(t *testing.T) {
			config := runtime.DefaultRuntimeLeaseConfig()
			if mode == "lost_lease" {
				config.LeaseTTL = time.Second
			}
			f := newInteractionLeaseFixture(t, config, interaction.Feature, interaction.QuestionFeature)
			f.enable(true, "fixed", "fixed", "owner")
			f.start(true)
			ctx := context.Background()
			id := f.offer.AttemptIdentity
			msg := f.submit(interactionQuestion())
			if mode == "under_lock" {
				msg["remaining_ms"] = 1400
			}
			reply := f.wire(msg, 200)
			item := f.pending(f.caller)[0].(map[string]any)
			path := "/api/v1/interactions/" + item["id"].(string)
			answer := map[string]any{"decision": "deny", "args_binding": reply["args_binding"], "policy_version": 1}
			switch mode {
			case "deny":
				f.web(f.caller, "POST", path+"/answer", answer, 200)
				got := f.wire(interactionPoll(msg, reply, "ack"), 200)
				require.Equal(t, "deny", got["decision"])
				require.NotContains(t, got, "answer")
				require.Equal(t, "delivered", f.status())
				return
			case "identity":
				forged := id
				forged.LeaseID = uuid.New()
				bad := interactionPoll(msg, reply, "wait")
				bad["attempt_identity"] = forged
				f.wire(bad, 409)
				require.Equal(t, "pending", f.status())
				return
			case "policy_version":
				answer["policy_version"] = 2
				f.web(f.caller, "POST", path+"/answer", answer, 409)
				require.Equal(t, "pending", f.status())
				return
			case "lost_lease":
				var expiry time.Time
				require.NoError(t, f.pool.QueryRow(ctx, `SELECT lease_expires_at FROM runs WHERE id=$1`, id.RunID).Scan(&expiry))
				waitForRuntimeDatabaseDeadline(t, f.pool, expiry)
			case "lost_token":
				var expiry time.Time
				require.NoError(t, f.pool.QueryRow(ctx, `UPDATE agent_tokens SET expires_at=clock_timestamp()+interval '250 milliseconds' WHERE id=$1 RETURNING expires_at`, f.principal.CredentialID).Scan(&expiry))
				waitForRuntimeDatabaseDeadline(t, f.pool, expiry)
			case "slot":
				var occupied bool
				require.NoError(t, f.pool.QueryRow(ctx, `SELECT s.inflight>0 AND n.inflight>0 AND a.slot_released_at IS NULL FROM run_attempts a JOIN runtime_sessions s USING(runtime_session_id) JOIN runtime_nodes n ON n.node_id=s.node_id WHERE a.id=$1`, id.AttemptID).Scan(&occupied))
				require.True(t, occupied)
				return
			case "under_lock":
				tx, err := f.pool.Begin(ctx)
				require.NoError(t, err)
				defer tx.Rollback(ctx)
				_, err = tx.Exec(ctx, `SELECT id FROM interaction_requests WHERE id=$1 FOR UPDATE`, item["id"])
				require.NoError(t, err)
				deadline, err := time.Parse(time.RFC3339Nano, reply["deadline"].(string))
				require.NoError(t, err)
				done := make(chan int, 1)
				go func() {
					done <- f.do(presenceCall{method: "POST", path: path + "/answer", body: answer, token: presenceJWT(t, f.caller)}).Code
				}()
				require.Eventually(t, func() bool {
					var blocked bool
					err := f.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND $1=ANY(pg_blocking_pids(pid)))`, tx.Conn().PgConn().PID()).Scan(&blocked)
					return err == nil && blocked
				}, 2*time.Second, 10*time.Millisecond)
				waitForRuntimeDatabaseDeadline(t, f.pool, deadline)
				require.NoError(t, tx.Commit(ctx))
				require.Equal(t, 409, <-done)
				require.Equal(t, "expired", f.status())
				return
			}
			require.Empty(t, f.pending(f.caller))
			f.web(f.caller, "GET", path, nil, 404)
			f.web(f.caller, "POST", path+"/answer", answer, 409)
			require.Equal(t, "aborted", f.status())
		})
	}
}

func TestInteractionStandaloneSessionRequiresExplicitPrivateScope(t *testing.T) {
	for _, name := range []string{"ordinary", "trusted"} {
		t.Run(name, func(t *testing.T) {
			f := newInteractionFixture(t, interaction.Feature, interaction.QuestionFeature)
			f.enable(true, "fixed", "fixed", "owner")
			ctx := context.Background()
			if name == "trusted" {
				ctx = runtime.WithInteractionWait(ctx)
			}
			started, err := f.svc.StartRun(ctx, f.caller, &runtime.RunRequest{
				AgentID: f.agent.String(), Input: map[string]any{"text": "standalone"}, CreationProtocol: "session", CreationMethod: "session.send", IdempotencyKey: uuid.NewString(),
			}, "web")
			require.NoError(t, err)
			f.offer, err = f.leases.ClaimOffer(ctx, f.principal)
			require.NoError(t, err)
			require.NotNil(t, f.offer)
			require.Equal(t, started.RunID, f.offer.AttemptIdentity.RunID.String())
			require.Equal(t, name == "trusted", f.offer.Metadata[interaction.MetadataKey].(map[string]any)["can_wait"])
			_, err = f.leases.AckAssignment(ctx, f.principal, runtime.RunAssignmentAckPayload{AttemptIdentity: f.offer.AttemptIdentity})
			require.NoError(t, err)
			body := f.submit(interactionQuestion())
			if name != "trusted" {
				f.wire(body, 409)
				require.Empty(t, f.pending(f.caller))
				return
			}
			reply := f.wire(body, 200)
			items := f.pending(f.caller)
			require.Len(t, items, 1)
			f.web(f.caller, "POST", "/api/v1/interactions/"+items[0].(map[string]any)["id"].(string)+"/answer", map[string]any{"decision": "answer", "answer": "private", "args_binding": reply["args_binding"], "policy_version": 1}, 200)
			require.Equal(t, "private", f.wire(interactionPoll(body, reply, "wait"), 200)["answer"])
			require.Equal(t, "delivered", f.wire(interactionPoll(body, reply, "ack"), 200)["status"])
		})
	}
}
