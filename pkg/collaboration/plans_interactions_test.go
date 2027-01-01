package collaboration

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"sort"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/credential"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/interaction"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtimepki"
)

func TestPlansHTTPInteractionTransitionFollowsEffectiveApprover(t *testing.T) {
	f := plansSetup(t)
	f.cfg.WorkExtensions = "plans:on,rosters:on,interactions:on"
	require.NoError(t, ChangeMode(f.ctx, f.db, f.cfg))
	var epoch int64
	var at time.Time
	var enabled string
	require.NoError(t, f.db.QueryRow(f.ctx, "select mode_epoch,clock_timestamp(),extensions->>'interactions' from work_mode where singleton").Scan(&epoch, &at, &enabled))
	require.Equal(t, "on", enabled)
	require.Equal(t, "on", f.cfg.WorkExtension("interactions"))
	t.Logf("plans_fixture mode_epoch=%d db_time=%s features=%s", epoch, at.UTC().Format(time.RFC3339Nano), f.cfg.WorkExtensions)
	agent := uuid.MustParse(f.agent(f.owner, "public"))
	token, prefix, e := credential.GenerateAgentToken()
	require.NoError(t, e)
	credentialID, node, session, core := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	f.exec(`insert into agent_tokens(id,agent_id,creator_user_id,name,prefix,token_hash,scopes,status,redeemed_at)
		values($1,$2,$3,'plans-approval',$4,$5,ARRAY['agent:pull','agent:call'],'active_runtime',clock_timestamp())`, credentialID, agent, f.owner, prefix, credential.FastTokenHash(token))
	binder := runtimepki.NewBindingVerifier(f.db)
	device, e := binder.ResolveTokenOnlyRuntimeDeviceIdentity(f.ctx, credentialID, node)
	require.NoError(t, e)
	authority := runtime.AuthenticatedRuntimePrincipal{AgentID: agent, CredentialID: credentialID, Device: device}
	features := append(runtime.RuntimeRequiredFeatures(), interaction.Feature, interaction.SandboxToolFeature)
	sort.Strings(features)
	sessions := runtime.NewRuntimeSessionService(f.db, core)
	_, e = sessions.CreateOrAttachSession(f.ctx, authority, runtime.RuntimeSessionRequest{
		RuntimeSessionIdentity: runtime.RuntimeSessionIdentity{RuntimeSessionID: session, NodeID: node, AgentID: agent, WorkerID: "plans-approval", SessionEpoch: 1},
		NodeVersion:            "plans-fixture", ProtocolVersion: runtime.RuntimeProtocolVersion, RuntimeContractID: runtime.RuntimeContractID, RuntimeContractDigest: runtime.RuntimeContractDigest,
		Features: features, Capacity: 1, Transport: runtime.RuntimeTransportLongPoll,
	})
	require.NoError(t, e)
	principal, e := sessions.ResolveSessionPrincipal(f.ctx, authority, session)
	require.NoError(t, e)
	signer, e := runtime.NewRuntimeInvocationSigner(uuid.NewString())
	require.NoError(t, e)
	leases := runtime.NewRuntimeLeaseService(f.db, core, signer, runtime.DefaultRuntimeLeaseConfig())
	f.runtime.ConfigureCoreRuntime(core)
	client := f.replica()
	client.api.HTTPErrorHandler = func(err error, c echo.Context) { _ = httpx.SendError(c, err) }
	roster, _ := f.makeRoster()
	manager := f.invite(f.owner, roster, f.third)
	f.roster(f.third, "roster.accept", roster, manager)
	f.roster(f.owner, "roster.transfer", roster, manager)
	require.Equal(t, "insufficient", client.get("c", "/rosters/"+roster+"/stats")["status"])
	api := client.api.Group("/api/v1")
	jwt := auth.JWTMiddlewareWithUserStatus(f.cfg.JWTSecret, auth.NewDBUserStatusChecker(f.db))
	handler := runtime.NewHandler(f.runtime, f.cfg)
	handler.SetRuntimeDependencies(runtime.RuntimeHTTPDependencies{PrincipalBinder: binder, TokenOnlyTransport: true, Sessions: sessions, Leases: leases, CoreInstanceID: core})
	handler.RegisterProtected(api, jwt, jwt)
	ctx, cancel := context.WithCancel(f.ctx)
	cancel()
	handler.RegisterInteractions(ctx, api, jwt, f.cfg.WorkExtension("interactions"))
	do := func(who, method, path string, body M, statuses ...int) M {
		t.Helper()
		req := httptest.NewRequest(method, "/api/v1"+path, bytes.NewReader(canonical(body)))
		req.Header.Set("Content-Type", "application/json")
		if who == "node" {
			req.Header.Set("Authorization", "Bearer "+token)
			req.Header.Set(runtime.RuntimeNodeIDHeader, node.String())
			req.Header.Set(runtime.RuntimeAttachmentIDHeader, principal.AttachmentID.String())
		} else {
			req.Header.Set("Authorization", "Bearer "+client.tokens[who])
			req.Header.Set("Idempotency-Key", uuid.NewString())
		}
		rec := httptest.NewRecorder()
		client.api.ServeHTTP(rec, req)
		if len(statuses) == 0 {
			statuses = []int{200, 201, 202}
		}
		require.Contains(t, statuses, rec.Code, path)
		var result M
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &result))
		return result
	}
	policy := M{"question": false, "bound_mcp": "fixed", "sandbox_tool": "ask", "sandbox_approver": "owner"}
	do("a", "PUT", "/creator/agents/"+agent.String()+"/interaction-policy", M{"version": 0, "enabled": true, "owner": policy, "invited": policy, "public": policy})
	run := do("b", "POST", "/runs", M{"agent_id": agent.String(), "input": M{"message": "not disclosed"}})
	offer, e := leases.ClaimOffer(f.ctx, principal)
	require.NoError(t, e)
	require.NotNil(t, offer)
	require.Equal(t, run["run_id"], offer.AttemptIdentity.RunID.String())
	_, e = leases.AckAssignment(f.ctx, principal, runtime.RunAssignmentAckPayload{AttemptIdentity: offer.AttemptIdentity})
	require.NoError(t, e)
	reqID := uuid.NewString()
	path := "/agent-runtime/runs/" + str(run, "run_id") + "/interactions"
	approval := do("node", "POST", path, M{"action": "submit", "attempt_identity": offer.AttemptIdentity, "policy_version": 1, "request_id": reqID, "remaining_ms": 60000,
		"request": M{"kind": "approval", "tool": "scoped_tool", "environment": "sandbox", "arguments": M{"value": "sealed"}}})
	require.Equal(t, "pending", approval["status"])
	ref := f.value("select id::text from interaction_requests where request_id=$1", reqID)
	check := func(who, status string) {
		t.Helper()
		found := false
		for _, raw := range list(client.get(who, "/my/transition"), "items") {
			row := raw.(M)
			if row["category"] != "interaction" {
				continue
			}
			require.False(t, found)
			found = true
			require.True(t, exact(row, "category", "status", "responsible", "at", "reference"))
			require.Equal(t, status, row["status"])
			require.Equal(t, "agent_owner", row["responsible"])
			require.Equal(t, ref, row["reference"])
		}
		require.Equal(t, status != "", found)
	}
	check("a", "holder_action")
	check("b", "")
	check("c", "")
	answer := M{"args_binding": approval["args_binding"], "decision": "approve", "policy_version": 1}
	do("c", "GET", "/interactions/"+ref, nil, 404)
	do("c", "POST", "/interactions/"+ref+"/answer", answer, 404)
	require.Equal(t, "pending", f.value("SELECT status FROM interaction_requests WHERE id=$1", ref))
	check("a", "holder_action")
	do("a", "POST", "/interactions/"+ref+"/answer", answer, 200)
	t.Log("Y30-c 当前名册管理员不能读取或代答审批，保留原请求给 Agent 所有者")
	check("a", "valid")
	ack := do("node", "POST", path, M{"action": "ack", "attempt_identity": offer.AttemptIdentity, "policy_version": 1, "request_id": reqID, "args_binding": approval["args_binding"]})
	require.Equal(t, "execution_unknown", ack["status"])
	check("a", "needs_check")
	check("b", "")
	check("c", "")
	next := uuid.NewString()
	pending := do("node", "POST", path, M{"action": "submit", "attempt_identity": offer.AttemptIdentity, "policy_version": 1, "request_id": next, "remaining_ms": 60000,
		"request": M{"kind": "approval", "tool": "scoped_tool", "environment": "sandbox", "arguments": M{"value": "second"}}})
	require.Equal(t, "pending", pending["status"])
	disabled := *f.cfg
	disabled.WorkExtensions = "plans:on,rosters:on"
	require.NoError(t, ChangeMode(f.ctx, f.db, &disabled))
	require.Equal(t, "aborted/authority_changed", f.value("select status||'/'||closed_reason from interaction_requests where request_id=$1", next))
	require.Equal(t, "execution_unknown/authority_changed", f.value("select status||'/'||closed_reason from interaction_requests where request_id=$1", reqID))
	check("a", "")
	check("b", "")
	check("c", "")
	require.NoError(t, ChangeMode(f.ctx, f.db, f.cfg))
	require.Equal(t, "aborted", f.value("select status from interaction_requests where request_id=$1", next))
	require.False(t, f.hasTransition(f.owner, "interaction", "holder_action"))
	require.True(t, f.hasTransition(f.owner, "interaction", "needs_check"))
}
