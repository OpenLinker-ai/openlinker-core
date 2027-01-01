package runtime_test

import (
	"context"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/interaction"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func prepareInteractionMode(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	var ready, verified bool
	var ext []byte
	var previous string
	require.NoError(t, pool.QueryRow(ctx, `SELECT ready,verified,extensions,mode FROM work_mode WHERE singleton`).Scan(&ready, &verified, &ext, &previous))
	_, err := pool.Exec(ctx, `UPDATE work_mode SET ready=true,verified=true,extensions='{"interactions":"on"}',mode='off' WHERE singleton`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := pool.Exec(ctx, `UPDATE work_mode SET ready=$1,verified=$2,extensions=$3,mode=$4 WHERE singleton`, ready, verified, ext, previous)
		require.NoError(t, err)
	})
}

func (f *interactionFixture) setAuthority(mode string, verified, ready bool) {
	f.t.Helper()
	_, err := f.pool.Exec(context.Background(), `UPDATE work_mode SET ready=$1,verified=$2,extensions=jsonb_build_object('interactions',$3::text) WHERE singleton`, ready, verified, mode)
	require.NoError(f.t, err)
}

func TestInteractionAuthorityFinishingAllowsExistingOnly(t *testing.T) {
	f := newInteractionFixture(t, interaction.Feature, interaction.QuestionFeature)
	f.enable(true, "fixed", "fixed", "owner")
	f.start(true)
	msg := f.submit(interactionQuestion())
	reply := f.wire(msg, 200)
	f.setAuthority("finishing", true, true)
	f.wire(f.submit(interactionQuestion()), 409)
	require.Equal(t, reply["args_binding"], f.wire(msg, 200)["args_binding"])
	p := f.pending(f.caller)
	require.Len(t, p, 1)
	path := "/api/v1/interactions/" + p[0].(map[string]any)["id"].(string) + "/answer"
	f.web(f.caller, "POST", path, map[string]any{"decision": "deny", "args_binding": reply["args_binding"], "policy_version": 1}, 200)
	require.Equal(t, "deny", f.wire(interactionPoll(msg, reply, "ack"), 200)["decision"])
	next := interactionSettings(true, "fixed", "fixed", "owner")
	next["version"] = 1
	f.web(f.owner, "PUT", f.policyPath, next, 409)
	f.start(true)
	require.Equal(t, false, f.offer.Metadata["_openlinker_interaction"].(map[string]any)["can_wait"])
	next["enabled"] = false
	f.web(f.owner, "PUT", f.policyPath, next, 200)
}

func TestInteractionAuthorityIsolationAndCleanup(t *testing.T) {
	for _, mode := range []string{"disabled", "unverified", "not_ready", "wrong_deployment"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			f := newInteractionFixture(t, interaction.Feature, interaction.QuestionFeature)
			f.enable(true, "fixed", "fixed", "owner")
			f.start(true)
			body := f.submit(interactionQuestion())
			res := f.wire(body, 200)
			pending := f.pending(f.caller)
			require.Len(t, pending, 1)
			path := "/api/v1/interactions/" + pending[0].(map[string]any)["id"].(string)
			run := f.offer.AttemptIdentity.RunID
			checkStatus := func(want string) {
				var status string
				require.NoError(t, f.pool.QueryRow(ctx, "SELECT status FROM interaction_requests WHERE run_id=$1", run).Scan(&status))
				require.Equal(t, want, status)
			}
			switch mode {
			case "wrong_deployment":
				f.cfg.WorkDeploymentID = uuid.NewString()
				f.changeMode("on")
			case "disabled":
				f.setAuthority("disabled", true, true)
			default:
				f.setAuthority("on", mode != "unverified", mode != "not_ready")
			}
			denied := func(actor uuid.UUID, method, path string, body any) {
				rec := f.do(presenceCall{method: method, path: path, token: presenceJWT(t, actor), body: body})
				require.Contains(t, []int{403, 404, 409, 503}, rec.Code)
				require.NotContains(t, rec.Body.String(), "sentinel")
			}
			denied(f.caller, "GET", path, nil)
			denied(f.caller, "GET", "/api/v1/interactions", nil)
			denied(f.caller, "GET", "/api/v1/runs/"+run.String()+"/interactions", nil)
			denied(f.owner, "GET", f.policyPath, nil)
			denied(f.caller, "POST", path+"/answer", map[string]any{"decision": "answer", "answer": "private", "args_binding": res["args_binding"], "policy_version": 1})
			f.wire(f.submit(interactionQuestion()), 409)
			f.wire(interactionPoll(body, res, "wait"), 409)
			if mode == "wrong_deployment" {
				checkStatus("pending")
				return
			}
			reconciler := interaction.NewService(f.pool, f.cfg.EffectiveRuntimeMasterSecret(), "on", interaction.Options{HeartbeatTTL: runtime.DefaultRuntimeLeaseConfig().HeartbeatTTL})
			err := reconciler.Reconcile(ctx)
			if mode == "disabled" {
				require.NoError(t, err)
				checkStatus("aborted")
			} else {
				require.Error(t, err)
				checkStatus("pending")
			}
			f.setAuthority("on", true, true)
			if mode != "not_ready" {
				require.Empty(t, f.pending(f.caller))
				f.wire(interactionPoll(body, res, "wait"), 409)
				checkStatus("aborted")
			}
		})
	}
}

func TestInteractionAuthorityKeepsFixedRunsIndependent(t *testing.T) {
	f := newInteractionFixture(t, interaction.Feature, interaction.QuestionFeature)
	f.setAuthority("disabled", false, false)
	unverified := f.do(presenceCall{method: "POST", path: "/api/v1/runs", token: presenceJWT(t, f.caller),
		body:    map[string]any{"agent_id": f.agent, "input": map[string]any{"text": "unverified"}},
		headers: map[string]string{"Idempotency-Key": uuid.NewString()}})
	require.Equal(t, 503, unverified.Code)
	var created int
	require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT count(*) FROM runs WHERE agent_id=$1", f.agent).Scan(&created))
	require.Zero(t, created)
	f.setAuthority("disabled", true, false)
	f.start(true)
	require.Equal(t, "fixed", f.offer.Metadata["_openlinker_interaction"].(map[string]any)["mode"])
	f.setAuthority("on", true, true)
	f.enable(true, "fixed", "fixed", "owner")
	rec := f.do(presenceCall{method: "POST", path: "/api/v1/runs", token: presenceJWT(t, f.caller), body: map[string]any{"agent_id": f.agent, "input": map[string]any{"text": "configured"}}, headers: map[string]string{"Idempotency-Key": uuid.NewString()}})
	require.Contains(t, []int{200, 201, 202}, rec.Code)
	f.setAuthority("disabled", true, true)
	offer, err := f.leases.ClaimOffer(context.Background(), f.principal)
	require.NoError(t, err)
	require.True(t, offer == nil, "disabled policy was dispatched")
	rec = f.do(presenceCall{method: "POST", path: "/api/v1/runs", token: presenceJWT(t, f.caller), body: map[string]any{"agent_id": f.agent, "input": map[string]any{"text": "configured"}}, headers: map[string]string{"Idempotency-Key": uuid.NewString()}})
	require.Contains(t, []int{409, 503}, rec.Code)
}

func TestInteractionLivenessCannotOutliveProcessOrCredential(t *testing.T) {
	for _, failure := range []string{"process", "heartbeat", "issuer", "feature", "private", "changed_target"} {
		t.Run(failure, func(t *testing.T) {
			config := runtime.DefaultRuntimeLeaseConfig()
			if failure == "heartbeat" {
				config.HeartbeatTTL = 2 * time.Second
			}
			f := newInteractionLeaseFixture(t, config, interaction.Feature, interaction.QuestionFeature)
			ctx := context.Background()
			f.enable(true, "fixed", "fixed", "owner")
			f.start(true)
			msg := f.submit(interactionQuestion())
			f.wire(msg, 200)
			p := f.principal
			var err error
			switch failure {
			case "process":
				id := runtime.RuntimeSessionIdentity{NodeID: p.NodeID, AgentID: f.agent, WorkerID: p.WorkerID, RuntimeSessionID: p.RuntimeSessionID, SessionEpoch: p.SessionEpoch}
				_, err = f.sessions.CloseSession(ctx, f.authenticated, runtime.RuntimeSessionCloseRequest{RuntimeSessionIdentity: id, AttachmentID: p.AttachmentID, Status: "offline", Reason: "disconnected"})
				require.NoError(t, err)
				require.Len(t, f.pending(f.caller), 1)
				id.RuntimeSessionID = uuid.New()
				id.SessionEpoch++
				_, err = f.sessions.CreateOrAttachSession(ctx, f.authenticated, runtime.RuntimeSessionRequest{RuntimeSessionIdentity: id,
					NodeVersion: "test-p3", ProtocolVersion: runtime.RuntimeProtocolVersion, RuntimeContractID: runtime.RuntimeContractID, RuntimeContractDigest: runtime.RuntimeContractDigest,
					Features: p.Features, Capacity: 8, Transport: runtime.RuntimeTransportLongPoll})
			case "heartbeat":
				var heartbeat time.Time
				require.NoError(t, f.pool.QueryRow(ctx, "SELECT heartbeat_at FROM runtime_sessions WHERE runtime_session_id=$1", p.RuntimeSessionID).Scan(&heartbeat))
				waitForRuntimeDatabaseDeadline(t, f.pool, heartbeat.Add(config.HeartbeatTTL))
				require.Empty(t, f.web(f.owner, "GET", f.policyPath, nil, 200)["supported"])
			case "issuer":
				_, err = f.pool.Exec(ctx, "UPDATE agent_tokens SET creator_user_id=$1 WHERE id=$2", f.other, p.CredentialID)
				require.ErrorContains(t, err, "creation identity is immutable")
				require.Len(t, f.pending(f.caller), 1)
				return
			case "feature":
				_, err = f.pool.Exec(ctx, "UPDATE runtime_nodes SET features=array_remove(features,$1) WHERE node_id=$2", interaction.QuestionFeature, p.NodeID)
				require.ErrorContains(t, err, "do not match their Node contract")
				require.Len(t, f.pending(f.caller), 1)
				return
			case "private":
				_, err = f.pool.Exec(ctx, "UPDATE agents SET visibility='private' WHERE id=$1", f.agent)
			case "changed_target":
				_, err = f.pool.Exec(ctx, "UPDATE agents SET creator_id=$1 WHERE id=$2", f.other, f.agent)
			}
			require.NoError(t, err)
			require.NoError(t, interaction.NewService(f.pool, f.cfg.EffectiveRuntimeMasterSecret(), "on", interaction.Options{HeartbeatTTL: config.HeartbeatTTL}).Reconcile(ctx))
			var status string
			require.NoError(t, f.pool.QueryRow(ctx, "SELECT status FROM interaction_requests WHERE request_id=$1", msg["request_id"]).Scan(&status))
			require.Equal(t, "aborted", status)
			require.Empty(t, f.pending(f.caller))
		})
	}
}

func TestInteractionPolicyRequiresExplicitStateAndVersion(t *testing.T) {
	f := newInteractionFixture(t, interaction.Feature, interaction.QuestionFeature)
	for _, field := range []string{"version", "enabled", "owner", "invited", "public", "question"} {
		next := interactionSettings(true, "fixed", "fixed", "owner")
		if field == "question" {
			delete(next["owner"].(map[string]any), field)
		} else {
			delete(next, field)
		}
		f.web(f.owner, "PUT", f.policyPath, next, 400)
	}
	f.web(f.owner, "PUT", f.policyPath, map[string]any{}, 400)
	f.enable(true, "fixed", "fixed", "owner")
	f.web(f.owner, "PUT", f.policyPath, map[string]any{"version": 1, "enabled": false}, 200)
}

func TestInteractionUnconfirmedOfferStableDuringFinishing(t *testing.T) {
	f := newInteractionFixture(t, interaction.Feature, interaction.QuestionFeature)
	f.enable(true, "fixed", "fixed", "owner")
	ctx := context.Background()
	rec := f.do(presenceCall{method: "POST", path: "/api/v1/runs", token: presenceJWT(t, f.caller), body: map[string]any{
		"agent_id": f.agent, "input": map[string]any{"text": "configured"},
		"metadata": map[string]any{"_openlinker_interaction": map[string]any{"mode": "fixed", "version": 0}, "_openlinker_runtime_authority": map[string]any{"interaction_policy_version": 9}},
	}, headers: map[string]string{"Idempotency-Key": uuid.NewString()}})
	require.Contains(t, []int{200, 201, 202}, rec.Code)
	first, err := f.leases.ClaimOffer(ctx, f.principal)
	require.NoError(t, err)
	require.NotNil(t, first)
	var clean bool
	require.NoError(t, f.pool.QueryRow(ctx, `SELECT NOT request_metadata ? '_openlinker_interaction' FROM runs WHERE id=$1`, first.AttemptIdentity.RunID).Scan(&clean))
	require.True(t, clean)
	require.EqualValues(t, 1, first.Metadata["_openlinker_runtime_authority"].(map[string]any)["interaction_policy_version"])
	f.setAuthority("finishing", true, true)
	second, err := f.leases.ClaimOffer(ctx, f.principal)
	require.NoError(t, err)
	require.NotNil(t, second)
	require.Equal(t, first.Metadata, second.Metadata)
	_, err = f.leases.AckAssignment(ctx, f.principal, runtime.RunAssignmentAckPayload{AttemptIdentity: second.AttemptIdentity})
	require.NoError(t, err)
	f.offer = second
	f.wire(f.submit(interactionQuestion()), 409)
}
