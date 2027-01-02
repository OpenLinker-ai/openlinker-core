package runtime_test

import (
	"encoding/json"
	"sort"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/credential"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtimepki"
)

type sessionWorker struct {
	f         *workSessionWeb
	leases    *runtime.RuntimeLeaseService
	signer    *runtime.RuntimeInvocationSigner
	device    runtime.RuntimeDeviceIdentity
	principal runtime.RuntimeSessionPrincipal
	offer     *runtime.RunAssignedPayload
}

func (f *workSessionWeb) worker(agent presenceAgent) *sessionWorker {
	t := f.t
	t.Helper()
	ctx := t.Context()
	token, prefix, err := credential.GenerateAgentToken()
	require.NoError(t, err)
	cred, node, sid, core := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	_, err = f.pool.Exec(ctx, `INSERT INTO agent_tokens(id,agent_id,creator_user_id,name,prefix,token_hash,scopes,status,redeemed_at)
		VALUES ($1,$2,$3,'test-session',$4,$5,ARRAY['agent:pull','agent:call'],'active_runtime',clock_timestamp())`, cred, agent.id, agent.creatorID, prefix, credential.FastTokenHash(token))
	require.NoError(t, err)
	device, err := runtimepki.NewBindingVerifier(f.pool).ResolveTokenOnlyRuntimeDeviceIdentity(ctx, cred, node)
	require.NoError(t, err)
	principal := runtime.AuthenticatedRuntimePrincipal{AgentID: agent.id, CredentialID: cred, Device: device}
	features := append(runtime.RuntimeRequiredFeatures(), runtime.RuntimeDelegatedRunReadFeature)
	sort.Strings(features)
	sessions := runtime.NewRuntimeSessionService(f.pool, core)
	_, err = sessions.CreateOrAttachSession(ctx, principal, runtime.RuntimeSessionRequest{
		RuntimeSessionIdentity: runtime.RuntimeSessionIdentity{RuntimeSessionID: sid, NodeID: node, AgentID: agent.id, WorkerID: "work-session-" + uuid.NewString(), SessionEpoch: 1},
		NodeVersion:            "test-session", ProtocolVersion: runtime.RuntimeProtocolVersion, RuntimeContractID: runtime.RuntimeContractID, RuntimeContractDigest: runtime.RuntimeContractDigest,
		Features: features, Capacity: 5, Transport: runtime.RuntimeTransportLongPoll,
	})
	require.NoError(t, err)
	actor, err := sessions.ResolveSessionPrincipal(ctx, principal, sid)
	require.NoError(t, err)
	signer, err := runtime.NewRuntimeInvocationSigner(strings.Repeat("session-test-", 4))
	require.NoError(t, err)
	return &sessionWorker{f: f, device: device, principal: actor, signer: signer, leases: runtime.NewRuntimeLeaseService(f.pool, core, signer, runtime.RuntimeLeaseConfig{})}
}

func (w *sessionWorker) claim(run uuid.UUID) {
	t := w.f.t
	t.Helper()
	var err error
	w.offer, err = w.leases.ClaimOffer(t.Context(), w.principal)
	require.NoError(t, err)
	require.NotNil(t, w.offer)
	require.Equal(t, run, w.offer.AttemptIdentity.RunID)
	_, err = w.leases.AckAssignment(t.Context(), w.principal, runtime.RunAssignmentAckPayload{AttemptIdentity: w.offer.AttemptIdentity})
	require.NoError(t, err)
}

func (w *sessionWorker) delegate(target uuid.UUID, key string) (runtime.RunSummary, error) {
	t := w.f.t
	t.Helper()
	body, err := json.Marshal(runtime.CallAgentRequest{TargetAgentID: target, Input: sessionJSON{"message": "restricted-child-body"}, Reason: "restricted-child-reason", Metadata: sessionJSON{"user_id": w.f.owner.String(), "grant": "ignored"}})
	require.NoError(t, err)
	request := runtime.RuntimeInvocationProofRequest{Method: "POST", Path: "/api/v1/agent-runtime/call-agent", IdempotencyKey: key, Context: w.offer.NodeEnvelope, Body: body}
	proof, err := runtime.BuildRuntimeInvocationProof(w.offer.AgentInvocationToken, request)
	require.NoError(t, err)
	svc := runtime.NewRuntimeDelegationService(w.f.pool, w.f.services.Runtime, w.signer)
	return svc.CallAgent(t.Context(), runtime.RuntimeDelegationAuthorization{Device: w.device, InvocationContext: w.offer.NodeEnvelope, InvocationToken: w.offer.AgentInvocationToken, InvocationProof: proof, IdempotencyKey: key, ProofRequest: request})
}

func TestWorkSessionActualDelegationKeepsRootAndNeverBorrowsPrivateCall(t *testing.T) {
	f := newWorkSessionWeb(t)
	w := f.worker(f.agent)
	other := insertCreator(t, f.pool)
	public := insertPresenceAgent(t, f.pool, other, "public")
	childWorker := f.worker(public)
	deep := insertPresenceAgent(t, f.pool, other, "unlisted")
	f.worker(deep)
	private := insertPresenceAgent(t, f.pool, other, "private")
	f.worker(private)
	path := "/api/v1/creator/agents/" + private.id.String()
	grant := &collaborationFixture{presenceHarness: f.presenceHarness, services: f.services, caller: f.owner, owner: other, agent: private, settings: path + "/owner-settings", members: path + "/collaborators"}
	grant.enable()
	grant.activate("caller")
	f.create()
	f.add(f.observer, "observer")
	sent := f.act(f.owner, "send", f.path()+"/messages", f.target(), "", sessionJSON{"text": "visible parent", "reference": nil})
	var parent uuid.UUID
	var root string
	require.NoError(t, f.pool.QueryRow(t.Context(), `SELECT t.run_id,s.root_context_id FROM work_session_turns t JOIN work_sessions s ON s.id=t.session_id WHERE t.id=$1`, sent["turn_id"]).Scan(&parent, &root))
	w.claim(parent)
	_, err := w.delegate(private.id, "no-private")
	require.Error(t, err)
	one, err := w.delegate(public.id, "public-child")
	require.NoError(t, err)
	repeated, err := w.delegate(public.id, "public-child")
	require.NoError(t, err)
	require.Equal(t, one.RunID, repeated.RunID)
	childWorker.claim(one.RunID)
	_, err = childWorker.delegate(private.id, "no-private-at-depth")
	require.Error(t, err)
	two, err := childWorker.delegate(deep.id, "public-grandchild")
	require.NoError(t, err)
	require.Equal(t, 2, f.count(`SELECT count(*) FROM run_delegations d JOIN a2a_context_mappings m ON m.run_id=d.child_run_id
		JOIN runs r ON r.id=d.child_run_id JOIN run_authorization_basis b ON b.run_id=r.id
		WHERE r.id IN ($1,$2) AND m.root_context_id=$3 AND r.user_id=$4 AND b.basis IN ('public','unlisted')
		AND b.grant_id IS NULL AND d.parent_run_id=m.parent_run_id AND d.caller_agent_id=m.caller_agent_id`, one.RunID, two.RunID, root, f.owner))
	require.Zero(t, f.count("SELECT count(*) FROM runs WHERE agent_id=$1", private.id))
	s := f.read(f.observer, f.path())
	require.Len(t, s["turns"].([]any), 1)
	blob, err := json.Marshal(s)
	require.NoError(t, err)
	require.Contains(t, string(blob), "delegated")
	for _, forbidden := range []string{"restricted-child", one.RunID.String(), two.RunID.String(), public.id.String(), private.id.String(), deep.id.String()} {
		require.NotContains(t, string(blob), forbidden)
	}
	require.Len(t, f.read(f.observer, "/sessions")["items"].([]any), 1)
}

func TestWorkSessionProjectsCommittedWorkerTextAndSummary(t *testing.T) {
	f := newWorkSessionWeb(t)
	w := f.worker(f.agent)
	f.create()
	f.add(f.observer, "observer")
	cursor := f.read(f.observer, f.path()+"/events")["cursor"].(string)
	turn := f.act(f.owner, "send", f.path()+"/messages", f.target(), "", sessionJSON{"text": "public prompt", "reference": nil})
	var run uuid.UUID
	require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT run_id FROM work_session_turns WHERE id=$1", turn["turn_id"]).Scan(&run))
	w.claim(run)
	principal := w.principal.EventPrincipal()
	for index, payload := range []sessionJSON{
		{"text": "public progress", "arguments": "restricted-worker-data", "command": "restricted-worker-data"},
		{"role": "tool", "text": "restricted-worker-data"},
		{"role": "agent", "text": "public segment"},
		{"role": "assistant", "text": "public answer", "provider_session": "restricted-worker-data"},
	} {
		req := runtime.RuntimeEventRequest{ClientEventID: uuid.New(), ClientEventSeq: int64(index + 1), EventType: "run.message.delta", Payload: payload}
		ack, err := f.services.Runtime.AppendRuntimeEvent(t.Context(), principal, w.offer.AttemptIdentity.RuntimeIdentity(), req)
		require.NoError(t, err)
		require.True(t, ack.Inserted)
		replay, err := f.services.Runtime.AppendRuntimeEvent(t.Context(), principal, w.offer.AttemptIdentity.RuntimeIdentity(), req)
		require.NoError(t, err)
		require.True(t, replay.Replayed)
		require.Equal(t, ack.EventID, replay.EventID)
	}
	result := runtime.RuntimeResultRequest{
		AttemptIdentity: w.offer.AttemptIdentity.RuntimeIdentity(), ResultID: uuid.New(), Status: "success",
		Output:     sessionJSON{"handled_by": "codex", "summary": "public final response", "provider_session": "restricted-worker-data", "command": "restricted-worker-data"},
		DurationMS: 100, FinalClientEventSeq: 4,
	}
	ack, err := f.services.Runtime.FinalizeRuntimeResult(t.Context(), principal, result)
	require.NoError(t, err)
	require.Equal(t, "success", ack.RunStatus)
	for _, view := range []any{f.read(f.observer, f.path())["turns"], f.read(f.observer, f.path()+"/turns")["items"]} {
		turns := view.([]any)
		require.Len(t, turns, 1)
		item := turns[0].(sessionJSON)
		require.Equal(t, "public prompt", item["input"])
		require.Equal(t, "success", item["status"])
		require.Equal(t, "public final response", item["output"])
		data, err := json.Marshal(item)
		require.NoError(t, err)
		require.Equal(t, 1, strings.Count(string(data), "public progress"))
		require.Equal(t, 1, strings.Count(string(data), "public segment"))
		require.Equal(t, 1, strings.Count(string(data), "public answer"))
		require.NotContains(t, string(data), "restricted-worker-data")
		require.NotContains(t, string(data), run.String())
	}
	events, err := json.Marshal(f.read(f.observer, f.path()+"/events?after="+cursor))
	require.NoError(t, err)
	require.Contains(t, string(events), "finished")
	require.NotContains(t, string(events), "restricted-worker-data")
	require.NotContains(t, string(events), "public ")
}
