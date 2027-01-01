package runtime_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/interaction"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func TestInteractionApprovalLifecycle(t *testing.T) {
	for _, reason := range []string{"attempt", "process", "heartbeat", "cancel", "deadline"} {
		t.Run(reason, func(t *testing.T) {
			cfg := runtime.DefaultRuntimeLeaseConfig()
			if reason == "attempt" {
				cfg.LeaseTTL = 1500 * time.Millisecond
			}
			if reason == "heartbeat" {
				cfg.HeartbeatTTL = 2 * time.Second
			}
			f := newInteractionLeaseFixture(t, cfg, interaction.Feature, interaction.SandboxToolFeature)
			f.enable(false, "fixed", "ask", "owner")
			f.start(true)
			first := f.offer.AttemptIdentity
			body := f.submit(map[string]any{"kind": "approval", "tool": "format", "environment": "sandbox", "arguments": map[string]any{"text": "restricted approval sentinel"}})
			if reason == "deadline" {
				body["remaining_ms"] = 2300
			}
			reply := f.wire(body, 200)
			require.Empty(t, f.pending(f.caller))
			require.Empty(t, f.pending(f.other))
			items := f.pending(f.owner)
			require.Len(t, items, 1)
			item := items[0].(map[string]any)
			require.Equal(t, "restricted approval sentinel", item["arguments"].(map[string]any)["text"])
			path := "/api/v1/interactions/" + item["id"].(string) + "/answer"
			answer := map[string]any{"decision": "approve", "args_binding": reply["args_binding"], "policy_version": 1}
			for _, excluded := range []uuid.UUID{f.caller, f.other} {
				f.web(excluded, "POST", path, answer, 404)
			}
			f.web(f.owner, "POST", path, answer, 200)
			require.Equal(t, "answered", f.status())
			require.Equal(t, "approve", f.wire(interactionPoll(body, reply, "wait"), 200)["decision"])
			ack := interactionPoll(body, reply, "ack")
			service := interaction.NewService(f.pool, f.cfg.EffectiveRuntimeMasterSecret(), "on", interaction.Options{HeartbeatTTL: cfg.HeartbeatTTL})
			status := 409
			switch reason {
			case "attempt":
				waitForRuntimeLeaseDue(t, f.pool, first.AttemptID)
				result, err := runtime.NewRuntimeDeadlineReconciler(f.pool, nil).ReconcileBatch(t.Context(), 1)
				require.NoError(t, err)
				require.Equal(t, 1, result.Requeued)
				var ready time.Time
				require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT next_attempt_at FROM runs WHERE id=$1 AND dispatch_state='retry_wait'", first.RunID).Scan(&ready))
				waitForRuntimeDatabaseDeadline(t, f.pool, ready)
				fresh, err := f.leases.ClaimOffer(t.Context(), f.principal)
				require.NoError(t, err)
				require.NotNil(t, fresh)
				second := fresh.AttemptIdentity
				require.Equal(t, first.RunID, second.RunID)
				require.NotEqual(t, first.AttemptID, second.AttemptID)
				require.NotEqual(t, first.LeaseID, second.LeaseID)
				require.Greater(t, second.FencingToken, first.FencingToken)
				_, err = f.leases.AckAssignment(t.Context(), f.principal, runtime.RunAssignmentAckPayload{AttemptIdentity: second})
				require.NoError(t, err)
				stale := interactionPoll(body, reply, "ack")
				stale["attempt_identity"] = second
				require.NotContains(t, f.wire(stale, 409), "decision")
			case "process":
				p := f.principal
				id := runtime.RuntimeSessionIdentity{NodeID: p.NodeID, AgentID: f.agent, WorkerID: p.WorkerID, RuntimeSessionID: p.RuntimeSessionID, SessionEpoch: p.SessionEpoch}
				_, err := f.sessions.CloseSession(t.Context(), f.authenticated, runtime.RuntimeSessionCloseRequest{RuntimeSessionIdentity: id, AttachmentID: p.AttachmentID, Status: "offline", Reason: "disconnected"})
				require.NoError(t, err)
				id.RuntimeSessionID = uuid.New()
				id.SessionEpoch++
				_, err = f.sessions.CreateOrAttachSession(t.Context(), f.authenticated, runtime.RuntimeSessionRequest{RuntimeSessionIdentity: id, NodeVersion: "test-p3", ProtocolVersion: runtime.RuntimeProtocolVersion,
					RuntimeContractID: runtime.RuntimeContractID, RuntimeContractDigest: runtime.RuntimeContractDigest, Features: p.Features, Capacity: 8, Transport: runtime.RuntimeTransportLongPoll})
				require.NoError(t, err)
				f.principal, err = f.sessions.ResolveSessionPrincipal(t.Context(), f.authenticated, id.RuntimeSessionID)
				require.NoError(t, err)
				require.NotEqual(t, p.AttachmentID, f.principal.AttachmentID)
				status = 401
			case "heartbeat":
				var heartbeat time.Time
				require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT heartbeat_at FROM runtime_sessions WHERE runtime_session_id=$1", f.principal.RuntimeSessionID).Scan(&heartbeat))
				waitForRuntimeDatabaseDeadline(t, f.pool, heartbeat.Add(cfg.HeartbeatTTL))
				require.NoError(t, service.Reconcile(t.Context()))
			case "cancel":
				_, err := runtime.NewRuntimeCancellationCoordinator(f.pool).CancelOwnedRun(t.Context(), f.caller, first.RunID, "closed")
				require.NoError(t, err)
			case "deadline":
				deadline, err := time.Parse(time.RFC3339Nano, reply["deadline"].(string))
				require.NoError(t, err)
				waitForRuntimeDatabaseDeadline(t, f.pool, deadline)
			}
			denied := f.wire(ack, status)
			require.NotContains(t, denied, "decision")
			require.NotContains(t, denied, "answer")
			require.NoError(t, service.Reconcile(t.Context()))
			var count int
			require.NoError(t, f.pool.QueryRow(t.Context(), `SELECT count(*) FROM interaction_requests
                WHERE id=$1 AND attempt_id=$2 AND status='ineffective' AND acknowledged_at IS NULL AND child_run_id IS NULL`, item["id"], first.AttemptID).Scan(&count))
			require.Equal(t, 1, count)
			require.Empty(t, f.pending(f.owner))
			require.Equal(t, "ineffective", f.status())
		})
	}
}

func TestInteractionApprovalLifecycleRoles(t *testing.T) {
	worker := newInteractionFixture(t, interaction.Feature, interaction.SandboxToolFeature)
	t.Setenv("SESSION_TEST_DATABASE_URL", worker.pool.Config().ConnString())
	session := newWorkSessionWeb(t)
	session.owner = worker.caller
	session.logins[session.owner] = presenceJWT(t, session.owner)
	session.agent = presenceAgent{id: worker.agent, creatorID: worker.owner}
	session.create()
	observer := session.add(session.observer, "observer")
	proposer := session.add(session.proposer, "proposer")
	require.Equal(t, 404, session.request(worker.owner, "GET", session.path(), nil, nil).Code)
	require.Contains(t, []int{403, 404}, session.ticket(session.observer, "propose", session.target(), "", sessionJSON{"member_id": observer, "text": "blocked"}).Code)
	text := "visible unchanged proposal"
	proposed := session.propose(proposer, text)
	worker.enable(false, "fixed", "ask", "owner")
	worker.start(true)
	msg := worker.submit(map[string]any{"kind": "approval", "tool": "format", "environment": "sandbox", "arguments": map[string]any{"text": "isolated approval sentinel"}})
	reply := worker.wire(msg, 200)
	eligible := worker.pending(worker.owner)
	require.Len(t, eligible, 1)
	item := eligible[0].(map[string]any)
	require.Equal(t, "isolated approval sentinel", item["arguments"].(map[string]any)["text"])
	path := "/api/v1/interactions/" + item["id"].(string) + "/answer"
	answer := map[string]any{"decision": "approve", "args_binding": reply["args_binding"], "policy_version": 1}
	for _, actor := range []uuid.UUID{session.observer, session.proposer, session.owner} {
		require.Empty(t, worker.pending(actor))
		worker.web(actor, "POST", path, answer, 404)
		view := session.request(actor, "GET", session.path(), nil, nil)
		require.Equal(t, 200, view.Code)
		require.NotContains(t, view.Body.String(), "isolated approval sentinel")
		require.NotContains(t, view.Body.String(), worker.offer.AttemptIdentity.RunID.String())
	}
	worker.web(worker.owner, "POST", path, answer, 200)
	require.Equal(t, "approve", worker.wire(interactionPoll(msg, reply, "ack"), 200)["decision"])
	proposal := proposed["proposal_id"].(string)
	target := sessionJSON{"proposal_id": proposal, "session_id": session.session}
	input := sessionJSON{"text": text, "member_id": proposer}
	for _, actor := range []uuid.UUID{session.observer, session.proposer, worker.owner} {
		require.Contains(t, []int{403, 404}, session.ticket(actor, "adopt", target, "Q1", input).Code)
	}
	adopt := session.command(session.owner, "adopt", session.path()+"/proposals/"+proposal+"/adopt", target, "Q1", input)
	require.Equal(t, 201, adopt().Code)
	require.Equal(t, 200, adopt().Code)
	require.Equal(t, 1, session.count(`SELECT count(*) FROM work_session_turns t
        JOIN runs r ON r.id=t.run_id JOIN run_interaction_policies p ON p.run_id=r.id
        WHERE t.session_id=$1 AND t.proposal_id=$2 AND t.proposer_id=$3 AND t.executor_id=$4 AND t.confirmer_id=$4
        AND r.user_id=$4 AND r.input->>'message'=$5 AND r.agent_id=$6 AND r.id<>$7 AND NOT p.can_wait`,
		session.session, proposal, session.proposer, session.owner, text, worker.agent, worker.offer.AttemptIdentity.RunID))
	require.Equal(t, 1, session.count("SELECT count(*) FROM work_session_turns WHERE session_id=$1", session.session))
	require.Equal(t, 404, session.request(worker.owner, "GET", session.path(), nil, nil).Code)
	visible := session.request(session.observer, "GET", session.path(), nil, nil)
	require.Equal(t, 200, visible.Code)
	require.Contains(t, visible.Body.String(), text)
	require.NotContains(t, visible.Body.String(), "isolated approval sentinel")
}
