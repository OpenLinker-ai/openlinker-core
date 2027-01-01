package runtime_test

import (
	"testing"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestWorkSessionNextDispatch(t *testing.T) {
	for _, kind := range []string{"text", "files", "withheld", "host_lost"} {
		t.Run(kind, func(t *testing.T) {
			f := nextSessionTest(t, "fresh_session.v1", "readonly_input.v1")
			_, observer := f.active()
			w := f.workerFixture
			var turn string
			if kind == "files" {
				turn = f.adoptFiles(f.proposeFiles("request", f.uploadMaterial([]byte("body"), "text/plain")))
			} else {
				turn = f.sendFresh(nextText("private"))
			}
			if kind == "withheld" || kind == "host_lost" {
				if kind == "withheld" {
					f.leave(f.observer, observer)
				} else {
					replacement := uuid.New()
					_, err := w.sessions.CreateOrAttachSession(t.Context(), w.authenticated, runtime.RuntimeSessionRequest{
						RuntimeSessionIdentity: runtime.RuntimeSessionIdentity{RuntimeSessionID: replacement, NodeID: w.principal.NodeID, AgentID: w.agent, WorkerID: "another-worker", SessionEpoch: 1},
						NodeVersion:            "test-p3", ProtocolVersion: runtime.RuntimeProtocolVersion, RuntimeContractID: runtime.RuntimeContractID, RuntimeContractDigest: runtime.RuntimeContractDigest,
						Features: w.principal.Features, Capacity: 8, Transport: runtime.RuntimeTransportLongPoll,
					})
					require.NoError(t, err)
					w.principal, err = w.sessions.ResolveSessionPrincipal(t.Context(), w.authenticated, replacement)
					require.NoError(t, err)
				}
				w.start(true)
				require.Zero(t, f.count("SELECT count(*) FROM work_session_executions WHERE turn_id=$1 AND bound_at IS NOT NULL", turn))
				return
			}
			var err error
			w.offer, err = w.leases.ClaimOffer(t.Context(), w.principal)
			require.NoError(t, err)
			require.NotNil(t, w.offer)
			id := w.offer.AttemptIdentity
			require.Equal(t, 1, f.count("SELECT count(*) FROM work_session_executions e JOIN runs r ON r.id=e.run_id WHERE e.turn_id=$1 AND e.run_id=$2 AND r.active_attempt_id=$3 AND r.lease_id=$4 AND r.fencing_token=$5 AND e.started_at IS NULL AND r.dispatch_state='offered'", turn, id.RunID, id.AttemptID, id.LeaseID, id.FencingToken))
			if kind == "files" {
				require.Equal(t, 1, f.count("SELECT count(*) FROM work_session_executions WHERE turn_id=$1 AND run_id=$2 AND attempt_id=$3 AND lease_id=$4 AND fencing_token=$5 AND started_at IS NULL", turn, id.RunID, id.AttemptID, id.LeaseID, id.FencingToken))
				require.Equal(t, 1, f.count("SELECT count(*) FROM work_input_claims WHERE run_id=$1 AND attempt_id=$2 AND lease_id=$3 AND fencing_token=$4 AND verified_at IS NULL", id.RunID, id.AttemptID, id.LeaseID, id.FencingToken))
				require.Empty(t, w.offer.Input)
			}
			require.Len(t, w.offer.Metadata, 1)
			f.machine("session-start", sessionJSON{"attempt_identity": id, "session_sha256": nextSHA([]byte(f.session)), "channel": "node_readonly_v1", "policy_version": 1}, 409)
			again, err := w.leases.ClaimOffer(t.Context(), w.principal)
			require.NoError(t, err)
			require.Equal(t, w.offer, again)
			f.leave(f.observer, observer)
			_, err = w.leases.AckAssignment(t.Context(), w.principal, runtime.RunAssignmentAckPayload{AttemptIdentity: id})
			require.Error(t, err)
		})
	}
}
