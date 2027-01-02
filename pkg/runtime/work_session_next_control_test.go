package runtime_test

import (
	"fmt"
	"testing"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestWorkSessionNextRuntimeEvidenceAndResume(t *testing.T) {
	for _, kind := range []string{"text", "files", "revoked"} {
		t.Run(kind, func(t *testing.T) {
			f := nextSessionTest(t, "fresh_session.v1", "readonly_input.v1")
			_, observer := f.active()
			w := f.workerFixture
			var turn string
			if kind == "files" {
				turn = f.adoptFiles(f.proposeFiles("ask", f.uploadMaterial([]byte("data"), "text/plain")))
			} else {
				turn = f.sendFresh(nextText("only this context"))
			}
			assign := f.claimFresh(turn)
			p := w.principal
			id := w.offer.AttemptIdentity
			events := runtime.NewEventStore(f.pool)
			finish := runtime.NewResultFinalizer(f.pool, nil, nil)
			request := runtime.RuntimeResultRequest{AttemptIdentity: id.RuntimeIdentity(), ResultID: uuid.New(), Status: "success", Output: sessionJSON{"summary": "accepted"}}
			event := eventStoreRequest(1)
			requireBlocked := func() {
				t.Helper()
				_, err := events.Append(t.Context(), p.EventPrincipal(), id.RuntimeIdentity(), event)
				require.Error(t, err)
				_, err = finish.Finalize(t.Context(), p.EventPrincipal(), request)
				require.Error(t, err)
				require.Equal(t, 1, f.count("SELECT count(*) FROM runs WHERE id=$1 AND status='running'", id.RunID))
			}
			resume := func(want runtime.RuntimeResumeDecision) {
				t.Helper()
				s := runtime.NewRuntimeResumeService(f.pool, p.CoreInstanceID, 0)
				got, err := s.Resume(t.Context(), p, runtime.RuntimeResumePayload{NodeID: p.NodeID, AgentID: p.AgentID, WorkerID: p.WorkerID, RuntimeSessionID: p.RuntimeSessionID,
					Attempts: []runtime.ResumeAttempt{{AttemptIdentity: id, PendingClientEventRanges: []runtime.EventRange{}}}})
				require.NoError(t, err)
				require.Len(t, got.Decisions, 1)
				require.Equal(t, want, got.Decisions[0].Decision)
			}
			requireBlocked()
			f.attest()
			if kind == "files" {
				requireBlocked()
				it := assign["inputs"].([]any)
				f.readAck(it[0].(sessionJSON), 0, []byte("ask"))
				f.readAck(it[1].(sessionJSON), 0, []byte("data"))
				requireBlocked()
				f.machine("readonly-inputs", f.inputAction(it[1].(sessionJSON), "verify", 4, 0), 200)
			}
			resume(runtime.RuntimeResumeContinueExecution)
			ack, err := events.Append(t.Context(), p.EventPrincipal(), id.RuntimeIdentity(), event)
			require.NoError(t, err)
			require.True(t, ack.Inserted)
			if kind == "revoked" {
				f.leave(f.observer, observer)
				resume(runtime.RuntimeResumeLeaseRevoked)
				_, err = events.Append(t.Context(), p.EventPrincipal(), id.RuntimeIdentity(), eventStoreRequest(2))
				require.Error(t, err)
				old, err := events.Append(t.Context(), p.EventPrincipal(), id.RuntimeIdentity(), event)
				require.NoError(t, err)
				require.False(t, old.Inserted)
				return
			}
			request.FinalClientEventSeq = 1
			first, err := finish.Finalize(t.Context(), p.EventPrincipal(), request)
			require.NoError(t, err)
			require.Equal(t, "success", first.RunStatus)
			replay, err := finish.Finalize(t.Context(), p.EventPrincipal(), request)
			require.NoError(t, err)
			require.True(t, replay.Replayed)
			require.Equal(t, "terminal", f.view(f.owner, f.path()+"/input-status/"+turn)["state"])
		})
	}
}

func TestWorkSessionNextDeskSource(t *testing.T) {
	f := nextSessionTest(t, "fresh_session.v1", "readonly_input.v1")
	f.active()
	id := f.proposeFiles("private proposal marker", f.uploadMaterial([]byte("private document marker"), "text/plain"))
	view := func(actor uuid.UUID, lane string) string {
		t.Helper()
		out := fmt.Sprint(f.view(actor, "/desk?source=proposals&lane="+lane))
		require.NotContains(t, out, "private proposal marker")
		require.NotContains(t, out, "private document marker")
		return out
	}
	owner := view(f.owner, "mine")
	require.Contains(t, owner, id)
	require.Contains(t, owner, "proposal.preview")
	require.Contains(t, owner, "proposal.decline")
	require.NotContains(t, view(f.observer, "mine"), id)
	require.Contains(t, view(f.proposer, "waiting"), id)
	f.result(f.proposalCommand(f.proposer, id, "withdraw", sessionJSON{})(), 200)
	require.NotContains(t, view(f.owner, "mine"), id)
	require.NotContains(t, view(f.proposer, "waiting"), id)
}
