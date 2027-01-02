package runtime_test

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/google/uuid"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"
)

func TestWorkSessionNextRetryLocks(t *testing.T) {
	f := nextSessionTest(t, "fresh_session.v1")
	f.active()
	f.claimFresh(f.sendFresh(nextText("retained")))
	f.attest()
	w := f.workerFixture
	p := w.principal.EventPrincipal()
	id := w.offer.AttemptIdentity.RuntimeIdentity()
	results := runtime.NewResultFinalizer(f.pool, nil, nil)
	events := runtime.NewEventStore(f.pool)
	packet := eventStoreRequest(1)
	result := runtime.RuntimeResultRequest{AttemptIdentity: id, ResultID: uuid.New(), Status: "success", Output: sessionJSON{"summary": "retained"}, FinalClientEventSeq: 1}
	func() {
		tx, err := f.pool.Begin(t.Context())
		require.NoError(t, err)
		defer tx.Rollback(context.Background())
		_, err = tx.Exec(t.Context(), "UPDATE agents SET total_calls=total_calls+1 WHERE id=$1", p.AgentID)
		require.NoError(t, err)
		ctx, stop := context.WithTimeout(t.Context(), 2*time.Second)
		defer stop()
		_, err = events.Append(ctx, p, id, packet)
		require.Error(t, err)
		require.False(t, runtime.IsRuntimeEventError(err, runtime.RuntimeEventErrorStaleLease))
		_, err = results.Finalize(ctx, p, result)
		require.Error(t, err)
		require.False(t, runtime.IsRuntimeResultError(err, runtime.RuntimeResultErrorStaleLease))
	}()
	event, err := events.Append(t.Context(), p, id, packet)
	require.NoError(t, err)
	require.True(t, event.Inserted)
	ack, err := results.Finalize(t.Context(), p, result)
	require.NoError(t, err)
	require.Equal(t, "success", ack.RunStatus)
}

func TestWorkSessionNextBlockedFront(t *testing.T) {
	for _, cause := range []string{"instance", "membership"} {
		t.Run(cause, func(t *testing.T) {
			f := nextSessionTest(t, "fresh_session.v1")
			f.active()
			turn := f.sendFresh(nextText("withheld"))
			if cause == "instance" {
				instance := uuid.New()
				f.execNext(`INSERT INTO work_next_instances(instance_id,protocol,features,pilot_digest,started_at,heartbeat_at)
					SELECT $1,protocol,features,pilot_digest,clock_timestamp()-interval '45 seconds',clock_timestamp()-interval '40 seconds'
					FROM work_next_instances WHERE retired_at IS NULL LIMIT 1`, instance)
				defer f.execNext("DELETE FROM work_next_instances WHERE instance_id=$1", instance)
			} else {
				f.execNext("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", f.observer)
			}
			f.workerFixture.start(true)
			require.Zero(t, f.count("SELECT count(*) FROM work_session_executions WHERE turn_id=$1 AND bound_at IS NOT NULL", turn))
		})
	}
}

func TestWorkSessionNextCapacityDisposition(t *testing.T) {
	for _, kind := range []string{"text", "files"} {
		t.Run(kind, func(t *testing.T) {
			f := nextSessionTest(t, "fresh_session.v1", "readonly_input.v1")
			f.active()
			var turn string
			if kind == "text" {
				turn = f.sendFresh(nextText("confirmed text"))
			} else {
				turn = f.adoptFiles(f.proposeFiles("confirmed material", f.uploadMaterial([]byte("body"), "text/plain")))
			}
			w := f.workerFixture
			offer, err := w.leases.ClaimOffer(t.Context(), w.principal)
			require.NoError(t, err)
			require.NotNil(t, offer)
			prev := offer.AttemptIdentity
			reject := runtime.RunAssignmentRejectPayload{AttemptIdentity: prev, ReasonCode: runtime.RuntimeRejectNodeAtCapacity, Capacity: 8, Inflight: 8}
			outcome, err := w.leases.RejectAssignment(t.Context(), w.principal, reject)
			require.NoError(t, err)
			if kind == "text" {
				require.Equal(t, runtime.RuntimeDispatchPending, outcome.DispatchState)
				f.claimFresh(turn)
				require.Equal(t, prev.RunID, w.offer.AttemptIdentity.RunID)
				require.NotEqual(t, prev.AttemptID, w.offer.AttemptIdentity.AttemptID)
				require.Equal(t, 1, f.count("SELECT count(*) FROM work_session_executions WHERE run_id=$1 AND attempt_id=$2", prev.RunID, w.offer.AttemptIdentity.AttemptID))
				f.attest()
			} else {
				require.Equal(t, runtime.RuntimeDispatchTerminal, outcome.DispatchState)
				next, err := w.leases.ClaimOffer(t.Context(), w.principal)
				require.NoError(t, err)
				require.Nil(t, next)
				require.Equal(t, 1, f.count("SELECT count(*) FROM runs WHERE id=$1 AND status='canceled'", prev.RunID))
				require.Zero(t, f.count("SELECT count(*) FROM work_material_uses WHERE run_id=$1 AND kind='input' AND released_at IS NULL", prev.RunID))
				require.Equal(t, "terminal", f.view(f.owner, f.path()+"/input-status/"+turn)["state"])
			}
			_, err = w.leases.AckAssignment(t.Context(), w.principal, runtime.RunAssignmentAckPayload{AttemptIdentity: prev})
			require.Error(t, err)
		})
	}
}

func TestWorkSessionNextRetireAfterInflight(t *testing.T) {
	f := nextSessionTest(t, "fresh_session.v1")
	h := collaboration.NewHandler(f.pool, f.cfg, f.workerFixture.svc)
	require.NoError(t, h.Prepare(t.Context()))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	h.Start(ctx)
	f.retireNext(h)
	old := echo.New()
	enter, release := make(chan struct{}), make(chan struct{})
	unblock := context.AfterFunc(t.Context(), func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	defer unblock()
	h.Register(old.Group("/api/v1"), func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			select {
			case <-enter:
			default:
				close(enter)
			}
			<-release
			return c.NoContent(http.StatusNoContent)
		}
	})
	res := make(chan int, 1)
	call := func() int {
		w := *f.presenceHarness
		w.echo = old
		return w.do(presenceCall{method: "GET", path: sessionAPI + "/next/capabilities?schema=2"}).Code
	}
	go func() { res <- call() }()
	select {
	case <-enter:
	case <-time.After(3 * time.Second):
		t.Fatal("initial request missing")
	}
	cancel()
	retired := func() bool {
		return f.count("SELECT count(*) FROM work_next_instances WHERE instance_id=$1 AND retired_at IS NOT NULL", h.NextInstanceID()) == 1
	}
	require.Never(t, retired, 150*time.Millisecond, 20*time.Millisecond)
	close(release)
	require.Equal(t, http.StatusNoContent, <-res)
	require.Eventually(t, retired, 5*time.Second, 25*time.Millisecond)
	require.Equal(t, http.StatusServiceUnavailable, call())
	caps := f.view(f.owner, "/capabilities?schema=2")
	require.Equal(t, "on", caps["features"].(sessionJSON)["desk"].(sessionJSON)["mode"])
}
