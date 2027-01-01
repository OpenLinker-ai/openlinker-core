package runtime_test

import (
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestWorkSessionNextNoRetryAfterDisclosure(t *testing.T) {
	for _, which := range []string{"offer_text", "offer_files", "execution", "result"} {
		t.Run(which, func(t *testing.T) {
			cfg := runtime.DefaultRuntimeLeaseConfig()
			if which == "execution" {
				cfg.LeaseTTL = time.Second
			}
			if which == "offer_text" || which == "offer_files" {
				cfg.OfferTTL = time.Second
			}
			f := nextSessionLeaseTest(t, cfg, "fresh_session.v1", "readonly_input.v1")
			f.active()
			w := f.workerFixture
			var turn string
			if which == "offer_files" {
				turn = f.adoptFiles(f.proposeFiles("confirmed material", f.uploadMaterial([]byte("body"), "text/plain")))
			} else {
				turn = f.sendFresh(nextText("one delivery only"))
			}
			if which == "offer_text" || which == "offer_files" {
				var err error
				w.offer, err = w.leases.ClaimOffer(t.Context(), w.principal)
				require.NoError(t, err)
				require.NotNil(t, w.offer)
			} else {
				f.claimFresh(turn)
				f.attest()
			}
			id := w.offer.AttemptIdentity
			if which == "result" {
				result := runtime.RuntimeResultRequest{AttemptIdentity: id.RuntimeIdentity(), ResultID: uuid.New(), Status: "failed", Error: &runtime.RuntimeResultFailure{ErrorCode: "TEMPORARY", Message: "provider temporarily unavailable", RetryableHint: true}}
				finalizer := runtime.NewResultFinalizer(f.pool, nil, nil)
				ack, err := finalizer.Finalize(t.Context(), w.principal.EventPrincipal(), result)
				require.NoError(t, err)
				require.Equal(t, "failed", ack.RunStatus)
				replay, err := finalizer.Finalize(t.Context(), w.principal.EventPrincipal(), result)
				require.NoError(t, err)
				require.Equal(t, ack.RunStatus, replay.RunStatus)
			} else {
				reconciler := runtime.NewRuntimeDeadlineReconciler(f.pool, nil)
				until := time.Now().Add(6 * time.Second)
				for f.count("SELECT count(*) FROM run_attempts WHERE id=$1 AND finished_at IS NULL", id.AttemptID) == 1 && time.Now().Before(until) {
					_, err := reconciler.ReconcileBatch(t.Context(), 32)
					require.NoError(t, err)
					time.Sleep(50 * time.Millisecond)
				}
			}
			status := "timeout"
			if which == "result" {
				status = "failed"
			} else {
				require.Equal(t, 1, f.count("SELECT count(*) FROM runs WHERE id=$1 AND result_id IS NULL AND error_code='SESSION_ATTEMPT_EXPIRED'", id.RunID))
			}
			require.Equal(t, 1, f.count("SELECT count(*) FROM runs WHERE id=$1 AND status=$2 AND dispatch_state='terminal' AND active_attempt_id IS NULL", id.RunID, status))
			require.Zero(t, f.count("SELECT count(*) FROM work_material_uses WHERE run_id=$1 AND kind='input' AND released_at IS NULL", id.RunID))
			require.Equal(t, "terminal", f.view(f.owner, f.path()+"/input-status/"+turn)["state"])
			next, err := w.leases.ClaimOffer(t.Context(), w.principal)
			require.NoError(t, err)
			require.Nil(t, next)
		})
	}
}

func TestWorkSessionNextRevocationSettlesRun(t *testing.T) {
	for _, which := range []string{"pending", "offered", "started"} {
		t.Run(which, func(t *testing.T) {
			f := nextSessionTest(t, "fresh_session.v1")
			_, observer := f.active()
			turn := f.sendFresh(nextText("withdraw"))
			w := f.workerFixture
			if which == "offered" {
				offer, err := w.leases.ClaimOffer(t.Context(), w.principal)
				require.NoError(t, err)
				require.NotNil(t, offer)
			} else if which == "started" {
				f.claimFresh(turn)
				f.attest()
			}
			f.leave(f.observer, observer)
			require.Equal(t, 1, f.count("SELECT count(*) FROM work_session_executions WHERE turn_id=$1 AND revoked_at IS NOT NULL", turn))
			h := collaboration.NewHandler(f.pool, f.cfg, w.svc)
			for range 2 {
				require.NoError(t, h.Tick(t.Context()))
			}
			require.Equal(t, 1, f.count("SELECT count(*) FROM work_session_executions e JOIN runs r ON e.run_id=r.id WHERE e.turn_id=$1 AND r.status='canceled' AND r.cancel_request_id IS NOT NULL", turn))
			require.Equal(t, 1, f.count("SELECT count(*) FROM work_session_executions e JOIN run_cancellations x ON x.run_id=e.run_id WHERE e.turn_id=$1", turn))
		})
	}
}
