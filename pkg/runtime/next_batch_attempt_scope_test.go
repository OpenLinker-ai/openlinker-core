package runtime_test

import (
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func batchExpireAttempt(f *batchFixture, approved bool) {
	t := f.t
	t.Helper()
	id := f.parent.offer.AttemptIdentity
	require.Eventually(t, func() bool {
		return f.number("SELECT count(*) FROM runs WHERE id=$1 AND active_attempt_id=$2 AND status='running' AND lease_expires_at<=clock_timestamp()", id.RunID, id.AttemptID) == 1
	}, 7*time.Second, 30*time.Millisecond)
	_, err := runtime.NewRuntimeDeadlineReconciler(f.pool, nil).ReconcileBatch(t.Context(), 10)
	require.NoError(t, err)
	require.Equal(t, 1, f.number("SELECT count(*) FROM run_attempts WHERE id=$1 AND outcome='lease_expired' AND accepted_at IS NOT NULL AND finished_at IS NOT NULL", id.AttemptID))
	f.reconcile()
	if approved {
		require.Equal(t, 1, f.number("SELECT count(*) FROM runs WHERE id=$1 AND status='failed' AND dispatch_state='dead_letter' AND max_attempts=1 AND error_code='RUNTIME_RETRY_EXHAUSTED'", id.RunID))
		return
	}
	require.Eventually(t, func() bool {
		return f.number("SELECT count(*) FROM runs WHERE id=$1 AND status='running' AND dispatch_state='retry_wait' AND next_attempt_at<=clock_timestamp()", id.RunID) == 1
	}, 5*time.Second, 20*time.Millisecond)
}

func batchPrivateDenied(t *testing.T, rec *httptest.ResponseRecorder, private ...string) {
	t.Helper()
	require.Contains(t, []int{401, 403, 404, 409}, rec.Code)
	for _, value := range append(private, "batch-allowed", "batch-input-", "batch-secret", "batch-parent", "invocation_token", "error_message", "authorization_ref") {
		require.NotContains(t, rec.Body.String(), value)
	}
}

func TestNextBatchChangedAttemptScope(t *testing.T) {
	t.Run("single", func(t *testing.T) {
		f := batchTestCore(t)
		w := f.children[0]
		w.connect(runtime.RuntimeDelegatedRunReadFeature)
		f.parent.connect(runtime.RuntimeDelegatedRunReadFeature)
		run := f.startRunID(f.actor, f.parent.agent.id, uuid.NewString())
		restore := f.services.RuntimeController.UseBatchLeaseForTesting(2500 * time.Millisecond)
		f.parent.accept("")
		restore()
		old := *f.parent
		key := uuid.NewString()
		body := runtime.CallAgentRequest{TargetAgentID: w.agent.id, Input: batchBody{"message": "single"}}
		first := f.parent.single(key, body, false)
		require.Equal(t, 202, first.Code)
		w.accept("")
		w.finish(w.result(true), 200)
		child := w.offer.AttemptIdentity.RunID.String()
		require.Equal(t, child, decodePresenceObject(t, first.Body.Bytes())["run_id"])
		replay := f.parent.single(key, body, false)
		require.Equal(t, 200, replay.Code)
		require.Equal(t, child, decodePresenceObject(t, replay.Body.Bytes())["run_id"])
		input := batchBody{"run_id": child}
		require.Equal(t, 200, f.parent.single(uuid.NewString(), input, true).Code)
		batchExpireAttempt(f, false)
		f.parent.accept("")
		id := f.parent.offer.AttemptIdentity
		require.Equal(t, run, id.RunID)
		require.NotEqual(t, old.offer.AttemptIdentity.AttemptID, id.AttemptID)
		require.Greater(t, id.FencingToken, old.offer.AttemptIdentity.FencingToken)
		for _, caller := range []*batchWorker{&old, f.parent} {
			batchPrivateDenied(t, caller.single(key, body, false), child)
			batchPrivateDenied(t, caller.single(uuid.NewString(), input, true), child)
		}
		require.Equal(t, 1, f.number("SELECT count(*) FROM run_delegations WHERE parent_run_id=$1", run))
		require.Equal(t, 200, f.get("/api/v1/runs/"+child, f.actor).Code)
		batchPrivateDenied(t, f.get("/api/v1/runs/"+child, f.stranger))
		f.parent.finish(f.parent.result(true), 200)
	})
	t.Run("approved", func(t *testing.T) {
		f := newBatchFixture(t)
		restore := f.services.RuntimeController.UseBatchLeaseForTesting(4 * time.Second)
		receipt := f.begin()
		restore()
		view := f.delegate()
		for i, w := range f.children {
			w.accept("child")
			w.finish(w.result(i == 0), 200)
		}
		original := f.poll(view)
		require.Equal(t, "failed", original["state"])
		require.NotEmpty(t, original["events"])
		child := f.children[0].offer.AttemptIdentity.RunID.String()
		first := *f.parent
		f.parent.connect(batchFeatures(false)...)
		require.Equal(t, view["batch_ref"], f.delegate()["batch_ref"])
		active := *f.parent
		old := f.machine
		require.Equal(t, first.offer.AttemptIdentity.AttemptID, active.offer.AttemptIdentity.AttemptID)
		require.NotEqual(t, first.attachment, active.attachment)
		batchPrivateDenied(t, f.do(first.toolCall("delegate_batch", old)), child)
		check := func(w *batchWorker) {
			for _, request := range []presenceCall{
				w.toolCall("delegate_batch", old),
				w.toolCall("get_delegated_batch", batchBody{"batch_ref": view["batch_ref"], "after_seq": 0}),
				w.toolCall("get_delegated_batch", batchBody{"batch_ref": view["batch_ref"], "after_seq": view["next_seq"]}),
				w.toolCall("wait_delegated_batch", batchBody{"batch_ref": view["batch_ref"], "after_seq": 0, "timeout_ms": 30000}),
			} {
				batchPrivateDenied(t, f.do(request), child)
			}
			batchPrivateDenied(t, w.single(uuid.NewString(), batchBody{"run_id": child}, true), child)
			list := w.call("runs/"+w.offer.AttemptIdentity.RunID.String()+"/delegation-batches", nil)
			list.method = "GET"
			rec := f.do(list)
			require.Contains(t, []int{404, 405}, rec.Code)
			require.NotContains(t, rec.Body.String(), child)
		}
		batchExpireAttempt(f, true)
		check(&active)
		claim := f.do(f.parent.call("runs/claim", runtime.RuntimeClaimRequest{RuntimeSessionID: f.parent.session, Capacity: 4}))
		require.Contains(t, []int{204, 409}, claim.Code)
		require.NotContains(t, claim.Body.String(), "batch-parent")
		require.Equal(t, 1, f.number("SELECT count(*) FROM run_attempts WHERE run_id=$1 AND accepted_at IS NOT NULL", receipt["run_id"]))
		f.reconcile()
		f.makePlan()
		for _, p := range []batchBody{f.plan, f.machine} {
			p["children"].([]batchBody)[0]["input"] = batchBody{"message": "new-input"}
		}
		replacement := f.begin()
		require.NotEqual(t, receipt["run_id"], replacement["run_id"])
		require.NotEqual(t, receipt["authorization_ref"], replacement["authorization_ref"])
		check(f.parent)
		for _, actor := range []uuid.UUID{f.actor, f.stranger} {
			rec := f.get(batchOwnerPath+"delegation-authorizations", actor)
			require.Equal(t, 200, rec.Code)
			for _, part := range []string{"batch-input-", "batch-allowed", "batch-secret", "batch-parent", "new-input"} {
				require.NotContains(t, rec.Body.String(), part)
			}
			if actor == f.actor {
				require.Contains(t, rec.Body.String(), receipt["run_id"])
			} else {
				require.NotContains(t, rec.Body.String(), receipt["run_id"])
			}
		}
		require.Equal(t, 200, f.get("/api/v1/runs/"+child, f.actor).Code)
		batchPrivateDenied(t, f.get("/api/v1/runs/"+child, f.stranger))
		require.Equal(t, 2, f.number("SELECT count(*) FROM run_delegations"))
		require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_batches"))
		f.parent.finish(f.parent.result(true), 200)
	})
}
