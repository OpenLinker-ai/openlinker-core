package runtime_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func ordinaryDelegationFixture(t *testing.T) *batchFixture {
	t.Helper()
	f := batchTestCore(t)
	f.exec("TRUNCATE runtime_delegation_policy CASCADE")
	f.parent.connect(runtime.RuntimeDelegatedRunReadFeature)
	f.startRunID(f.actor, f.parent.agent.id, uuid.NewString())
	f.parent.accept("")
	return f
}

func requestSingle(w, target *batchWorker) int {
	return w.single(uuid.NewString(), runtime.CallAgentRequest{TargetAgentID: target.agent.id, Input: batchBody{"message": "single"}}, false).Code
}

func TestNextBatchOrdinaryLineageAfterCompletion(t *testing.T) {
	f := ordinaryDelegationFixture(t)
	a, b, c := f.parent, f.children[0], f.children[1]
	b.connect(runtime.RuntimeDelegatedRunReadFeature)
	c.connect(runtime.RuntimeDelegatedRunReadFeature)
	require.Equal(t, 202, requestSingle(a, b))
	b.accept("")
	a.finish(a.result(true), 200)
	f.reconcile()
	require.Equal(t, 422, requestSingle(b, a))
	require.Equal(t, 202, requestSingle(b, c))
	c.accept("")
	require.Equal(t, 422, requestSingle(c, b))
	require.Equal(t, 422, requestSingle(c, a))
	require.Equal(t, 2, f.number("SELECT count(*) FROM run_delegations"))
	c.finish(c.result(true), 200)
	b.finish(b.result(true), 200)
	f.reconcile()
	require.Zero(t, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
}

func TestNextBatchOrdinaryRunDeadline(t *testing.T) {
	f := ordinaryDelegationFixture(t)
	w := f.children[0]
	w.connect(runtime.RuntimeDelegatedRunReadFeature)
	require.Equal(t, 202, requestSingle(f.parent, w))
	w.accept("")
	id := w.offer.AttemptIdentity
	expireFinalizerFixtureAtDatabaseClock(t, f.pool, eventStoreFixture{identity: id.RuntimeIdentity()})
	result, err := runtime.NewRuntimeDeadlineReconciler(f.pool, nil).ReconcileBatch(t.Context(), 1)
	require.NoError(t, err)
	require.Equal(t, 1, result.TimedOut)
	f.reconcile()
	require.Equal(t, 1, f.number("SELECT count(*) FROM runs WHERE id=$1 AND status='timeout' AND dispatch_state='terminal' AND error_code='RUN_DEADLINE_EXCEEDED'", id.RunID))
	require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE child_run_id=$1 AND NOT active AND released_at IS NOT NULL AND consumed_units=1", id.RunID))
	receipt, err := runtime.ClassifyWorkflowChildStop(t.Context(), f.pool, id.RunID)
	require.NoError(t, err)
	require.Equal(t, runtime.WorkflowChildStopUnconfirmed, receipt.State)
}

func TestNextBatchApprovedAncestorStillRequired(t *testing.T) {
	f := newBatchFixture(t)
	f.begin()
	w := f.worker()
	w.connect(runtime.RuntimeDelegatedRunReadFeature)
	require.Equal(t, 202, requestSingle(f.parent, w))
	w.accept("")
	f.parent.finish(f.parent.result(true), 200)
	require.Equal(t, 409, requestSingle(w, f.children[0]))
	require.Equal(t, 1, f.number("SELECT count(*) FROM run_delegations"))
}

func TestNextBatchSingleIntegrity(t *testing.T) {
	for _, mode := range []string{"ordinary", "authorized", "wrong_attempt", "wrong_actor", "wrong_deployment"} {
		t.Run(mode, func(t *testing.T) {
			var f *batchFixture
			switch mode {
			case "authorized", "wrong_deployment":
				f = newBatchFixture(t)
				f.begin()
			default:
				f = ordinaryDelegationFixture(t)
			}
			w := f.worker()
			w.connect(runtime.RuntimeDelegatedRunReadFeature)
			require.Equal(t, 202, requestSingle(f.parent, w))
			w.accept("")
			w.finish(w.result(true), 200)
			held := 1
			switch mode {
			case "wrong_attempt":
				f.exec("UPDATE runtime_delegation_capacity SET parent_attempt_id=$1 WHERE kind='single'", w.offer.AttemptIdentity.AttemptID)
			case "wrong_actor":
				f.exec("UPDATE runtime_delegation_capacity SET actor_id=$1 WHERE kind='single'", f.stranger)
			case "wrong_deployment":
				f.exec("UPDATE runtime_delegation_capacity SET deployment_id=$1 WHERE kind='single'", uuid.NewString())
			default:
				held = 0
			}
			f.reconcile()
			require.Equal(t, held, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
			require.Equal(t, 1-held, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE NOT active AND released_at IS NOT NULL AND consumed_units=1"))
		})
	}
}

func TestNextBatchSingleUnconfirmedTerminal(t *testing.T) {
	for _, mode := range []string{"no_policy", "cancel", "disabled", "pilot", "authorized", "withdrawn", "attempt_mismatch"} {
		t.Run(mode, func(t *testing.T) {
			var f *batchFixture
			want := 0
			switch mode {
			case "authorized", "withdrawn":
				want = 1
				f = newBatchFixture(t)
				f.begin()
			case "pilot":
				f = newBatchFixture(t)
				f.startRunID(f.actor, f.parent.agent.id, uuid.NewString())
				f.parent.accept("")
			default:
				f = ordinaryDelegationFixture(t)
				if mode == "disabled" {
					f.exec("INSERT INTO runtime_delegation_policy(deployment_id,mode) VALUES ($1,'disabled')", f.cfg.WorkDeploymentID)
				}
			}
			w := f.worker()
			w.connect(runtime.RuntimeDelegatedRunReadFeature)
			require.Equal(t, 202, requestSingle(f.parent, w))
			w.accept("")
			id := w.offer.AttemptIdentity
			if mode == "cancel" {
				rec := f.do(presenceCall{method: "POST", path: "/api/v1/runs/" + id.RunID.String() + "/cancel", token: presenceJWT(t, f.actor), body: batchBody{}})
				require.Equal(t, 200, rec.Code, rec.Body.String())
				call := w.call("commands?runtime_session_id="+w.session.String(), nil)
				call.method = "GET"
				require.Equal(t, 200, f.do(call).Code)
				var cid uuid.UUID
				require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT id FROM run_cancellations WHERE run_id=$1", id.RunID).Scan(&cid))
				w.request("runs/"+id.RunID.String()+"/cancel-ack", batchBody{"cancellation_id": cid, "attempt_identity": id, "cancel_state": "failed", "error_code": "STOP_UNCONFIRMED"}, 200)
			} else {
				failure := w.result(false)
				failure.Error.ErrorCode = "STOP_UNCONFIRMED"
				w.finish(failure, 200)
			}
			if mode == "attempt_mismatch" {
				want = 1
				f.exec("UPDATE runtime_delegation_capacity SET parent_attempt_id=$2 WHERE child_run_id=$1", id.RunID, id.AttemptID)
			}
			if mode == "withdrawn" {
				f.exec("UPDATE runtime_delegation_policy SET mode='disabled'")
				f.exec("UPDATE runtime_delegation_authorizations SET state='revoked',closed_at=clock_timestamp() WHERE state='consumed'")
			}
			f.reconcile()
			f.reconcile()
			require.Equal(t, 1, f.number("SELECT count(*) FROM runs WHERE id=$1 AND status<>'running'", id.RunID))
			require.Equal(t, want, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active AND child_run_id=$1 AND released_at IS NULL", id.RunID))
			require.Equal(t, 1-want, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE NOT active AND child_run_id=$1 AND released_at IS NOT NULL AND consumed_units=1 AND returned_units=0", id.RunID))
			require.Equal(t, 1, f.number("SELECT count(*) FROM run_delegations WHERE child_run_id=$1", id.RunID))
		})
	}
}
