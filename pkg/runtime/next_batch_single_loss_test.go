package runtime_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func TestNextBatchOrdinaryLeaseExpiryEvidence(t *testing.T) {
	f := batchTestCore(t)
	f.exec("TRUNCATE runtime_delegation_policy CASCADE")
	f.exec("INSERT INTO runtime_delegation_policy(deployment_id,mode) VALUES($1,'on')", f.cfg.WorkDeploymentID)
	t.Cleanup(func() { f.cleanup("TRUNCATE runtime_delegation_policy CASCADE") })
	require.Equal(t, 4, f.number("SELECT user_slots FROM runtime_delegation_policy"))
	require.Zero(t, f.number("SELECT count(*) FROM runtime_delegation_pilots"))
	f.exec("INSERT INTO runtime_delegation_pilots(deployment_id,user_id,max_parallel) VALUES($1,$2,2)", f.cfg.WorkDeploymentID, f.actor)
	f.parent.connect(runtime.RuntimeDelegatedRunReadFeature)
	f.startRunID(f.actor, f.parent.agent.id, uuid.NewString())
	f.parent.accept("")
	checkSingleLeaseExpiry(t, f, false)
}

func TestNextBatchAuthorizedSingleLeaseExpiryEvidence(t *testing.T) {
	f := newBatchFixture(t)
	f.exec("UPDATE runtime_delegation_policy SET global_slots=4,user_slots=4")
	f.begin()
	checkSingleLeaseExpiry(t, f, true)
}

func TestNextBatchOrdinaryConcurrencyScope(t *testing.T) {
	for _, mode := range []string{"outside", "pilot", "shared_global", "unsettled", "withdrawn"} {
		t.Run(mode, func(t *testing.T) {
			var f *batchFixture
			switch mode {
			case "unsettled", "withdrawn":
				f = newBatchFixture(t)
				f.exec("UPDATE runtime_delegation_policy SET user_slots=4")
				f.begin()
				w := f.worker()
				w.connect(runtime.RuntimeDelegatedRunReadFeature)
				require.Equal(t, 202, requestSingle(f.parent, w))
				w.accept("")
				failure := w.result(false)
				failure.Error.ErrorCode = "STOP_UNCONFIRMED"
				w.finish(failure, 200)
				f.parent.finish(f.parent.result(true), 200)
				f.exec("UPDATE runtime_delegation_pilots SET enabled=false")
				if mode == "withdrawn" {
					f.exec("UPDATE runtime_delegation_policy SET mode='disabled'")
				}
				f.reconcile()
				f.startRunID(f.actor, f.parent.agent.id, uuid.NewString())
				f.parent.accept("")
			default:
				f = ordinaryDelegationFixture(t)
				f.exec("INSERT INTO runtime_delegation_policy(deployment_id,mode) VALUES ($1,'on')", f.cfg.WorkDeploymentID)
				t.Cleanup(func() { f.cleanup("TRUNCATE runtime_delegation_policy CASCADE") })
				if mode == "pilot" {
					f.exec("INSERT INTO runtime_delegation_pilots(deployment_id,user_id,max_parallel) VALUES ($1,$2,2)", f.cfg.WorkDeploymentID, f.actor)
				}
				if mode == "shared_global" {
					f.exec("UPDATE runtime_delegation_policy SET global_slots=5")
				}
			}
			limit := map[string]int{"outside": 6, "pilot": 4, "shared_global": 5, "unsettled": 3, "withdrawn": 3}[mode]
			for i := range 6 {
				w := f.worker()
				w.connect(runtime.RuntimeDelegatedRunReadFeature)
				want := 202
				if i >= limit {
					want = 429
				}
				require.Equal(t, want, requestSingle(f.parent, w), "request %d", i+1)
			}
		})
	}
}

func checkSingleLeaseExpiry(t *testing.T, f *batchFixture, approved bool) {
	t.Helper()
	workers := []*batchWorker{f.worker(), f.worker(), f.worker(), f.worker()}
	extra := f.worker()
	extra.connect(runtime.RuntimeDelegatedRunReadFeature)
	restore := f.services.RuntimeController.UseBatchLeaseForTesting(2 * time.Second)
	defer restore()
	submit := func(w *batchWorker) int {
		return f.parent.single(uuid.NewString(), runtime.CallAgentRequest{TargetAgentID: w.agent.id, Input: batchBody{"message": "ordinary"}}, false).Code
	}
	var ids []uuid.UUID
	for _, w := range workers {
		w.connect(runtime.RuntimeDelegatedRunReadFeature)
		require.Equal(t, 202, submit(w))
		w.accept("")
		ids = append(ids, w.offer.AttemptIdentity.RunID)
	}
	reconcile := runtime.NewRuntimeDeadlineReconciler(f.pool, nil)
	pending := workers
	for round := range 3 {
		require.Eventually(t, func() bool {
			return f.number("SELECT count(*) FROM runs WHERE id=ANY($1::uuid[]) AND status='running' AND lease_expires_at<=clock_timestamp()", ids) == len(pending)
		}, 5*time.Second, 40*time.Millisecond)
		_, err := reconcile.ReconcileBatch(t.Context(), 20)
		require.NoError(t, err)
		f.reconcile()
		requeued := f.number("SELECT count(*) FROM runs WHERE id=ANY($1::uuid[]) AND dispatch_state='retry_wait' AND status='running'", ids)
		ended := f.number("SELECT count(*) FROM runs WHERE id=ANY($1::uuid[]) AND status<>'running'", ids)
		lost := f.number("SELECT count(*) FROM run_attempts WHERE run_id=ANY($1::uuid[]) AND outcome='lease_expired'", ids)
		active := f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active AND kind='single' AND released_at IS NULL AND consumed_units=cost_units")
		t.Logf("approved=%t round=%d expired_attempts=%d retry_wait=%d terminal=%d active=%d", approved, round+1, lost, requeued, ended, active)
		if approved || ended == 0 {
			require.Equal(t, 4, active)
			require.Equal(t, 429, submit(extra))
		} else {
			require.Equal(t, 4-ended, active)
		}
		if round == 2 {
			require.Equal(t, 4, ended)
			require.Equal(t, 3, f.number("SELECT count(*) FROM runs WHERE id=ANY($1::uuid[]) AND error_code='RUNTIME_RETRY_EXHAUSTED'", ids))
			break
		}
		require.Equal(t, len(pending), requeued)
		require.Eventually(t, func() bool {
			return f.number("SELECT count(*) FROM runs WHERE id=ANY($1::uuid[]) AND dispatch_state='retry_wait' AND next_attempt_at<=clock_timestamp()", ids) == len(pending)
		}, 5*time.Second, 30*time.Millisecond)
		for _, w := range pending {
			w.accept("")
		}
		if round == 0 {
			pending[0].finish(pending[0].result(true), 200)
			pending = pending[1:]
		}
	}
	for _, id := range ids {
		e, err := runtime.ClassifyWorkflowChildStop(t.Context(), f.pool, id)
		require.NoError(t, err)
		require.Equal(t, runtime.WorkflowChildStopUnconfirmed, e.State)
		require.True(t, e.RunTerminal)
		require.Equal(t, "attempt_lease_expired", e.Reason)
	}
	f.reconcile()
	expected := 0
	if approved {
		expected = 4
	}
	require.Equal(t, expected, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active AND kind='single' AND released_at IS NULL"))
	require.Equal(t, 4, f.number("SELECT sum(consumed_units) FROM runtime_delegation_capacity WHERE kind='single' AND returned_units=0"))
	require.Equal(t, 1, f.number("SELECT count(*) FROM runs WHERE id=ANY($1::uuid[]) AND status='success'", ids))
	require.Equal(t, 4, f.number("SELECT count(*) FROM run_delegations"))
	require.Equal(t, 0, f.number("SELECT count(*) FROM run_cancellations WHERE state='stopped'"))
	require.Equal(t, 0, f.number("SELECT count(*) FROM runtime_sessions WHERE agent_id IN (SELECT agent_id FROM runs WHERE id=ANY($1::uuid[])) AND inflight<>0", ids))
	if !approved {
		require.Equal(t, 202, submit(extra))
		require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
		require.Equal(t, 5, f.number("SELECT count(*) FROM run_delegations"))
	}
}
