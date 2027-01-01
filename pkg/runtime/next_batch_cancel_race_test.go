package runtime_test

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func batchWidth(f *batchFixture, n, width int) {
	f.t.Helper()
	for len(f.children) < n {
		w := f.worker()
		w.connect(batchFeatures(true)...)
		f.children = append(f.children, w)
		f.enableTarget(w)
	}
	f.makePlan()
	for _, b := range []batchBody{f.machine, f.plan} {
		b["min_parallel"], b["max_parallel"] = width, width
	}
}

func batchCancelRequest(f *batchFixture) presenceCall {
	return presenceCall{method: "POST", path: "/api/v1/runs/" + f.parent.offer.AttemptIdentity.RunID.String() + "/cancel", token: presenceJWT(f.t, f.actor), body: batchBody{}}
}

func batchWriteGate(f *batchFixture, query string) pgx.Tx {
	t := f.t
	t.Helper()
	tx, err := f.pool.Begin(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	_, err = tx.Exec(t.Context(), query)
	require.NoError(t, err)
	return tx
}

func batchUnconfirmed(w *batchWorker) {
	f := w.f
	t := f.t
	t.Helper()
	id := w.offer.AttemptIdentity
	command := w.call("commands?runtime_session_id="+w.session.String(), nil)
	command.method = "GET"
	require.Equal(t, 200, f.do(command).Code)
	var cancellation uuid.UUID
	require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT id FROM run_cancellations WHERE run_id=$1 AND target_attempt_id=$2", id.RunID, id.AttemptID).Scan(&cancellation))
	w.request("runs/"+id.RunID.String()+"/cancel-ack", batchBody{"cancellation_id": cancellation, "attempt_identity": id, "cancel_state": "failed", "error_code": "STOP_UNCONFIRMED"}, 200)
}

func batchCancelRace(f *batchFixture, order string) {
	t := f.t
	t.Helper()
	requests := []presenceCall{batchCancelRequest(f), f.parent.toolCall("delegate_batch", f.machine)}
	arrived := make(chan int, 2)
	var responses [2]*httptest.ResponseRecorder
	start := make(chan struct{})
	send := func(i int) {
		<-start
		responses[i] = f.do(requests[i])
		arrived <- i
	}
	if order == "free" {
		go send(0)
		go send(1)
		close(start)
	} else {
		statement, first := "LOCK TABLE run_cancellations IN SHARE MODE", 0
		if order == "create_first" {
			statement, first = "LOCK TABLE run_delegations IN SHARE MODE", 1
		}
		gate := batchWriteGate(f, statement)
		close(start)
		go send(first)
		batchAwaitBlocked(t, f, 1)
		go send(1 - first)
		batchAwaitBlocked(t, f, 2)
		require.NoError(t, gate.Commit(t.Context()))
	}
	for range 2 {
		select {
		case <-arrived:
		case <-time.After(12 * time.Second):
			t.Fatal("cancellation or last creation did not return")
		}
	}
	require.Equal(t, 200, responses[0].Code, responses[0].Body.String())
	require.Contains(t, []int{200, 409}, responses[1].Code, responses[1].Body.String())
}

func TestNextBatchCancelLastSlot(t *testing.T) {
	for _, order := range []string{"cancel_first", "create_first", "free"} {
		t.Run(order, func(t *testing.T) {
			f := newBatchFixture(t)
			f.exec("UPDATE runtime_delegation_policy SET global_cost=500,user_cost=500")
			other := f.worker()
			other.connect()
			unrelated := f.startRunID(f.actor, other.agent.id, uuid.NewString())
			deadlocks := func() int { return f.number("SELECT deadlocks FROM pg_stat_database WHERE datname=current_database()") }
			before := deadlocks()
			rounds := 1
			if order == "free" {
				rounds = 100
			}
			sealed, created := 0, 0
			for round := range rounds {
				if round > 0 && round%10 == 0 {
					f = batchPeer(f, true)
				}
				if round%5 == 0 {
					f.parent.connect(batchFeatures(false)...)
					for _, w := range f.children {
						w.connect(batchFeatures(true)...)
					}
				}
				batchWidth(f, 3, 2)
				f.begin()
				b := f.delegate()
				ref := b["batch_ref"]
				parent := f.parent.offer.AttemptIdentity.RunID
				require.Equal(t, "reserved", batchSlot(b, 2)["state"])
				first, pending := f.children[0], f.children[1]
				first.accept("child")
				pending.accept("child")
				first.finish(first.result(true), 200)
				beforeCancel := f.poll(b)
				require.Equal(t, "succeeded", batchSlot(beforeCancel, 0)["state"])
				require.Equal(t, "running", batchSlot(beforeCancel, 1)["state"])
				require.Equal(t, "reserved", batchSlot(beforeCancel, 2)["state"])
				batchCancelRace(f, order)
				f.parent.stopped()
				f.reconcile()
				f.reconcile()
				require.Equal(t, 1, f.number("SELECT count(*) FROM runs WHERE id=$1 AND status='canceled'", parent))
				n := f.number("SELECT count(*) FROM run_delegations WHERE parent_run_id=$1", parent)
				require.Contains(t, []int{2, 3}, n)
				if n == 2 {
					sealed++
				} else {
					created++
				}
				if order == "cancel_first" {
					require.Equal(t, 2, n)
				}
				if order == "create_first" {
					require.Equal(t, 3, n)
				}
				require.Equal(t, n-1, f.number(`SELECT count(*) FROM runtime_delegation_slots s JOIN runs r ON r.id=s.child_run_id
					JOIN run_cancellations c ON c.run_id=r.id AND c.id=r.cancel_request_id
					WHERE s.batch_ref=$1 AND r.status='canceled' AND s.ordinal>1`, ref))
				require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE batch_ref=$1 AND active AND child_run_id=$2 AND released_at IS NULL", ref, pending.offer.AttemptIdentity.RunID))
				require.Equal(t, 1, f.number("SELECT count(*) FROM runs WHERE id=$1 AND status='running'", unrelated))
				f.parent.tool("delegate_batch", f.machine, 409)
				unconfirmed := round == rounds-1
				if unconfirmed {
					batchUnconfirmed(pending)
				} else {
					pending.stopped()
				}
				f.reconcile()
				f.reconcile()
				require.Equal(t, n, f.number("SELECT count(*) FROM run_delegations WHERE parent_run_id=$1", parent))
				require.Equal(t, n, f.number("SELECT sum(consumed_units) FROM runtime_delegation_capacity WHERE batch_ref=$1", ref))
				require.Equal(t, 3-n, f.number("SELECT sum(returned_units) FROM runtime_delegation_capacity WHERE batch_ref=$1", ref))
				active := 0
				if unconfirmed {
					active = 1
					require.Equal(t, true, f.receipt()["pending_stop"])
					require.Equal(t, 1, f.number("SELECT count(*) FROM run_cancellations WHERE run_id=$1 AND state='failed' AND error_code='STOP_UNCONFIRMED'", pending.offer.AttemptIdentity.RunID))
				}
				require.Equal(t, active, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE batch_ref=$1 AND active", ref))
				require.Equal(t, 3-active, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE kind='slot' AND batch_ref=$1 AND NOT active AND released_at IS NOT NULL", ref))
			}
			t.Logf("order=%s rounds=%d sealed_before_creation=%d created_before_cancellation=%d deadlocks=%d", order, rounds, sealed, created, deadlocks()-before)
			require.Equal(t, before, deadlocks())
		})
	}
}
