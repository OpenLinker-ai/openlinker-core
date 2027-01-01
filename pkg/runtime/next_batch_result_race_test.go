package runtime_test

import (
	"context"
	"fmt"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func batchResultGate(t *testing.T, f *batchFixture, table string) pgx.Tx {
	t.Helper()
	gate, err := f.pool.Begin(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { _ = gate.Rollback(context.Background()) })
	where := "parent_run_id"
	if table == "runs" {
		where = "id"
	}
	var locked int
	err = gate.QueryRow(t.Context(), "SELECT 1 FROM "+table+" WHERE "+where+"=$1 FOR UPDATE", f.parent.offer.AttemptIdentity.RunID).Scan(&locked)
	require.NoError(t, err)
	return gate
}

func batchAwaitBlocked(t *testing.T, f *batchFixture, n int) {
	t.Helper()
	require.Eventually(t, func() bool {
		return f.number("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock' AND backend_type='client backend'") >= n
	}, 4*time.Second, 10*time.Millisecond)
}

func batchResultRequest(w *batchWorker) presenceCall {
	return w.call("runs/"+w.offer.AttemptIdentity.RunID.String()+"/result", w.result(true))
}

func batchWaitingRequest(f *batchFixture, v batchBody) presenceCall {
	return f.parent.toolCall("wait_delegated_batch", batchBody{"batch_ref": v["batch_ref"], "after_seq": v["next_seq"], "timeout_ms": 3000})
}

func TestNextBatchResultContentionRetry(t *testing.T) {
	for _, role := range []string{"wait", "parent", "child"} {
		t.Run(role, func(t *testing.T) {
			if dsn := os.Getenv("BATCH_TEST_DATABASE_URL"); dsn != "" {
				t.Setenv("BATCH_TEST_DATABASE_URL", dsn+"&lock_timeout=400ms")
			}
			f := newBatchFixture(t)
			f.begin()
			v := f.delegate()
			for _, w := range f.children {
				w.accept("child")
			}
			request := batchWaitingRequest(f, v)
			table := "runs"
			if role == "child" {
				table = "runtime_delegation_authorizations"
				request = batchResultRequest(f.children[0])
			}
			if role == "parent" {
				table = "runtime_delegation_authorizations"
				request = batchResultRequest(f.parent)
			}
			gate := batchResultGate(t, f, table)
			rec := f.do(request)
			require.NoError(t, gate.Rollback(t.Context()))
			require.Equal(t, 503, rec.Code, rec.Body.String())
			detail := decodePresenceObject(t, rec.Body.Bytes())["error"].(batchBody)
			require.Equal(t, true, detail["retryable"])
			require.NotEqual(t, "STALE_LEASE", detail["code"])
			require.Zero(t, f.number("SELECT count(*) FROM run_attempts WHERE result_id IS NOT NULL"))
			for i, w := range f.children {
				r := batchResultRequest(w)
				if i == 0 && role == "child" {
					r = request
				}
				reply := f.do(r)
				require.Equal(t, 200, reply.Code, reply.Body.String())
			}
			if role == "wait" {
				f.checkTool(f.do(request), 200)
			}
			if role != "parent" {
				request = batchResultRequest(f.parent)
			}
			ack := f.checkTool(f.do(request), 200)
			require.Equal(t, "success", ack["run_status"])
		})
	}
}

func TestNextBatchWaitWithConcurrentResults(t *testing.T) {
	for _, width := range []int{2, 3, 4} {
		t.Run(fmt.Sprint(width), func(t *testing.T) {
			f := newBatchFixture(t)
			f.exec("UPDATE runtime_delegation_policy SET global_cost=500,user_cost=500")
			for len(f.children) < width {
				w := f.worker()
				w.connect(batchFeatures(true)...)
				f.children = append(f.children, w)
				f.enableTarget(w)
			}
			deadlocks := func() int { return f.number("SELECT deadlocks FROM pg_stat_database WHERE datname=current_database()") }
			for _, order := range []string{"child_first", "parent_first", "free"} {
				t.Run(order, func(t *testing.T) {
					prior := deadlocks()
					rounds := 1
					if order == "free" {
						rounds = 100
					}
					for round := range rounds {
						if round%5 == 0 {
							f.parent.connect(batchFeatures(false)...)
							for _, w := range f.children {
								w.connect(batchFeatures(true)...)
							}
						}
						f.makePlan()
						for _, body := range []batchBody{f.machine, f.plan} {
							body["min_parallel"], body["max_parallel"] = width, width
						}
						f.begin()
						view := f.delegate()
						requests := []presenceCall{batchWaitingRequest(f, view)}
						for _, w := range f.children {
							w.accept("child")
							requests = append(requests, batchResultRequest(w))
						}
						responses := make([]*httptest.ResponseRecorder, len(requests))
						done := make(chan int, len(requests))
						start := make(chan struct{})
						launch := func(i int) { go func() { <-start; responses[i] = f.do(requests[i]); done <- i }() }
						if order == "free" {
							for i := range requests {
								launch(i)
							}
							close(start)
						} else {
							gate := batchResultGate(t, f, "runtime_delegation_authorizations")
							first := 0
							if order == "child_first" {
								first = 1
							}
							launch(first)
							close(start)
							batchAwaitBlocked(t, f, 1)
							for i := range requests {
								if i != first {
									launch(i)
								}
							}
							batchAwaitBlocked(t, f, len(requests))
							require.NoError(t, gate.Commit(t.Context()))
						}
						for range requests {
							<-done
						}
						for i, rec := range responses {
							require.Equal(t, 200, rec.Code, "round %d request %d: %s", round, i, rec.Body.String())
							if i > 0 {
								require.Equal(t, "success", decodePresenceObject(t, rec.Body.Bytes())["run_status"])
							}
						}
						require.Equal(t, "success", f.parent.finish(f.parent.result(true), 200)["run_status"])
						require.Equal(t, width, f.number(`SELECT count(*) FROM runtime_delegation_slots s JOIN runtime_delegation_capacity c USING(work_ref,batch_ref)
							JOIN run_attempts a ON a.id=s.child_attempt_id AND a.run_id=s.child_run_id
							WHERE s.batch_ref=$1 AND s.state='succeeded' AND a.result_id IS NOT NULL AND a.outcome='success'
							AND c.consumed_units=1 AND NOT c.active AND c.released_at IS NOT NULL`, view["batch_ref"]))
					}
					diff := deadlocks() - prior
					t.Logf("order=%s width=%d rounds=%d waits=%d successful_first_results=%d deadlocks=%d", order, width, rounds, rounds, width*rounds, diff)
					require.Zero(t, diff)
				})
			}
		})
	}
}
