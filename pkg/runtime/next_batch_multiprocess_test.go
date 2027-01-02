package runtime_test

import (
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func batchCompete(t *testing.T, groups []*batchFixture, target *batchWorker, first int) [3]*httptest.ResponseRecorder {
	t.Helper()
	f := groups[0]
	var replies [3]*httptest.ResponseRecorder
	done := make(chan int, 3)
	start := make(chan struct{})
	send := func(i int) {
		<-start
		parent := groups[i].parent
		if i == 2 {
			replies[i] = parent.single(uuid.NewString(), runtime.CallAgentRequest{TargetAgentID: target.agent.id, Input: batchBody{"message": "single"}}, false)
		} else {
			replies[i] = parent.f.do(parent.toolCall("delegate_batch", groups[i].machine))
		}
		done <- i
	}
	if first < 0 {
		for i := range groups {
			go send(i)
		}
		close(start)
	} else {
		gate := batchWriteGate(f, "SELECT pg_advisory_xact_lock(182086,134)")
		close(start)
		for step := range groups {
			go send((first + step) % len(groups))
			batchAwaitBlocked(t, f, step+1)
		}
		require.NoError(t, gate.Commit(t.Context()))
	}
	for range groups {
		select {
		case <-done:
		case <-time.After(12 * time.Second):
			t.Fatal("single or batch did not return")
		}
	}
	return replies
}

func TestNextBatchCrossCoreLastSlot(t *testing.T) {
	for i, order := range []string{"first_group", "second_group", "single", "free"} {
		t.Run(order, func(t *testing.T) {
			f := newBatchFixture(t)
			f.exec("UPDATE runtime_delegation_policy SET global_slots=1,user_slots=1,global_cost=500,user_cost=500")
			replica := startBatchReplica(t, "compete")
			g := replica.peer(f, false)
			h := batchPeer(f, true)
			groups := []*batchFixture{f, g, h}
			one := h.worker()
			one.connect(runtime.RuntimeDelegatedRunReadFeature)
			require.Equal(t, 2, f.number("SELECT count(DISTINCT attached_core_instance_id) FROM runtime_sessions WHERE runtime_session_id IN ($1,$2)", f.parent.session, g.parent.session))
			batchWidth(g, 2, 1)
			g.exec("UPDATE runtime_delegation_targets SET readonly_verified=false WHERE target_agent_id=$1", g.children[1].agent.id)
			g.post("delegation-previews", g.plan, 409)
			g.requireNoWork()
			g.exec("UPDATE runtime_delegation_targets SET readonly_verified=true WHERE target_agent_id=$1", g.children[1].agent.id)
			rounds, first := 1, i
			if order == "free" {
				rounds, first = 100, -1
			}
			deadlocks := func() int { return f.number("SELECT deadlocks FROM pg_stat_database WHERE datname=current_database()") }
			base := deadlocks()
			var wins [3]int
			for round := range rounds {
				if round > 0 && round%10 == 0 {
					for i, group := range groups {
						groups[i] = batchPeer(group, true)
					}
					one = groups[2].worker()
				}
				parents := make([]uuid.UUID, len(groups))
				for j, group := range groups {
					if round%5 == 0 {
						group.parent.connect(batchFeatures(false)...)
						for _, child := range group.children {
							child.connect(batchFeatures(true)...)
						}
					}
					batchWidth(group, 2, 1)
					group.begin()
					parents[j] = group.parent.offer.AttemptIdentity.RunID
				}
				if round%5 == 0 {
					one.connect(runtime.RuntimeDelegatedRunReadFeature)
				}
				responses := batchCompete(t, groups, one, first)
				winner := -1
				worker := one
				for j, group := range groups {
					reply := responses[j]
					if j == 2 {
						require.Contains(t, []int{202, 429}, reply.Code, reply.Body.String())
						if reply.Code == 429 {
							continue
						}
					} else {
						v := group.checkTool(reply, 200)
						require.Equal(t, "reserved", batchSlot(v, 1)["state"])
						if v["state"] == "reserved" {
							require.Equal(t, "reserved", batchSlot(v, 0)["state"])
							continue
						}
						require.Equal(t, "running", batchSlot(v, 0)["state"])
						worker = group.children[0]
					}
					require.Equal(t, -1, winner)
					winner = j
				}
				require.NotEqual(t, -1, winner)
				if first >= 0 {
					require.Equal(t, first, winner)
				}
				wins[winner]++
				require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
				require.Equal(t, 1, f.number(`SELECT count(*) FROM runtime_delegation_capacity c
					JOIN run_delegations d ON d.child_run_id=c.child_run_id AND d.parent_run_id=c.parent_run_id
					JOIN runs r ON r.id=d.child_run_id WHERE c.active AND c.parent_run_id=$1 AND c.consumed_units=1
					AND r.agent_id=$2 AND r.status='running' AND c.released_at IS NULL`, parents[winner], worker.agent.id))
				require.Equal(t, 1, f.number("SELECT count(*) FROM run_delegations WHERE parent_run_id=ANY($1::uuid[])", parents))
				role := "child"
				if winner == 2 {
					role = ""
				}
				worker.accept(role)
				unconfirmed := round == rounds-1
				result := worker.result(!unconfirmed)
				if unconfirmed {
					result.Error.ErrorCode = "STOP_UNCONFIRMED"
				}
				worker.finish(result, 200)
				for _, group := range groups {
					group.cancelParent()
					group.parent.stopped()
				}
				f.reconcile()
				f.reconcile()
				held := 0
				if unconfirmed {
					held = 1
				}
				require.Equal(t, held, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
				require.Equal(t, 1, f.number("SELECT sum(consumed_units) FROM runtime_delegation_capacity WHERE parent_run_id=ANY($1::uuid[])", parents))
				require.Equal(t, 0, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE parent_run_id=ANY($1::uuid[]) AND consumed_units+returned_units<>cost_units", parents))
				require.Equal(t, held, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE parent_run_id=ANY($1::uuid[]) AND kind<>'group' AND released_at IS NULL", parents))
			}
			t.Logf("order=%s cores=2 rounds=%d group1=%d group2=%d single=%d pending_stop=1 deadlocks=%d", order, rounds, wins[0], wins[1], wins[2], deadlocks()-base)
			require.Equal(t, base, deadlocks())
		})
	}
}
