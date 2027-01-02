package runtime_test

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func batchPeer(f *batchFixture, sameActor bool) *batchFixture {
	g := *f
	if !sameActor {
		g.actor = insertCreator(f.t, f.pool)
		f.exec("INSERT INTO runtime_delegation_pilots(deployment_id,user_id,max_parallel) VALUES($1,$2,4)", f.cfg.WorkDeploymentID, g.actor)
	}
	g.parent = g.worker()
	g.children = []*batchWorker{g.worker(), g.worker()}
	g.makePlan()
	g.parent.connect(batchFeatures(false)...)
	for _, child := range g.children {
		g.enableTarget(child)
		child.connect(batchFeatures(true)...)
	}
	return &g
}

func TestNextBatchLiveQueueOrder(t *testing.T) {
	for _, scenario := range []string{"same_actor_earlier_approval", "other_actor_rotation"} {
		t.Run(scenario, func(t *testing.T) {
			f := newBatchFixture(t)
			f.exec("UPDATE runtime_delegation_policy SET global_slots=1,user_slots=1")
			other := batchPeer(f, scenario == "same_actor_earlier_approval")
			for _, g := range []*batchFixture{f, other} {
				for _, body := range []batchBody{g.machine, g.plan} {
					body["min_parallel"], body["max_parallel"] = 1, 1
				}
				g.begin()
				view := g.delegate()
				require.Equal(t, "running", batchSlot(view, 0)["state"])
				g.children[0].accept("child")
				g.children[0].finish(g.children[0].result(true), 200)
				g.reconcile()
			}
			require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_queue WHERE last_actor_id=$1", other.actor))
			require.Zero(t, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
			gate, err := f.pool.Begin(t.Context())
			require.NoError(t, err)
			defer gate.Rollback(context.Background())
			_, err = gate.Exec(t.Context(), "SELECT pg_advisory_xact_lock(182086,134)")
			require.NoError(t, err)
			waiting := func(g *batchFixture, position int) <-chan *httptest.ResponseRecorder {
				call := g.parent.toolCall("delegate_batch", g.machine)
				result := make(chan *httptest.ResponseRecorder, 1)
				go func() { result <- g.do(call) }()
				require.Eventually(t, func() bool {
					return f.number(`SELECT count(*) FROM pg_catalog.pg_locks WHERE locktype='advisory' AND objsubid=2 AND NOT granted
						AND classid=182086 AND objid=134 AND database=(SELECT oid FROM pg_catalog.pg_database WHERE datname=current_database())`) == position
				}, 3*time.Second, 10*time.Millisecond)
				return result
			}
			later := waiting(other, 1)
			early := waiting(f, 2)
			require.NoError(t, gate.Commit(t.Context()))
			require.Equal(t, "reserved", batchSlot(other.checkTool(<-later, 200), 1)["state"])
			require.Equal(t, "running", batchSlot(f.checkTool(<-early, 200), 1)["state"])
			require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
			require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_queue WHERE last_actor_id=$1", f.actor))
		})
	}
}

func TestNextBatchUnsettledCostsSurviveWindow(t *testing.T) {
	f := newBatchFixture(t)
	f.exec("UPDATE runtime_delegation_policy SET global_cost=2,user_cost=2,parent_cost=2")
	other := batchPeer(f, false)
	f.begin()
	view := f.delegate()
	for _, w := range f.children {
		w.accept("child")
	}
	f.exec("UPDATE runtime_delegation_capacity SET reserved_at=reserved_at-interval '25 hours'")
	other.begin()
	other.parent.tool("delegate_batch", other.machine, 429)
	require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_batches"))
	require.Equal(t, 2, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active AND released_at IS NULL"))
	for _, w := range f.children {
		w.finish(w.result(true), 200)
	}
	f.reconcile()
	require.Equal(t, "succeeded", f.poll(view)["state"])
	require.Equal(t, "running", other.delegate()["state"])
	require.Equal(t, 4, f.number("SELECT sum(consumed_units) FROM runtime_delegation_capacity"))
}

func TestNextBatchOrdinaryChargesDoNotConsumePilotCosts(t *testing.T) {
	f := newBatchFixture(t)
	f.exec("UPDATE runtime_delegation_policy SET global_cost=2,user_cost=2,parent_cost=2")
	ordinary := batchPeer(f, true)
	ordinary.startRunID(f.actor, ordinary.parent.agent.id, uuid.NewString())
	ordinary.parent.accept("")
	w := ordinary.children[0]
	rec := ordinary.parent.single(uuid.NewString(), runtime.CallAgentRequest{TargetAgentID: w.agent.id, Input: batchBody{"message": "ordinary"}}, false)
	require.Equal(t, 202, rec.Code, rec.Body.String())
	w.accept("")
	w.finish(w.result(true), 200)
	ordinary.parent.finish(ordinary.parent.result(true), 200)
	f.reconcile()
	f.begin()
	require.Equal(t, "running", f.delegate()["state"])
	require.Equal(t, 3, f.number("SELECT sum(consumed_units) FROM runtime_delegation_capacity"))
}
