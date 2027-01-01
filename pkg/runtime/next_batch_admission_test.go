package runtime_test

import (
	"net/http/httptest"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestNextBatchOrdinaryParentKeepsOriginalLimits(t *testing.T) {
	for _, scenario := range []string{"no_policy", "outside_pilot", "ordinary_pilot"} {
		t.Run(scenario, func(t *testing.T) {
			f := batchTestCore(t)
			f.exec("TRUNCATE runtime_delegation_policy CASCADE")
			calls := 66
			if scenario != "no_policy" {
				calls = 4
				f.exec("INSERT INTO runtime_delegation_policy(deployment_id,mode,user_cost,global_cost,parent_cost) VALUES($1,'on',3,3,3)", f.cfg.WorkDeploymentID)
				if scenario == "ordinary_pilot" {
					f.exec("INSERT INTO runtime_delegation_pilots(deployment_id,user_id,max_parallel) VALUES ($1,$2,2)", f.cfg.WorkDeploymentID, f.actor)
				}
			}
			f.parent.connect(runtime.RuntimeDelegatedRunReadFeature)
			f.children[0].connect(runtime.RuntimeDelegatedRunReadFeature)
			f.startRunID(f.actor, f.parent.agent.id, uuid.NewString())
			f.parent.accept("")
			for i := range calls {
				rec := f.parent.single(uuid.NewString(), runtime.CallAgentRequest{TargetAgentID: f.children[0].agent.id, Input: batchBody{"message": "ordinary"}}, false)
				require.Equal(t, 202, rec.Code, "single %d: %s", i+1, rec.Body.String())
				f.children[0].accept("")
				f.children[0].finish(f.children[0].result(true), 200)
			}
			f.reconcile()
			require.Zero(t, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
			f.parent.finish(f.parent.result(true), 200)
		})
	}
}

func TestNextBatchCostWindow(t *testing.T) {
	f := newBatchFixture(t)
	f.exec("UPDATE runtime_delegation_policy SET global_cost=2,user_cost=2,parent_cost=2")
	f.begin()
	b := f.delegate()
	for _, w := range f.children {
		w.accept("child")
		w.finish(w.result(true), 200)
	}
	f.reconcile()
	require.Equal(t, "succeeded", f.poll(b)["state"])
	f.parent.finish(f.parent.result(true), 200)
	f.makePlan()
	f.begin()
	f.parent.tool("delegate_batch", f.machine, 429)
	f.exec("UPDATE runtime_delegation_capacity SET reserved_at=reserved_at-interval '23 hours',released_at=released_at-interval '23 hours'")
	f.parent.tool("delegate_batch", f.machine, 429)
	require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_batches"))
	f.exec("UPDATE runtime_delegation_capacity SET reserved_at=reserved_at-interval '2 hours',released_at=released_at-interval '2 hours'")
	next := f.delegate()
	require.Equal(t, "running", next["state"])
	require.Equal(t, 2, f.number("SELECT count(*) FROM runtime_delegation_batches"))
	require.Equal(t, 4, f.number("SELECT sum(consumed_units) FROM runtime_delegation_capacity"))
}

func TestNextBatchIdleParentCannotBlockCurrentRequest(t *testing.T) {
	f := batchTestCore(t)
	f.enable()
	other := *f
	other.actor = insertCreator(t, f.pool)
	other.parent = other.worker()
	other.children = []*batchWorker{other.worker(), other.worker()}
	other.makePlan()
	f.exec("INSERT INTO runtime_delegation_pilots(deployment_id,user_id,max_parallel) VALUES($1,$2,4)", f.cfg.WorkDeploymentID, other.actor)
	for _, child := range other.children {
		other.enableTarget(child)
	}
	for _, g := range []*batchFixture{f, &other} {
		for _, body := range []batchBody{g.machine, g.plan} {
			body["min_parallel"], body["max_parallel"] = 1, 1
		}
		g.parent.connect(batchFeatures(false)...)
		for _, w := range g.children {
			w.connect(batchFeatures(true)...)
		}
		g.begin()
	}
	for _, g := range []*batchFixture{f, &other} {
		first := g.delegate()
		require.Equal(t, "running", batchSlot(first, 0)["state"])
		g.children[0].accept("child")
		g.children[0].finish(g.children[0].result(true), 200)
		g.reconcile()
	}
	next := other.delegate()
	require.Equal(t, "running", batchSlot(next, 1)["state"])
	require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
	require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_slots s JOIN runtime_delegation_capacity c USING(work_ref) WHERE c.actor_id=$1 AND s.state='reserved'", f.actor))
}

func TestNextBatchActiveWaitPreparesRealCreation(t *testing.T) {
	f := newBatchFixture(t)
	f.exec("UPDATE runtime_delegation_policy SET user_slots=2,global_slots=2")
	f.begin()
	held := f.worker()
	held.connect(runtime.RuntimeDelegatedRunReadFeature)
	single := f.parent.single(uuid.NewString(), runtime.CallAgentRequest{TargetAgentID: held.agent.id, Input: batchBody{"message": "unrelated"}}, false)
	require.Equal(t, 202, single.Code, single.Body.String())
	view := f.delegate()
	require.Equal(t, "reserved", view["state"])
	wait := batchBody{"batch_ref": view["batch_ref"], "after_seq": view["next_seq"], "timeout_ms": 5000}
	call := f.parent.toolCall("wait_delegated_batch", wait)
	pending := make(chan *httptest.ResponseRecorder, 1)
	start := time.Now()
	go func() { pending <- f.do(call) }()
	select {
	case <-pending:
		t.Fatal("a strict pair cannot start with one available slot")
	case <-time.After(200 * time.Millisecond):
	}
	held.accept("")
	held.finish(held.result(true), 200)
	f.reconcile()
	current := f.checkTool(<-pending, 200)
	require.Less(t, time.Since(start), 4*time.Second)
	require.Equal(t, "running", current["state"])
	require.Equal(t, 2, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
	for i := range 2 {
		require.Equal(t, "admitted", batchSlot(current, i)["state"])
		require.NotContains(t, batchSlot(current, i), "run_id")
	}
	changed := batchCopy(t, f.machine)
	changed["children"].([]any)[0].(batchBody)["input"].(batchBody)["message"] = "changed"
	f.parent.tool("delegate_batch", changed, 409)
	require.Equal(t, 1, f.number("SELECT count(*) FROM run_delegations"))
	original := f.delegate()
	for i := range 2 {
		require.Equal(t, "running", batchSlot(original, i)["state"])
		require.NotEmpty(t, batchSlot(original, i)["run_id"])
	}
	require.Equal(t, 3, f.number("SELECT count(*) FROM run_delegations"))
	require.Equal(t, batchSlot(original, 0)["run_id"], batchSlot(f.delegate(), 0)["run_id"])
}

func TestNextBatchReadAndZeroWaitDoNotCreate(t *testing.T) {
	f := newBatchFixture(t)
	for _, body := range []batchBody{f.plan, f.machine} {
		body["min_parallel"], body["max_parallel"] = 1, 1
	}
	f.begin()
	view := f.delegate()
	f.children[0].accept("child")
	f.children[0].finish(f.children[0].result(true), 200)
	f.reconcile()
	view = f.poll(view)
	check := f.parent.tool("wait_delegated_batch", batchBody{"batch_ref": view["batch_ref"], "after_seq": view["next_seq"], "timeout_ms": 0}, 200)
	require.Equal(t, "reserved", batchSlot(check, 1)["state"])
	require.Zero(t, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
	require.Equal(t, 1, f.number("SELECT count(*) FROM run_delegations"))
}

func TestNextBatchReceiptTimesUTC(t *testing.T) {
	f := newBatchFixture(t)
	f.begin()
	view := f.delegate()
	for _, w := range f.children {
		w.accept("child")
		w.finish(w.result(true), 200)
	}
	f.reconcile()
	for _, result := range []batchBody{f.poll(view), f.receipt()["batch"].(batchBody)} {
		for i := range f.children {
			item := batchSlot(result, i)
			for _, key := range []string{"started_at", "finished_at"} {
				require.Regexp(t, "Z$", item[key])
				_, err := time.Parse(time.RFC3339Nano, item[key].(string))
				require.NoError(t, err)
			}
		}
	}
}
