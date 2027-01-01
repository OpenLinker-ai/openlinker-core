package runtime_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestNextBatchOnlyConfirmedFailures(t *testing.T) {
	f := newBatchFixture(t)
	batchWidth(f, 4, 1)
	receipt := f.begin()
	oldParent := f.parent.offer.AttemptIdentity.RunID
	b := f.delegate()
	ref := b["batch_ref"]
	require.Equal(t, "running", batchSlot(b, 0)["state"])
	for i := 1; i < 4; i++ {
		require.Equal(t, "reserved", batchSlot(b, i)["state"])
	}
	first, blocked := f.children[0], f.children[1]
	first.accept("child")
	f.exec("UPDATE runtime_delegation_targets SET readonly_verified=false WHERE target_agent_id=$1", blocked.agent.id)
	f.reconcile()
	part := f.poll(b)
	require.Equal(t, "denied", batchSlot(part, 1)["state"])
	require.NotContains(t, batchSlot(part, 1), "output")
	require.Equal(t, 1, f.number("SELECT count(*) FROM run_delegations"))
	f.exec("UPDATE runtime_delegation_targets SET readonly_verified=true WHERE target_agent_id=$1", blocked.agent.id)
	for _, change := range []string{"input", "order", "target", "cost", "key", "partial"} {
		body := batchCopy(t, f.machine)
		slots := body["children"].([]any)
		switch change {
		case "input":
			slots[0].(batchBody)["input"] = batchBody{"message": "different"}
		case "order":
			slots[1], slots[2] = slots[2], slots[1]
		case "target":
			slots[2].(batchBody)["target_ref"] = uuid.NewString()
		case "cost":
			slots[2].(batchBody)["cost_cap"] = 2
		case "key":
			body["request_key"] = uuid.NewString()
		case "partial":
			body["children"] = slots[2:]
		}
		code := 409
		if change == "cost" {
			code = 422
		}
		f.parent.tool("delegate_batch", body, code)
	}
	first.finish(first.result(true), 200)
	for i := 2; i < 4; i++ {
		v := f.delegate()
		require.Equal(t, ref, v["batch_ref"])
		require.Equal(t, "succeeded", batchSlot(v, 0)["state"])
		require.Equal(t, "denied", batchSlot(v, 1)["state"])
		require.Equal(t, "running", batchSlot(v, i)["state"])
		w := f.children[i]
		w.accept("child")
		w.finish(w.result(false), 200)
	}
	closed := f.delegate()
	require.Equal(t, "failed", closed["state"])
	for i, want := range []string{"succeeded", "denied", "failed", "failed"} {
		require.Equal(t, want, batchSlot(closed, i)["state"])
	}
	require.Equal(t, batchBody{"summary": "batch-allowed"}, batchSlot(closed, 0)["output"])
	require.Equal(t, 3, f.number("SELECT count(*) FROM run_delegations"))
	require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE batch_ref=$1 AND consumed_units=0 AND returned_units=1 AND released_at IS NOT NULL", ref))
	require.Equal(t, "failed", f.parent.finish(f.parent.result(true), 200)["run_status"])
	f.parent.tool("delegate_batch", f.machine, 409)
	oldMachine := f.machine
	failedPlan := f.plan["children"].([]batchBody)[2:]
	failedInput := oldMachine["children"].([]batchBody)[2:]
	f.children = f.children[2:]
	f.makePlan()
	f.plan["children"] = failedPlan
	f.machine["children"] = failedInput
	replacement := f.begin()
	require.NotEqual(t, receipt["authorization_ref"], replacement["authorization_ref"])
	require.NotEqual(t, receipt["run_id"], replacement["run_id"])
	f.parent.tool("delegate_batch", oldMachine, 409)
	retry := f.delegate()
	require.NotEqual(t, ref, retry["batch_ref"])
	for i, w := range f.children {
		w.accept("child")
		require.Equal(t, failedInput[i]["input"], w.offer.Input)
		w.finish(w.result(true), 200)
	}
	require.Equal(t, "success", f.parent.finish(f.parent.result(true), 200)["run_status"])
	require.Equal(t, 1, f.number("SELECT count(*) FROM runs WHERE id=$1 AND status='failed' AND error_code='child_not_successful'", oldParent))
	require.Equal(t, 2, f.number(`SELECT count(*) FROM runtime_delegation_slots old
		JOIN runtime_delegation_slots fresh ON fresh.target_agent_id=old.target_agent_id
		JOIN runs a ON a.id=old.child_run_id JOIN runs b ON b.id=fresh.child_run_id
		WHERE old.batch_ref=$1 AND fresh.batch_ref=$2 AND old.state='failed' AND fresh.state='succeeded'
		AND a.id<>b.id AND a.input=b.input AND a.status='failed' AND b.status='success'`, ref, retry["batch_ref"]))
	require.Equal(t, 5, f.number("SELECT count(*) FROM run_delegations"))
	require.Zero(t, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
	t.Log("initial=4 success=1 denied=1 verified_failed=2 new_approval=1 new_parent=1 redone=2")
}
