package collaboration_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestNextTrackingStableOccurrenceHTTP(t *testing.T) {
	p := newCheckProbe(t, true)
	p.track()
	p.lab.set(1, func(r *checkLabTarget) { r.outcome = "pending" })
	p.poll()
	before := p.deskChecks("L", "mine")
	require.Len(t, before, 1)
	p.poll()
	after := p.deskChecks("L", "mine")
	require.Len(t, after, 1)
	require.Equal(t, before[0]["action_ref"], after[0]["action_ref"])
	require.Equal(t, before[0]["since"], after[0]["since"])
	p.noDisclosure(p.groupAction("tracking.end", "end", reviewJSON{"reason": "completed"}), 409, 422)
	p.count(1, "SELECT count(*) FROM work_check_groups WHERE id=$1 AND ended_at IS NULL", p.group)
}

func TestNextRegressionDeskProofGuardHTTP(t *testing.T) {
	p := newCheckProbe(t, false)
	p.requiredSetup()
	run := p.start()
	p.reconcile()
	p.lab.succeed()
	p.reconcile()
	proof := p.run(run)["proof_ref"].(string)
	check := func(visible bool) {
		t.Helper()
		if visible {
			data := p.deskChecks("O", "mine")
			require.Len(t, data, 1)
			require.Contains(t, data[0]["allowed_actions"], "required.preview")
		} else {
			require.Empty(t, p.deskChecks("O", "mine"))
			require.NotEmpty(t, p.deskChecks("O", "verify"))
			require.NotContains(t, p.groupRead()["available_actions"], "required.preview")
		}
	}
	check(true)
	p.exec("UPDATE work_check_connections SET verified_at=clock_timestamp()-interval '120 seconds' WHERE id=$1", p.connection)
	check(false)
	p.poll()
	check(true)
	p.exec("DELETE FROM work_proof_dependencies WHERE proof_ref=$1 AND scope_id=$2", proof, "local:proof:"+proof)
	check(false)
	p.exec("INSERT INTO work_proof_dependencies(proof_ref,scope_id) VALUES($1,$2)", proof, "local:proof:"+proof)
	check(true)
	p.lab.registry["installations"].([]reviewJSON)[0]["disclosures"] = []string{}
	p.lab.save()
	p.reconcile()
	p.lab.registry["installations"].([]reviewJSON)[0]["disclosures"] = []string{p.lab.disclosure}
	p.lab.save()
	check(false)
}

func TestNextTrackingX66ReceiptHTTP(t *testing.T) {
	p := newCheckProbe(t, true)
	p.track()
	first := p.connection
	p.track()
	second := p.connection
	require.NotEqual(t, first, second)
	p.poll()
	delivery := uuid.NewString()
	for i, conn := range []string{first, second} {
		require.Equal(t, 202, p.lab.hookAt(p.reviewProbe, i, conn, delivery, 0, "pull_request", true))
		require.Equal(t, 202, p.lab.hookAt(p.reviewProbe, 1-i, conn, delivery, 0, "pull_request", true))
		p.count(1, "SELECT count(*) FROM work_check_receipts WHERE connection_ref=$1 AND delivery_id=$2", conn, delivery)
		p.count(1, `SELECT count(*) FROM work_check_groups g JOIN work_check_targets t ON t.group_id=g.id WHERE g.connection_ref=$1 AND t.dirty_seq=t.covered_seq+1`, conn)
	}
	p.lab.revoke(p.reviewProbe, "L", first)
	require.Equal(t, 403, p.lab.hook(p.reviewProbe, first, uuid.NewString(), 0, "pull_request", true))
	p.poll()
	require.Equal(t, true, p.targetRows()[0].(reviewJSON)["can_acknowledge"])
}

func TestNextTrackingPagesAndUnknownSourcesHTTP(t *testing.T) {
	p := newCheckProbe(t, true)
	p.track()
	for _, trial := range []struct{ gap, status string }{{"two_pages", "failed"}, {"late_rejection", "failed"}, {"unknown_app", "indeterminate"}, {"same_start", "indeterminate"}, {"", "passed"}} {
		p.lab.set(0, func(x *checkLabTarget) { x.gap = trial.gap })
		p.poll()
		row := p.targetRows()[0].(reviewJSON)
		require.Equal(t, trial.status, row["checks"], trial.gap)
		require.Equal(t, trial.status == "passed", row["can_acknowledge"])
	}
	gate, release := p.lab.blockAt("/repos/fixtures/alpha/pulls/11/reviews")
	p.exec("UPDATE work_check_targets SET next_check_at=clock_timestamp() WHERE group_id=$1 AND position=1", p.group)
	done := make(chan error, 1)
	go func() { done <- p.lab.pump(p.reviewProbe) }()
	checkRaceGate(t, gate)
	p.lab.set(0, func(x *checkLabTarget) { x.attempt++; x.outcome = "failure" })
	release()
	require.NoError(t, <-done)
	row := p.targetRows()[0].(reviewJSON)
	require.Equal(t, "incomplete", row["freshness"])
	require.Equal(t, false, row["can_acknowledge"])
	p.poll()
	require.Equal(t, "failed", p.targetRows()[0].(reviewJSON)["checks"])
	p.exec("UPDATE work_check_targets SET planned_at=clock_timestamp()-interval '121 seconds' WHERE group_id=$1", p.group)
	require.Equal(t, "stale", p.targetRows()[0].(reviewJSON)["freshness"])
	require.Equal(t, false, p.targetRows()[0].(reviewJSON)["can_acknowledge"])
}
