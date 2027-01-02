package collaboration_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func (p *checkProbe) deskChecks(who, lane string) []reviewJSON {
	p.t.Helper()
	page := p.read(who, "/desk?source=checks&lane="+lane, 200)
	rows := []reviewJSON{}
	for _, raw := range page["groups"].([]any) {
		for _, entry := range raw.(reviewJSON)["actions"].([]any) {
			a := entry.(reviewJSON)
			if a["source"] == "checks" {
				rows = append(rows, a)
			}
		}
	}
	return rows
}

func TestNextTrackingDeskOwnershipHTTP(t *testing.T) {
	p := newCheckProbe(t, true)
	p.track()
	p.lab.set(1, func(r *checkLabTarget) { r.outcome = "pending" })
	p.poll()
	mine := p.deskChecks("L", "mine")
	require.Len(t, mine, 1)
	row := mine[0]
	require.Equal(t, "checks", row["route_kind"])
	require.Equal(t, p.group, row["object_ref"])
	require.Contains(t, row["allowed_actions"], "tracking.acknowledge")
	target := row["target"].(reviewJSON)
	require.Equal(t, p.targetRows()[0].(reviewJSON)["target_ref"], target["target_ref"])
	require.Equal(t, p.targetRows()[0].(reviewJSON)["observation_ref"], target["observation_ref"])
	require.Empty(t, p.deskChecks("outside", "mine"))
	require.Empty(t, p.deskChecks("O", "mine"))
	raw, e := json.Marshal(row)
	require.NoError(t, e)
	require.NotContains(t, string(raw), p.connection)
	require.NotContains(t, string(raw), "fixtures/alpha")
	route := "/desk/actions/" + row["action_ref"].(string)
	p.read("O", route, 404)
	p.read("L", route, 200)
	p.actNext(p.ack(target, nil), 200)
	require.Empty(t, p.deskChecks("L", "mine"))
	require.NotEmpty(t, p.deskChecks("L", "waiting"))
	p.read("L", route, 404)
	p.write(reviewWrite{"L", "term.end", p.path + "/terms/" + p.term["L"] + "/end", "T1", reviewJSON{"item_id": p.item, "term_id": p.term["L"]}, reviewJSON{"actor_term": p.term["L"], "reason_code": "leave"}}, 200)
	p.count(1, "SELECT count(*) FROM work_check_groups WHERE id=$1 AND ended_at IS NOT NULL", p.group)
	p.read("L", p.route, 404)
	require.Empty(t, p.deskChecks("L", "waiting"))
}

func TestNextRegressionDeskUnclearHTTP(t *testing.T) {
	p := newCheckProbe(t, false)
	p.requiredSetup()
	run := p.start()
	p.lab.change("lost_create")
	p.reconcile()
	rows := p.deskChecks(p.who, "verify")
	require.Len(t, rows, 1)
	require.Equal(t, run, rows[0]["verify"].(reviewJSON)["run_ref"])
	require.Contains(t, rows[0]["allowed_actions"], "regression.stop")
	p.lab.change("missing")
	p.exec("UPDATE work_regression_runs SET unknown_at=clock_timestamp()-interval '25 hours' WHERE id=$1", run)
	p.reconcile()
	p.count(1, "SELECT count(*) FROM work_regression_runs WHERE id=$1 AND cleared_at IS NULL AND escalated_at IS NOT NULL AND reviewed_at IS NOT NULL", run)
	p.lab.change("")
	p.stop(run)
	p.reconcile()
	require.Empty(t, p.deskChecks(p.who, "verify"))
}

func TestNextTrackingActiveReconcileHTTP(t *testing.T) {
	p := newCheckProbe(t, true)
	p.track()
	require.Eventually(t, func() bool {
		var n int
		e := p.pool.QueryRow(t.Context(), "SELECT count(*) FROM work_check_targets WHERE group_id=$1 AND freshness='current' AND dirty_seq=covered_seq", p.group).Scan(&n)
		return e == nil && n == 2
	}, 12*time.Second, 100*time.Millisecond)
	p.lab.set(0, func(r *checkLabTarget) { r.outcome = "failure"; r.attempt++ })
	p.exec("UPDATE work_check_targets SET next_check_at=clock_timestamp()-interval '1 second' WHERE group_id=$1", p.group)
	require.Eventually(t, func() bool {
		var n int
		e := p.pool.QueryRow(t.Context(), "SELECT count(*) FROM work_check_targets WHERE group_id=$1 AND freshness='current' AND snapshot->>'checks'='failed'", p.group).Scan(&n)
		return e == nil && n == 1
	}, 12*time.Second, 100*time.Millisecond)
	p.count(0, "SELECT count(*) FROM work_check_receipts WHERE connection_ref=$1", p.connection)
}

func (p *checkProbe) detachedRegression() string {
	t := p.t
	t.Helper()
	p.requiredSetup()
	run := p.start()
	p.reconcile()
	p.lab.change("stop_pending")
	rev := p.get("O", p.path, 200)["revision"].(string)
	p.write(reviewWrite{"O", "item.cancel", p.path + "/cancel", rev, reviewJSON{"item_id": p.item}, reviewJSON{"owner_term": p.term["O"], "reason_code": "no_longer_needed"}}, 200)
	p.reconcile()
	p.count(1, "SELECT count(*) FROM work_regression_runs WHERE id=$1 AND status='stop_requested' AND cleared_at IS NULL AND NOT applicable", run)
	p.exec("UPDATE work_items SET body_until=clock_timestamp(),hold_until=clock_timestamp()+interval '5 days' WHERE id=$1", p.item)
	p.get("O", p.path, 410)
	require.NoError(t, p.lab.worker.Tick(t.Context()))
	p.count(0, "SELECT count(*) FROM work_check_targets WHERE group_id=$1", p.group)
	p.count(0, "SELECT count(*) FROM work_regression_manifests WHERE group_id=$1 AND payload<>'{}'", p.group)
	p.count(0, "SELECT count(*) FROM work_regression_runs WHERE id=$1 AND (projection IS NOT NULL OR planning<>'{}')", run)
	p.count(1, "SELECT count(*) FROM work_regression_custody WHERE provider_ref=$1 AND cleared_at IS NULL AND escalated_at IS NOT NULL", p.lab.service)
	p.exec("UPDATE work_items SET hold_until=clock_timestamp() WHERE id=$1", p.item)
	p.get("O", p.path, 404)
	require.NoError(t, p.lab.worker.Tick(t.Context()))
	p.count(0, "SELECT count(*) FROM work_regression_runs WHERE id=$1", run)
	p.count(1, "SELECT count(*) FROM work_regression_custody WHERE provider_ref=$1 AND detached_at IS NOT NULL AND cleared_at IS NULL", p.lab.service)
	p.lab.change("")
	var key string
	require.NoError(t, p.pool.QueryRow(t.Context(), "SELECT business_key FROM work_regression_custody WHERE provider_ref=$1 AND detached_at IS NOT NULL AND cleared_at IS NULL", p.lab.service).Scan(&key))
	return key
}

func TestNextRegressionPendingRetentionHTTP(t *testing.T) {
	p := newCheckProbe(t, false)
	p.detachedRegression()
	receipt := uuid.NewString()
	p.exec("UPDATE work_regression_custody SET next_check_at=clock_timestamp(),receipt_ref=$2 WHERE provider_ref=$1", p.lab.service, receipt)
	p.lab.drain(p.reviewProbe)
	p.count(1, "SELECT count(*) FROM work_regression_custody WHERE provider_ref=$1 AND detached_at IS NOT NULL AND cleared_at IS NOT NULL AND receipt_ref=$2", p.lab.service, receipt)
	require.Equal(t, 1, p.lab.count("/v1/create-or-get"))
}

func TestNextRegressionScopeAndTimingHTTP(t *testing.T) {
	p := newCheckProbe(t, false)
	p.requiredSetup()
	action := p.execStart()
	p.exec("UPDATE work_check_targets SET observed_at=clock_timestamp()-interval '120 seconds' WHERE group_id=$1", p.group)
	p.lab.change("limited")
	p.noDisclosure(action, 503)
	p.count(0, "SELECT count(*) FROM work_regression_runs WHERE group_id=$1", p.group)
	p.lab.change("")
	p.poll()
	run := p.start()
	p.lab.mu.Lock()
	p.lab.scopes = "read"
	p.lab.mu.Unlock()
	p.reconcile()
	p.count(1, "SELECT count(*) FROM work_regression_runs WHERE id=$1 AND cleared_at IS NOT NULL AND permitted_at IS NULL", run)
	require.Equal(t, 0, p.lab.count("/v1/create-or-get"))
	require.Equal(t, false, p.groupRead()["bound"])
}
