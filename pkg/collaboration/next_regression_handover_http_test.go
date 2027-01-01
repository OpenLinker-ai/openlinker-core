package collaboration_test

import (
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func checkIncoming(t *testing.T) (*requiredJourney, *checkProbe) {
	t.Helper()
	dsn := os.Getenv("CHECKS_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires CHECKS_TEST_DATABASE_URL")
	}
	cfg, e := pgxpool.ParseConfig(dsn)
	require.NoError(t, e)
	require.True(t, strings.HasSuffix(cfg.ConnConfig.Database, "_checks_test"))
	require.True(t, cfg.ConnConfig.Host == "127.0.0.1" || strings.HasPrefix(cfg.ConnConfig.Host, "/"))
	t.Setenv("REQUIRED_TEST_DATABASE_URL", dsn)
	j := requiredStart(t, 1, 0)
	j.publish()
	j.lead()
	j.lab.merge()
	j.lab.drain(j.reviewProbe)
	p := &checkProbe{shareProbe: &shareProbe{reviewProbe: j.reviewProbe, windows: map[string]string{}}, lab: j.lab, who: "L", connection: j.connection}
	p.setGroup(j.group)
	return j, p
}

func TestNextRegressionH01X29HandoverHTTP(t *testing.T) {
	for _, sequence := range []string{"bind_first", "clear_first", "late_code_failure", "revoke_candidate"} {
		t.Run(sequence, func(t *testing.T) {
			j, p := checkIncoming(t)
			run := p.start()
			p.lab.change("lost_create")
			p.reconcile()
			p.lab.change("stop_pending")
			offer, conn := j.candidate("L2")
			require.Equal(t, true, p.groupRead()["bound"])
			require.Equal(t, false, p.groupRead()["prior_cleared"])
			p.read("R1", p.route+"/runs/"+run, 404)
			p.read("L2", p.route+"/runs/"+run, 404)
			if sequence == "revoke_candidate" {
				p.lab.revoke(p.reviewProbe, "L2", conn)
				j.requiredReject(offer)
				require.Equal(t, true, p.groupRead()["bound"])
				p.count(1, "SELECT count(*) FROM work_terms WHERE id=$1 AND ended_at IS NULL", j.term["L"])
				return
			}
			j.requiredWrite(offer, 200)
			p.who = "L2"
			p.connection = conn
			p.read("L", p.route, 404)
			before := p.groupRead()
			require.Equal(t, false, before["bound"])
			require.Equal(t, false, before["prior_cleared"])
			require.NotContains(t, before, "manifest_ref")
			p.reconcile()
			old := p.read("L", p.route+"/runs/"+run, 200)
			require.Equal(t, "stop_requested", old["status"])
			require.Equal(t, false, old["applicable"])
			for _, hidden := range []string{"cost", "proof_ref", "connection_ref", "expected_seq", "used", "remaining", "limit", "reserved"} {
				require.NotContains(t, old, hidden)
			}
			p.count(1, "SELECT count(*) FROM work_regression_runs WHERE id=$1 AND accepted_at IS NOT NULL AND cleared_at IS NULL", run)
			bind := func() {
				j.bindLead("L2", conn)
				p.poll()
				require.Equal(t, true, p.groupRead()["bound"])
			}
			clear := func() {
				p.lab.change("")
				if sequence == "late_code_failure" {
					p.lab.result("code_failed")
				} else {
					p.lab.succeed()
				}
				p.reconcile()
				p.count(1, "SELECT count(*) FROM work_regression_runs WHERE id=$1 AND cleared_at IS NOT NULL AND NOT applicable", run)
				p.read("L", p.route+"/runs/"+run, 404)
				p.read("L2", p.route+"/runs/"+run, 404)
				p.read("L", p.route+"/runs", 404)
				require.Equal(t, true, p.groupRead()["prior_cleared"])
			}
			if sequence == "clear_first" {
				clear()
				require.NotContains(t, p.groupRead(), "manifest_ref")
				bind()
			} else {
				bind()
				require.NotContains(t, p.groupRead(), "manifest_ref")
				require.Equal(t, false, p.groupRead()["prior_cleared"])
				clear()
			}
			p.count(1, "SELECT count(*) FROM work_regression_budgets WHERE group_id=$1 AND used=1 AND reserved=0 AND last_seq=1", p.group)
			require.Equal(t, 1, p.lab.count("/v1/create-or-get"))
			if sequence == "late_code_failure" {
				require.Equal(t, "code_failed", p.groupRead()["reason"])
				require.NotContains(t, p.groupRead(), "manifest_ref")
				return
			}
			require.Equal(t, 2, checkLabSequence(p.groupRead()["expected_seq"]))
			newer := p.start()
			p.reconcile()
			p.read("L", p.route+"/runs/"+newer, 404)
			p.count(1, "SELECT count(*) FROM work_regression_budgets WHERE group_id=$1 AND used=2 AND reserved=0 AND last_seq=2", p.group)
			require.Equal(t, 2, p.lab.count("/v1/create-or-get"))
		})
	}
}
