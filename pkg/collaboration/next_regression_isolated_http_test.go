package collaboration_test

import (
	"os"
	"testing"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/stretchr/testify/require"
)

func TestNextRegressionG2IsolatedProviderLab(t *testing.T) {
	dsn := os.Getenv("CHECKS_ISOLATED_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires an isolated schema 126 PostgreSQL 16 test database")
	}
	t.Setenv("CHECKS_TEST_DATABASE_URL", dsn)
	p := newCheckProbe(t, true)
	require.False(t, p.installed("work_required_items"))
	p.exec("UPDATE work_next_policies SET mode='disabled' WHERE feature='required_checks'")
	p.track()
	ordinary := p.groupRead()
	require.Empty(t, ordinary["manifest_ref"])
	p.noDisclosure(p.groupAction("regression.preview", "execution-previews", reviewJSON{"manifest_ref": "ordinary", "expected_seq": 1, "coordination": p.lab.coordination("unavailable", 0)}), 409, 404)
	owner := p.lab.connect(p.reviewProbe, "O")
	p.setGroup(collaboration.SeedCheckPolicyLab(t, p.lab.worker, p.item, p.user["O"], p.user["L"], p.lab.policy(owner, 0), p.connection))
	p.lab.merge()
	p.poll()
	run := p.start()
	p.reconcile()
	require.Equal(t, "running", p.run(run)["status"])
	p.lab.succeed()
	p.reconcile()
	out := p.run(run)
	require.Equal(t, "verified", out["status"])
	require.Equal(t, true, out["applicable"])
	require.NotEmpty(t, out["proof_ref"])
	p.read("O", p.route+"/runs/"+run, 404)
	p.count(1, "SELECT count(*) FROM work_dispatch_permits WHERE group_id=$1 AND run_ref=$2", p.group, run)
	p.count(1, "SELECT count(*) FROM work_regression_budgets WHERE group_id=$1 AND used=1 AND reserved=0", p.group)
	p.count(0, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", p.item)
	p.exec("UPDATE work_next_control SET synthetic=false WHERE singleton")
	require.NotContains(t, p.groupRead()["available_actions"], "regression.preview")
}

func TestNextRegressionRestoreFenceC12Z08Z09PG(t *testing.T) {
	for _, issued := range []bool{false, true} {
		caseName := "reserved"
		if issued {
			caseName = "permitted"
		}
		t.Run(caseName, func(t *testing.T) {
			p := newCheckProbe(t, false)
			p.requiredSetup()
			run := p.start()
			if issued {
				p.lab.change("lost_create")
				p.reconcile()
				require.Equal(t, "unknown", p.run(run)["status"])
				p.lab.change("")
			}
			collaboration.CheckRestoreFenceLab(t, p.lab.worker, run, issued)
			if issued {
				p.stop(run)
				p.reconcile()
			} else {
				p.stop(run)
			}
			p.count(1, "SELECT count(*) FROM work_regression_runs WHERE id=$1 AND cleared_at IS NOT NULL", run)
		})
	}
}
