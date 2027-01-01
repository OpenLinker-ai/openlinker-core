package collaboration_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNextRegressionProviderClockPG(t *testing.T) {
	for _, mode := range []string{"accepted", "pre_permit", "expired"} {
		t.Run(mode, func(t *testing.T) {
			p := newCheckProbe(t, false)
			p.requiredSetup()
			p.count(0, "SELECT count(*) FROM work_regression_runs WHERE provider_ref=$1 OR group_id=$2", p.lab.service, p.group)
			run := p.start()
			p.lab.change("lost_create")
			p.reconcile()
			require.Equal(t, "unknown", p.run(run)["status"])
			require.Equal(t, 1, p.lab.count("/v1/create-or-get"))
			var issued, expires, db time.Time
			start := time.Now()
			err := p.pool.QueryRow(t.Context(), "SELECT issued_at,expires_at,clock_timestamp() FROM work_dispatch_permits WHERE run_ref=$1 AND group_id=$2", run, p.group).Scan(&issued, &expires, &db)
			end := time.Now()
			require.NoError(t, err)
			p.lab.mu.Lock()
			total := len(p.lab.jobs)
			var raw string
			for _, job := range p.lab.jobs {
				raw = job.accepted
				switch mode {
				case "pre_permit":
					job.accepted = checkClock(issued.Add(-time.Microsecond))
				case "expired":
					job.accepted = checkClock(expires)
				}
			}
			p.lab.mu.Unlock()
			require.Equal(t, 1, total)
			accepted, e := time.Parse(time.RFC3339Nano, raw)
			require.NoError(t, e)
			t.Logf("clock_sample us_after_permit=%d us_before_read=%d db_ahead_low=%d db_ahead_high=%d", accepted.Sub(issued).Microseconds(), db.Sub(accepted).Microseconds(), db.Sub(end).Microseconds(), db.Sub(start).Microseconds())
			p.lab.change("")
			p.reconcile()
			require.Equal(t, 1, p.lab.count("/v1/create-or-get"))
			if mode != "accepted" {
				require.Equal(t, "quarantined", p.run(run)["status"])
				p.count(1, "SELECT count(*) FROM work_regression_budgets WHERE group_id=$1 AND used=0 AND reserved=1 AND blocked='quarantined'", p.group)
				p.count(1, "SELECT count(*) FROM work_regression_runs WHERE id=$1 AND accepted_at IS NULL AND cleared_at IS NULL AND reason='contradictory_report'", run)
				return
			}
			require.False(t, accepted.Before(issued))
			require.True(t, accepted.Before(expires))
			require.False(t, accepted.After(db))
			require.Equal(t, "running", p.run(run)["status"])
			p.count(1, "SELECT count(*) FROM work_regression_runs WHERE id=$1 AND accepted_at=$2", run, accepted)
			p.lab.succeed()
			p.reconcile()
			require.Equal(t, "verified", p.run(run)["status"])
			p.count(1, "SELECT count(*) FROM work_regression_runs WHERE id=$1 AND accepted_at<=started_at AND started_at<=ended_at AND ended_at<=cleared_at", run)
			p.count(1, "SELECT count(*) FROM work_regression_budgets WHERE group_id=$1 AND used=1 AND reserved=0", p.group)
		})
	}
}
