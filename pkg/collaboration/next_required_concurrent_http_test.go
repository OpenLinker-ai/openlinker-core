package collaboration_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNextRequiredConcurrentDispatchHTTP(t *testing.T) {
	for _, step := range []string{"create-or-get", "verify"} {
		t.Run(step, func(t *testing.T) {
			j := requiredStart(t, 3, 0)
			j.publish()
			j.lead()
			j.observeMerge()
			p := &checkProbe{shareProbe: &shareProbe{reviewProbe: j.reviewProbe, windows: map[string]string{}}, lab: j.lab, who: "L", connection: j.connection}
			p.setGroup(j.group)
			gate, release := p.lab.blockAt("/v1/" + step)
			defer release()
			run := p.start()
			if step == "verify" {
				p.lab.drain(p.reviewProbe)
				require.Equal(t, "running", p.run(run)["status"])
				p.lab.succeed()
				p.exec("UPDATE work_regression_runs SET next_check_at=clock_timestamp() WHERE id=$1", run)
			}
			checkRaceGate(t, gate)
			p.count(1, "SELECT count(*) FROM work_regression_runs WHERE id=$1 AND cleared_at IS NULL AND lease_until>clock_timestamp()", run)
			timer := time.AfterFunc(450*time.Millisecond, release)
			defer timer.Stop()
			p.lab.drain(p.reviewProbe)
			if step == "create-or-get" {
				require.Equal(t, "running", p.run(run)["status"])
				p.lab.succeed()
				p.lab.drain(p.reviewProbe)
			}
			out := p.run(run)
			require.Equal(t, "verified", out["status"])
			require.Equal(t, true, out["applicable"])
			require.NotEmpty(t, out["proof_ref"])
			require.Equal(t, 1, p.lab.count("/v1/create-or-get"))
			require.Equal(t, 1, p.lab.count("/v1/verify"))
			p.count(1, "SELECT count(*) FROM work_regression_budgets WHERE group_id=$1 AND used=1 AND reserved=0 AND last_seq=1", p.group)
			p.count(1, "SELECT count(*) FROM work_dispatch_permits WHERE group_id=$1 AND run_ref=$2", p.group, run)
		})
	}
}

func TestNextRequiredInitialObservationHTTP(t *testing.T) {
	for _, phase := range []string{"observed_open", "leased_open", "leased_merged"} {
		t.Run(phase, func(t *testing.T) {
			authors := 0
			if phase == "observed_open" {
				authors = 1
			}
			j := requiredStart(t, 2, authors)
			j.publish()
			if phase == "leased_merged" {
				j.lab.merge()
			}
			if phase == "observed_open" {
				j.lead()
				j.lab.drain(j.reviewProbe)
				j.count(3, "SELECT count(*) FROM work_check_targets WHERE group_id=$1 AND freshness='current' AND snapshot->>'state'='open' AND dirty_seq=covered_seq AND lease_until IS NULL AND attempts=0 AND next_check_at>clock_timestamp()", j.group)
				j.sources()
				j.execute()
			} else {
				gate, release := j.lab.blockAt("/repos/fixtures/alpha/pulls/11/reviews")
				defer release()
				j.lead()
				done := make(chan error, 1)
				go func() { done <- j.lab.pump(j.reviewProbe) }()
				defer func() {
					release()
					require.NoError(t, <-done)
				}()
				checkRaceGate(t, gate)
				j.count(1, "SELECT count(*) FROM work_check_targets WHERE group_id=$1 AND pull_id=231 AND lease_until>clock_timestamp() AND attempts=0", j.group)
				timer := time.AfterFunc(450*time.Millisecond, release)
				defer timer.Stop()
				j.execute()
			}
			j.count(3, "SELECT count(*) FROM work_check_targets WHERE group_id=$1 AND freshness='current' AND snapshot->>'state'='merged' AND dirty_seq=covered_seq AND lease_until IS NULL", j.group)
			j.count(1, "SELECT count(*) FROM work_dispatch_permits WHERE group_id=$1 AND run_ref=$2", j.group, j.run)
			j.count(1, "SELECT count(*) FROM work_regression_budgets WHERE group_id=$1 AND used=1 AND reserved=0 AND last_seq=1", j.group)
			require.Equal(t, 1, j.lab.count("/v1/create-or-get"))
			require.NotEmpty(t, j.proof)
		})
	}
}

func TestNextRequiredCanceledObservationHTTP(t *testing.T) {
	j := requiredStart(t, 2, 0)
	j.publish()
	j.lab.merge()
	gate, release := j.lab.blockAt("/repos/fixtures/alpha/pulls/11/reviews")
	defer release()
	j.lead()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- j.lab.worker.ReconcileChecks(ctx, 100) }()
	checkRaceGate(t, gate)
	cancel()
	require.Error(t, <-done)
	release()
	var generation int64
	var expiry time.Time
	require.NoError(t, j.pool.QueryRow(t.Context(), `SELECT lease_generation,lease_until FROM work_check_targets
  WHERE group_id=$1 AND pull_id=231 AND lease_until>clock_timestamp() AND attempts=0 AND observed_at IS NULL`, j.group).Scan(&generation, &expiry))
	j.execute()
	j.count(3, "SELECT count(*) FROM work_check_targets WHERE group_id=$1 AND freshness='current' AND snapshot->>'state'='merged' AND dirty_seq=covered_seq AND lease_until IS NULL", j.group)
	j.count(1, "SELECT count(*) FROM work_check_targets WHERE group_id=$1 AND pull_id=231 AND lease_generation>$2 AND observed_at>=$3", j.group, generation, expiry)
	j.count(1, "SELECT count(*) FROM work_dispatch_permits WHERE group_id=$1 AND run_ref=$2", j.group, j.run)
	require.Equal(t, 1, j.lab.count("/v1/create-or-get"))
}
