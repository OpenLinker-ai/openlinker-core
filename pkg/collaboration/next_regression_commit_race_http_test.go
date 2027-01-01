package collaboration_test

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNextRegressionCommitRevocationPG(t *testing.T) {
	for _, which := range []string{"disconnect_first", "verify_first"} {
		t.Run(which, func(t *testing.T) {
			p := newCheckProbe(t, false)
			p.requiredSetup()
			run := p.start()
			p.reconcile()
			p.count(1, "SELECT count(*) FROM work_regression_runs WHERE id=$1 AND status='running' AND remote_ref IS NOT NULL AND accepted_at IS NOT NULL AND cleared_at IS NULL", run)
			p.lab.succeed()
			hit, release := p.lab.blockAt("/v1/verify")
			defer release()
			p.exec("UPDATE work_regression_runs SET next_check_at=clock_timestamp() WHERE id=$1 AND cleared_at IS NULL", run)
			finished := make(chan error, 1)
			go func() { finished <- p.lab.pump(p.reviewProbe) }()
			checkRaceGate(t, hit)
			ctx := t.Context()
			tx, err := p.pool.Begin(ctx)
			require.NoError(t, err)
			defer tx.Rollback(ctx)
			var holder int32
			require.NoError(t, tx.QueryRow(ctx, "SELECT pg_backend_pid() FROM work_check_connections WHERE id=$1 AND revoked_at IS NULL FOR UPDATE", p.connection).Scan(&holder))
			disconnected := make(chan reviewResponse, 1)
			disconnect := func() {
				go func() {
					disconnected <- p.exchange(1, p.who, "/connection-links/"+p.connection+"/disconnect", "", "", reviewJSON{"version": 1})
				}()
			}
			first, second := disconnect, release
			if which == "verify_first" {
				first, second = release, disconnect
			}
			first()
			waiting := p.waiter(holder)
			second()
			tail := p.waiter(waiting)
			require.NotEqual(t, waiting, tail)
			require.NoError(t, tx.Commit(ctx))
			require.NoError(t, <-finished)
			p.check("disconnect", <-disconnected, 200)
			p.reconcile()
			p.reconcile()
			p.count(1, "SELECT count(*) FROM work_check_connections WHERE id=$1 AND revoked_at IS NOT NULL", p.connection)
			p.count(1, "SELECT count(*) FROM work_check_groups WHERE id=$1 AND connection_ref IS NULL AND lead_term IS NULL AND binding_digest IS NULL", p.group)
			p.count(1, "SELECT count(*) FROM work_dispatch_permits WHERE group_id=$1 AND seq=1", p.group)
			p.count(1, "SELECT count(*) FROM work_regression_budgets WHERE group_id=$1 AND used=1 AND reserved=0 AND last_seq=1", p.group)
			p.count(1, "SELECT count(*) FROM work_regression_runs r JOIN work_regression_custody x ON x.business_key=r.business_key WHERE r.id=$1 AND r.seq=1 AND r.status='verified' AND r.ended_at IS NOT NULL AND r.accepted_at IS NOT NULL AND NOT r.applicable AND r.superseded_at IS NOT NULL AND r.cleared_at IS NOT NULL AND x.cleared_at IS NOT NULL AND x.remote_ref=r.remote_ref", run)
			if which == "disconnect_first" {
				p.count(1, "SELECT count(*) FROM work_regression_runs WHERE id=$1 AND proof_ref IS NULL AND projection IS NULL AND stop_requested_at IS NOT NULL AND sealed_at IS NOT NULL", run)
				require.Equal(t, 1, p.lab.count("/v1/seal"))
			} else {
				p.count(1, "SELECT count(*) FROM work_regression_runs WHERE id=$1 AND proof_ref IS NOT NULL AND projection IS NOT NULL AND stop_requested_at IS NULL AND sealed_at IS NULL", run)
				require.Zero(t, p.lab.count("/v1/seal"))
			}
			require.Equal(t, 1, p.lab.count("/v1/create-or-get"))
			require.Zero(t, p.lab.count("/v1/stop"))
			require.NotContains(t, p.groupRead(), "manifest_ref")
			require.NotContains(t, p.read(p.who, p.route+"/runs/"+run, 404), "proof_ref")
			t.Logf("order=%s observed_waiters=2 disconnected=200 permit=1 accepted=1 used=1 verified=1 applicable=0 sealed=%d stop_calls=0 cleared=1", which, p.lab.count("/v1/seal"))
		})
	}
}
