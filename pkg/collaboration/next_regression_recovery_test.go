package collaboration_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func (p *checkProbe) unknownRun(run string) (status string, unknown *time.Time, escalated, custody bool) {
	p.t.Helper()
	require.NoError(p.t, p.pool.QueryRow(p.t.Context(), `SELECT r.status,r.unknown_at,r.escalated_at IS NOT NULL,x.escalated_at IS NOT NULL
 FROM work_regression_runs r JOIN work_regression_custody x USING(business_key) WHERE r.id=$1`, run).Scan(&status, &unknown, &escalated, &custody))
	return
}

func (p *checkProbe) lookup(mode string) {
	p.t.Helper()
	p.lab.change(mode)
	p.reconcile()
}

func TestNextRegressionRecoveryRestartsUnknownClock(t *testing.T) {
	p := newCheckProbe(t, false)
	p.requiredSetup()
	run := p.start()
	p.reconcile()
	p.lookup("lookup_failed")
	status, first, _, _ := p.unknownRun(run)
	require.NotEqual(t, "running", status)
	require.NotNil(t, first)
	p.exec("UPDATE work_regression_runs SET unknown_at=unknown_at-interval '29 minutes' WHERE id=$1", run)
	p.lookup("")
	status, unknown, escalated, custody := p.unknownRun(run)
	require.Equal(t, "running", status)
	require.Nil(t, unknown)
	require.False(t, escalated)
	require.False(t, custody)
	p.exec("UPDATE work_regression_runs SET created_at=created_at-interval '31 minutes' WHERE id=$1", run)
	p.reconcile()
	require.NoError(t, p.lab.worker.Tick(t.Context()))
	_, unknown, escalated, custody = p.unknownRun(run)
	require.Nil(t, unknown)
	require.False(t, escalated)
	require.False(t, custody)
	p.lookup("lookup_failed")
	require.NoError(t, p.lab.worker.Tick(t.Context()))
	_, second, escalated, custody := p.unknownRun(run)
	require.NotNil(t, second)
	require.True(t, second.After(*first))
	require.False(t, escalated)
	require.False(t, custody)
	p.exec("UPDATE work_regression_runs SET unknown_at=unknown_at-interval '31 minutes' WHERE id=$1", run)
	require.NoError(t, p.lab.worker.Tick(t.Context()))
	_, _, escalated, custody = p.unknownRun(run)
	require.True(t, escalated)
	require.True(t, custody)
}

func TestNextRegressionRecoveryKeepsDutyCase(t *testing.T) {
	p := newCheckProbe(t, false)
	p.requiredSetup()
	run := p.start()
	p.reconcile()
	p.lookup("lookup_failed")
	p.exec("UPDATE work_regression_runs SET unknown_at=unknown_at-interval '25 hours' WHERE id=$1", run)
	p.reconcile()
	_, _, escalated, custody := p.unknownRun(run)
	require.True(t, escalated)
	require.True(t, custody)
	p.lookup("")
	status, unknown, escalated, custody := p.unknownRun(run)
	require.Equal(t, "running", status)
	require.Nil(t, unknown)
	require.False(t, escalated)
	require.True(t, custody)
	p.count(1, "SELECT count(*) FROM work_regression_runs WHERE id=$1 AND reviewed_at IS NULL", run)
}

func TestNextRegressionRecoveryPairsUnknownPeriods(t *testing.T) {
	p := newCheckProbe(t, false)
	var window string
	require.NoError(t, p.pool.QueryRow(t.Context(), `INSERT INTO public.work_next_metric_windows(
 deployment,incarnation,source,profile,build_sha256,inputs_sha256,rules_sha256,ends_at)
 SELECT deployment,incarnation,'engineering','team',repeat('a',64),repeat('b',64),repeat('c',64),clock_timestamp()+interval '1 hour'
 FROM public.work_mode WHERE singleton RETURNING id::text`).Scan(&window))
	dsn := p.pool.Config().ConnString()
	t.Cleanup(func() {
		conn, err := pgx.Connect(context.Background(), dsn)
		require.NoError(t, err)
		defer conn.Close(context.Background())
		for _, query := range []string{"DELETE FROM public.work_next_metric_events WHERE window_id=$1", "DELETE FROM public.work_next_metric_windows WHERE id=$1"} {
			_, err = conn.Exec(context.Background(), query, window)
			require.NoError(t, err)
		}
	})
	unresolved := func(started, open int) {
		t.Helper()
		p.count(started, "SELECT count(DISTINCT occurrence) FROM public.work_next_metric_events WHERE window_id=$1 AND kind='unknown_started'", window)
		p.count(open, `SELECT count(*) FROM public.work_next_metric_events s WHERE s.window_id=$1 AND s.kind='unknown_started'
 AND NOT EXISTS(SELECT FROM public.work_next_metric_events e WHERE e.window_id=s.window_id AND e.kind='unknown_resolved'
  AND e.occurrence=s.occurrence AND e.generation=s.generation)`, window)
	}
	p.requiredSetup()
	p.start()
	p.reconcile()
	p.lookup("lookup_failed")
	unresolved(1, 1)
	p.lookup("")
	unresolved(1, 0)
	p.lookup("lookup_failed")
	unresolved(2, 1)
	p.lookup("")
	unresolved(2, 0)
}
