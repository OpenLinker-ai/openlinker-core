package workmetrics

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func nextMetricsDB(t *testing.T) *pgx.Conn {
	t.Helper()
	dsn := os.Getenv("WORK_NEXT_METRICS_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires isolated PG16 via WORK_NEXT_METRICS_TEST_DATABASE_URL")
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil || cfg.Database != "v6_metrics" || !strings.HasPrefix(cfg.Host, "/") && cfg.Host != "127.0.0.1" && cfg.Host != "::1" {
		t.Fatal("requires a dedicated local v6_metrics test database")
	}
	db, err := pgx.ConnectConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal("dedicated test database unavailable")
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	_, err = db.Exec(t.Context(), "SELECT pg_advisory_lock(119,5150)")
	require.NoError(t, err)
	return db
}

const nextMetricsOpenWindow = `INSERT INTO public.work_next_metric_windows(
    deployment, incarnation, source, profile, build_sha256, inputs_sha256, rules_sha256, ends_at)
    SELECT deployment,incarnation,'engineering','team',repeat('a',64),repeat('b',64),repeat('c',64),clock_timestamp()+interval '1 hour'
    FROM public.work_mode WHERE singleton`

func TestNextMetricsSchema(t *testing.T) {
	db := nextMetricsDB(t)
	ctx := t.Context()
	tx, err := db.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(ctx, nextMetricsOpenWindow)
	require.NoError(t, err)
	const add = `INSERT INTO public.work_next_metric_events(
        window_id,kind,source,item_alias,occurrence,generation,occurred_at,expires_at,cohort,entry,role,features)
        SELECT id,'obligation_opened','items',repeat('d',64),repeat('e',64),1,clock_timestamp(),
        clock_timestamp()+interval '1 hour','pilot','standard','owner',ARRAY['items']
        FROM public.work_next_metric_windows`
	_, err = tx.Exec(ctx, add)
	require.NoError(t, err)
	for _, bad := range []string{
		nextMetricsOpenWindow,
		"UPDATE public.work_next_metric_windows SET source='trial'",
		"UPDATE public.work_next_metric_windows SET build_sha256=repeat('f',64)",
		"UPDATE public.work_next_metric_windows SET starts_at=starts_at-interval '1 second'",
		"DELETE FROM public.work_next_metric_windows",
		"UPDATE public.work_next_metric_events SET cohort='control'",
		add,
		strings.ReplaceAll(strings.ReplaceAll(add, "repeat('e',64)", "repeat('f',64)"), "1 hour", "721 hours"),
		strings.ReplaceAll(strings.ReplaceAll(add, "repeat('e',64)", "repeat('f',64)"), "obligation_opened", "next_action_ready"),
		strings.ReplaceAll(strings.ReplaceAll(add, "repeat('e',64)", "repeat('f',64)"), "ARRAY['items']", "ARRAY['private']"),
		strings.ReplaceAll(add, "repeat('e',64)", "'private'"),
	} {
		test, err := tx.Begin(ctx)
		require.NoError(t, err)
		_, err = test.Exec(ctx, bad)
		require.Error(t, err, bad)
		require.NoError(t, test.Rollback(ctx))
	}
	_, err = tx.Exec(ctx, "DELETE FROM public.work_next_metric_events")
	require.NoError(t, err)
	var gaps int64
	require.NoError(t, tx.QueryRow(ctx, "SELECT discarded FROM public.work_next_metric_windows").Scan(&gaps))
	require.Equal(t, int64(1), gaps)
	_, err = tx.Exec(ctx, "DELETE FROM public.work_next_metric_windows")
	require.NoError(t, err)
	for _, bad := range []string{
		strings.ReplaceAll(nextMetricsOpenWindow, "engineering", "made_up"),
		strings.ReplaceAll(nextMetricsOpenWindow, "incarnation,'engineering'", "incarnation+1,'engineering'"),
		strings.ReplaceAll(nextMetricsOpenWindow, "1 hour", "-1 second"),
		strings.ReplaceAll(nextMetricsOpenWindow, "team", "lab"),
	} {
		test, err := tx.Begin(ctx)
		require.NoError(t, err)
		if strings.Contains(bad, "'lab'") {
			bad = strings.ReplaceAll(bad, "engineering", "trial")
		}
		_, err = test.Exec(ctx, bad)
		require.Error(t, err, bad)
		require.NoError(t, test.Rollback(ctx))
	}
}

func TestNextMetricsSchemaCleanupDoesNotBreakSafety(t *testing.T) {
	db := nextMetricsDB(t)
	ctx := t.Context()
	tx, err := db.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(ctx, nextMetricsOpenWindow)
	require.NoError(t, err)
	var id string
	require.NoError(t, tx.QueryRow(ctx, "INSERT INTO public.work_items(item_code,owner_id) VALUES(gen_random_uuid()::text,gen_random_uuid()) RETURNING id::text").Scan(&id))
	other, err := pgx.ConnectConfig(ctx, db.Config())
	require.NoError(t, err)
	defer other.Close(context.Background())
	lock, err := other.Begin(ctx)
	require.NoError(t, err)
	defer lock.Rollback(context.Background())
	_, err = lock.Exec(ctx, "LOCK TABLE public.work_next_metric_events IN ACCESS EXCLUSIVE MODE NOWAIT")
	require.NoError(t, err)
	_, err = tx.Exec(ctx, "SET LOCAL statement_timeout='750ms';SET LOCAL lock_timeout='500ms'")
	require.NoError(t, err)
	_, err = tx.Exec(ctx, "UPDATE public.work_items SET body_until=clock_timestamp() WHERE id=$1", id)
	require.NoError(t, err)
	var timeout string
	require.NoError(t, tx.QueryRow(ctx, "SHOW lock_timeout").Scan(&timeout))
	require.Equal(t, "500ms", timeout)
}
