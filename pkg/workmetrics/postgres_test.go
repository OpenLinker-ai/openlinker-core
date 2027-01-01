package workmetrics

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func metricsDatabase(t *testing.T) *pgx.Conn {
	t.Helper()
	dsn := os.Getenv("WORK_METRICS_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires dedicated WORK_METRICS_TEST_DATABASE_URL")
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil || cfg.Database != "ol_v3_metrics" {
		t.Fatal("dedicated database required")
	}
	conn, err := pgx.ConnectConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal("dedicated database unavailable")
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

func metricsSetup(t *testing.T) *pgx.Conn {
	t.Helper()
	conn := metricsDatabase(t)
	ctx := t.Context()
	_, err := conn.Exec(ctx, "SELECT pg_advisory_lock(118,5150)")
	require.NoError(t, err)
	var ready, verified bool
	require.NoError(t, conn.QueryRow(ctx, "SELECT ready,verified FROM public.work_mode WHERE singleton").Scan(&ready, &verified))
	require.True(t, verified)
	t.Cleanup(func() {
		_, err := conn.Exec(context.Background(), "UPDATE public.work_mode SET ready=$1 WHERE singleton", ready)
		require.NoError(t, err)
	})
	_, err = conn.Exec(ctx, "UPDATE public.work_mode SET ready=true WHERE singleton")
	require.NoError(t, err)
	return conn
}

func TestPostgresReadOnlySnapshot(t *testing.T) {
	conn := metricsSetup(t)
	other := metricsDatabase(t)
	ctx := t.Context()
	require.NoError(t, readSnapshot(ctx, conn, func(tx pgx.Tx, at time.Time) error {
		var readOnly, level string
		var stamp time.Time
		err := tx.QueryRow(ctx, "SELECT current_setting('transaction_read_only'),current_setting('transaction_isolation'),transaction_timestamp()").Scan(&readOnly, &level, &stamp)
		require.NoError(t, err)
		require.Equal(t, "on", readOnly)
		require.Equal(t, "repeatable read", level)
		require.True(t, stamp.Equal(at))
		_, err = other.Exec(ctx, "UPDATE public.work_mode SET ready=false WHERE singleton")
		require.NoError(t, err)
		var ready bool
		require.NoError(t, tx.QueryRow(ctx, "SELECT ready FROM public.work_mode WHERE singleton").Scan(&ready))
		require.True(t, ready)
		return nil
	}))
	from := time.Now().UTC().Truncate(24 * time.Hour).Add(-30 * 24 * time.Hour)
	until := from.Add(24 * time.Hour)
	r, err := Read(ctx, conn, from, until)
	require.Error(t, err)
	require.Empty(t, r)
	_, err = other.Exec(ctx, "UPDATE public.work_mode SET ready=true WHERE singleton")
	require.NoError(t, err)
	err = readSnapshot(ctx, conn, func(tx pgx.Tx, at time.Time) error {
		_, err := tx.Exec(ctx, "UPDATE public.work_items SET revision=revision WHERE false")
		return err
	})
	require.ErrorContains(t, err, "25006")
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	r, err = Read(canceled, conn, from, until)
	require.Error(t, err)
	require.Empty(t, r)
}

func seedMetrics(t *testing.T, conn *pgx.Conn, from time.Time) {
	t.Helper()
	var mode string
	var extensions []byte
	require.NoError(t, conn.QueryRow(t.Context(), "SELECT mode,extensions FROM public.work_mode WHERE singleton").Scan(&mode, &extensions))
	t.Cleanup(func() {
		_, err := conn.Exec(context.Background(), "UPDATE public.work_mode SET mode=$1,extensions=$2::jsonb WHERE singleton", mode, extensions)
		require.NoError(t, err)
	})
	_, err := conn.Exec(t.Context(), `UPDATE public.work_mode SET mode='on',extensions='{"consensus":"on"}' WHERE singleton`)
	require.NoError(t, err)
	scope := uuid.NewString()
	seed, err := os.ReadFile("testdata/publications.sql")
	require.NoError(t, err)
	cleanup, err := os.ReadFile("testdata/cleanup.sql")
	require.NoError(t, err)
	run := func(ctx context.Context, sql string) error {
		return pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
			if _, e := tx.Exec(ctx, "SELECT set_config('metrics.scope',$1,true),set_config('metrics.stamp',$2,true)", scope, from.Format(time.RFC3339)); e != nil {
				return e
			}
			_, e := tx.Exec(ctx, sql)
			return e
		})
	}
	require.NoError(t, run(t.Context(), string(seed)))
	t.Cleanup(func() { require.NoError(t, run(context.Background(), string(cleanup))) })
}

func TestPostgresReportCohortsEvidenceAndRetention(t *testing.T) {
	conn := metricsSetup(t)
	ctx := t.Context()
	_, err := conn.Exec(ctx, "SET TIME ZONE 'Pacific/Auckland'")
	require.NoError(t, err)
	from := time.Now().UTC().Truncate(24 * time.Hour).Add(-21 * 24 * time.Hour)
	until := from.Add(12 * 24 * time.Hour)
	base, err := Read(ctx, conn, from, until)
	require.NoError(t, err)
	require.Empty(t, base.Groups)
	require.Equal(t, "no_samples", base.Status)
	seedMetrics(t, conn, from)
	report, err := Read(ctx, conn, from, until)
	require.NoError(t, err)
	require.Equal(t, "single_database", report.Deployment)
	require.Equal(t, "UTC", report.Timezone)
	require.Equal(t, "observed", report.Status)
	require.Equal(t, time.UTC, report.AsOf.Location())
	require.Equal(t, 11, report.Publications)
	require.Len(t, report.Groups, 4)
	for _, group := range report.Groups {
		s := group.Summary
		switch {
		case group.PilotScope == "unavailable":
			require.Nil(t, group.Features)
			require.Zero(t, group.PilotGeneration)
			checkFraction(t, s.Accepted14, 0, 2)
			require.Equal(t, 1, s.B1.UnavailableItems)
			require.Equal(t, 2, s.Waits.ActionUnavailable)
			require.Equal(t, 1, s.Handoffs.IncompleteItems)
			require.Empty(t, s.Waits.Actions)
		case group.Mode == "self":
			checkFraction(t, s.Accepted14, 1, 1)
			checkFraction(t, s.First.Decided, 0, 1)
			require.Equal(t, 1, s.Waits.SelfZero)
			require.Equal(t, 1, s.Waits.Resubmission.Completed.N)
			require.Equal(t, 2, s.Waits.Decision.Completed.N)
			require.Equal(t, 1, s.Participation.Two)
			require.Equal(t, "no_samples", s.B1.Status)
			require.Equal(t, "assignable", group.Policy)
		case group.ReviewMode == "unanimous":
			require.Equal(t, 2, group.ReviewerCount)
			require.Equal(t, 42, group.PilotGeneration)
			checkFraction(t, s.Accepted14, 1, 2)
			checkFraction(t, s.First.Decided, 1, 1)
			require.Equal(t, 1, s.First.Pending)
			require.Equal(t, 1, s.Waits.Decision.Open.Count)
			require.Zero(t, s.Participation.ChangedReviewer)
			require.Len(t, s.Waits.Actions, 1)
			require.Equal(t, 1, s.Waits.Actions["review"].Open.Count)
			require.Equal(t, 0, s.Waits.Actions["review"].Completed.N)
		default:
			require.Equal(t, 41, group.PilotGeneration)
			require.Equal(t, "list", group.PilotScope)
			require.Equal(t, []string{"items", "parts"}, group.Features)
			checkFraction(t, s.Accepted14, 1, 5)
			require.Equal(t, 1, s.Immature.Count)
			require.Equal(t, 2, s.NeverLed)
			require.Equal(t, Outcomes{Accepted: 1, Open: 2, UserCanceled: 1, Frozen: 1}, s.Outcomes)
			checkFraction(t, s.First.All, 1, 3)
			checkFraction(t, s.First.Decided, 1, 1)
			require.Equal(t, 1, s.First.Withdrawn)
			require.Equal(t, 1, s.First.Pending)
			require.Equal(t, 1, s.Participation.ChangedLead)
			require.Equal(t, 1, s.Participation.More)
			require.Equal(t, 1, s.Participation.AuthorizedAuthors[2])
			require.Equal(t, 1, s.Participation.AuthorizedAuthors[1])
			require.Equal(t, 2, s.B1.Versions)
			require.Equal(t, 1, s.B1.TwoAuthors)
			require.Equal(t, 1, s.B1.AcceptedWithTwoAuthors)
			require.Nil(t, s.B1.Executions)
			checkFraction(t, s.Handoffs.Accepted, 2, 3)
			checkFraction(t, s.Handoffs.Delivered, 1, 3)
			checkFraction(t, s.Handoffs.AfterTransition, 1, 2)
			require.Equal(t, 2, s.Waits.Actions["review"].Completed.N)
			require.Equal(t, 0.0, *s.Waits.Actions["review"].Completed.MedianSeconds)
			require.Equal(t, 2.25, *s.Waits.Actions["review"].Completed.P90Seconds)
			require.Equal(t, "partial", s.Waits.Actions["prepare"].Completed.Status)
			require.Nil(t, s.Waits.Actions["prepare"].Completed.P90Seconds)
		}
	}
	for k, delta := range map[string]int{"invalidation_backlog": 1, "pending_media_deletion": 2, "unknown_stop": 1, "duplicate_reminder": 0, "late_reminder": 1} {
		before := base.Risks[k].Observed
		after := report.Risks[k].Observed
		require.NotNil(t, before, k)
		require.NotNil(t, after, k)
		require.Equal(t, before.Count+delta, after.Count, k)
		if delta > 0 {
			require.NotNil(t, after.OldestSeconds, k)
			require.Positive(t, *after.OldestSeconds, k)
		}
	}
	for _, k := range []string{"unreachable_action", "uncertain_operation", "restore_failure"} {
		require.Nil(t, report.Risks[k].Observed)
		require.Equal(t, "unavailable", report.Risks[k].Status)
	}
	b, err := json.Marshal(report)
	require.NoError(t, err)
	require.NotRegexp(t, "[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}|synthetic-private|user_id|item_id|author_key|receipt_ref|person_ref|token_digest", string(b))
	_, err = conn.Exec(ctx, "UPDATE public.work_mode SET extensions='{}' WHERE singleton")
	require.NoError(t, err)
	after, err := Read(ctx, conn, from, until)
	require.NoError(t, err)
	for _, g := range after.Groups {
		if g.ReviewMode == "unanimous" {
			require.Equal(t, []string{"items", "consensus"}, g.Features)
			checkFraction(t, g.Summary.Accepted14, 1, 2)
			require.Empty(t, g.Summary.Waits.Actions)
		}
	}
}

func TestPostgresPublicationConstraintsAndErasure(t *testing.T) {
	conn := metricsSetup(t)
	checks, err := os.ReadFile("testdata/constraints.sql")
	require.NoError(t, err)
	tx, err := conn.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(t.Context(), string(checks))
	require.NoError(t, err)
}
