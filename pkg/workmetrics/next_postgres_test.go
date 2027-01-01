package workmetrics

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func TestNextMetricsPostgresMissingAndRollback(t *testing.T) {
	db := nextMetricsDB(t)
	ctx := t.Context()
	for _, id := range []string{"", "private", uuid.NewString()} {
		_, err := ReadNext(ctx, db, id)
		require.Error(t, err)
	}
	var id string
	require.NoError(t, db.QueryRow(ctx, nextMetricsOpenWindow+" RETURNING id::text").Scan(&id))
	t.Cleanup(func() {
		_, err := db.Exec(context.Background(), "DELETE FROM public.work_next_metric_events WHERE window_id=$1", id)
		require.NoError(t, err)
		_, err = db.Exec(context.Background(), "DELETE FROM public.work_next_metric_windows WHERE id=$1", id)
		require.NoError(t, err)
	})
	r, err := ReadNext(ctx, db, id)
	require.NoError(t, err)
	require.Equal(t, "no_samples", r.Status)
	require.False(t, r.Authorized)
	require.Nil(t, r.Handling.MedianMS)
	require.Equal(t, "unavailable", r.ReadProbe)
	write := func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO public.work_next_metric_events
            (window_id,kind,source,occurrence,generation,occurred_at,expires_at,cohort,entry,role,features)
            VALUES ($1,'unknown_started','regression',repeat('d',64),1,clock_timestamp(),clock_timestamp()+interval '1 hour',
            'pilot','next','operator',ARRAY['items','desk','regression'])`, id)
		return err
	}
	tx, err := db.Begin(ctx)
	require.NoError(t, err)
	require.NoError(t, write(tx))
	require.NoError(t, tx.Rollback(ctx))
	r, err = ReadNext(ctx, db, id)
	require.NoError(t, err)
	require.Equal(t, "no_samples", r.Status)
	require.NoError(t, pgx.BeginFunc(ctx, db, write))
	r, err = ReadNext(ctx, db, id)
	require.NoError(t, err)
	require.Equal(t, 1, r.Unknown.Count)
	require.NotNil(t, r.Unknown.OldestSeconds)
	require.Equal(t, 1, r.Events["unknown_started"])
	require.Zero(t, r.Actions)
	require.Zero(t, r.Items)
	data, err := json.Marshal(r)
	require.NoError(t, err)
	require.NotContains(t, string(data), id)
	require.NotContains(t, string(data), "ddddddddddddddd")
	require.NotContains(t, string(data), "item_alias")
	require.NotContains(t, string(data), "occurrence")
	require.Equal(t, "engineering", r.Source)
	require.Equal(t, "team", r.Profile)
	_, err = db.Exec(ctx, "DELETE FROM public.work_next_metric_events WHERE window_id=$1", id)
	require.NoError(t, err)
	r, err = ReadNext(ctx, db, id)
	require.NoError(t, err)
	require.Equal(t, "partial", r.Status)
	require.Equal(t, int64(1), r.Discarded)
	require.Zero(t, r.Unknown.Count)
	require.Nil(t, r.Unknown.OldestSeconds)
	_, err = db.Exec(ctx, "UPDATE public.work_mode SET ready=false WHERE singleton")
	require.NoError(t, err)
	defer func() {
		_, e := db.Exec(context.Background(), "UPDATE public.work_mode SET ready=true WHERE singleton")
		require.NoError(t, e)
	}()
	_, err = ReadNext(ctx, db, id)
	require.Error(t, err)
}

func TestNextMetricsPostgresSyntheticIsolation(t *testing.T) {
	db := nextMetricsDB(t)
	ctx := t.Context()
	tx, err := db.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(ctx, "UPDATE public.work_next_control SET synthetic=true,initialized=true WHERE singleton")
	require.NoError(t, err)
	for _, source := range []string{"baseline", "trial"} {
		test, err := tx.Begin(ctx)
		require.NoError(t, err)
		_, err = test.Exec(ctx, `INSERT INTO public.work_next_metric_windows(
            deployment,incarnation,source,profile,build_sha256,inputs_sha256,rules_sha256,ends_at)
            SELECT deployment,incarnation,$1,'team',repeat('a',64),repeat('b',64),repeat('c',64),clock_timestamp()+interval '1 hour'
            FROM public.work_mode WHERE singleton`, source)
		require.Error(t, err)
		require.NoError(t, test.Rollback(ctx))
	}
	_, err = tx.Exec(ctx, nextMetricsOpenWindow)
	require.NoError(t, err)
}
