package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func TestWorkMetricsCLIReadOnlyPostgres(t *testing.T) {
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
	defer conn.Close(context.Background())
	_, err = conn.Exec(t.Context(), "SELECT pg_advisory_lock(118,5150)")
	require.NoError(t, err)
	var ready bool
	require.NoError(t, conn.QueryRow(t.Context(), "SELECT ready FROM public.work_mode WHERE singleton").Scan(&ready))
	defer func() {
		_, err := conn.Exec(context.Background(), "UPDATE public.work_mode SET ready=$1 WHERE singleton", ready)
		require.NoError(t, err)
	}()
	day := time.Now().UTC().AddDate(0, 0, -20)
	args := []string{"report", day.Format(time.DateOnly), day.AddDate(0, 0, 1).Format(time.DateOnly)}
	for _, allow := range []bool{false, true} {
		_, err = conn.Exec(t.Context(), "UPDATE public.work_mode SET ready=$1 WHERE singleton", allow)
		require.NoError(t, err)
		var out, diagnostic bytes.Buffer
		code := run(t.Context(), args, strings.NewReader(""), &out, &diagnostic, func(k string) string {
			require.Equal(t, "WORK_METRICS_DATABASE_URL", k)
			return dsn
		})
		if !allow {
			require.NotZero(t, code)
			require.Empty(t, out.String())
			require.JSONEq(t, `{"error":"report_unavailable"}`, diagnostic.String())
			continue
		}
		require.Zero(t, code, diagnostic.String())
		require.Empty(t, diagnostic.String())
		var result struct{ Source, Status, Timezone string }
		require.NoError(t, json.Unmarshal(out.Bytes(), &result))
		require.Equal(t, "postgresql", result.Source)
		require.Equal(t, "no_samples", result.Status)
		require.Equal(t, "UTC", result.Timezone)
		require.NotContains(t, out.String(), "ol_v3_metrics")
	}
}
