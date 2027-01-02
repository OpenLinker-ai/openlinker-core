package runtime_test

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

func TestNextBatchSchema(t *testing.T) {
	dsn := os.Getenv("BATCH_MIGRATION_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires fresh local disposable BATCH_MIGRATION_DATABASE_URL")
	}
	cfg, err := pgx.ParseConfig(dsn)
	require.NoError(t, err)
	require.True(t, strings.HasSuffix(cfg.Database, "_test") && (strings.HasPrefix(cfg.Host, "/") || cfg.Host == "127.0.0.1" || cfg.Host == "::1"))
	db, err := pgx.ConnectConfig(t.Context(), cfg)
	require.NoError(t, err)
	defer db.Close(context.Background())
	var clean bool
	require.NoError(t, db.QueryRow(t.Context(), `SELECT to_regclass('public.runtime_delegation_policy') IS NULL AND to_regclass('public.runtime_delegation_queue') IS NULL AND NOT EXISTS(SELECT FROM runs)`).Scan(&clean))
	require.True(t, clean)
	exec := func(query string) { t.Helper(); _, err := db.Exec(t.Context(), query); require.NoError(t, err) }
	migrate := func(ver, dir string, blocked bool) {
		t.Helper()
		raw, err := os.ReadFile("../../migrations/" + ver + "." + dir + ".sql")
		require.NoError(t, err)
		_, err = db.Exec(t.Context(), string(raw))
		if !blocked {
			require.NoError(t, err)
			return
		}
		var dbErr *pgconn.PgError
		require.ErrorAs(t, err, &dbErr)
		require.Equal(t, "55000", dbErr.Code)
		exec("ROLLBACK")
	}
	a, b := "134_runtime_delegation_authority", "135_runtime_delegation_execution"
	migrate(a, "up", false)
	migrate(b, "up", false)
	var registered bool
	require.NoError(t, db.QueryRow(t.Context(), `SELECT to_regclass('public.runtime_delegation_waiters') IS NOT NULL AND EXISTS(SELECT FROM pg_attribute WHERE attrelid='public.runtime_delegation_slots'::regclass AND attname='needs_input' AND attnotnull)`).Scan(&registered))
	require.True(t, registered)
	migrate(b, "down", false)
	require.NoError(t, db.QueryRow(t.Context(), `SELECT to_regclass('public.runtime_delegation_waiters') IS NOT NULL`).Scan(&registered))
	require.False(t, registered)
	migrate(a, "down", false)
	migrate(a, "up", false)
	exec("INSERT INTO runtime_delegation_policy(deployment_id) VALUES ('test-batch')")
	var off bool
	require.NoError(t, db.QueryRow(t.Context(), "SELECT mode='disabled' AND max_parallel=1 FROM runtime_delegation_policy").Scan(&off))
	require.True(t, off)
	migrate(a, "down", true)
	migrate(b, "up", false)
	exec("INSERT INTO runtime_delegation_queue(deployment_id) VALUES ('test-batch')")
	migrate(b, "down", true)
	exec("TRUNCATE runtime_delegation_policy CASCADE")
	migrate(b, "down", false)
	migrate(a, "down", false)
}
