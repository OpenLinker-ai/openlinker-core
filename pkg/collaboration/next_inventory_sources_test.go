package collaboration

import (
	"context"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func inventoryProbe(t *testing.T) pgx.Tx {
	t.Helper()
	dsn := os.Getenv("GOVERNANCE_FACTS_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires disposable local v6_recovery_*_ops template")
	}
	config, err := pgx.ParseConfig(dsn)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(config.Database, "v6_recovery_") && strings.HasSuffix(config.Database, "_ops"))
	require.True(t, strings.HasPrefix(config.Host, "/") || config.Host == "127.0.0.1" || config.Host == "::1" || config.Host == "localhost")
	conn, err := pgx.ConnectConfig(t.Context(), config)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.Background())) })
	tx, err := conn.Begin(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, tx.Rollback(context.Background())) })
	var ok bool
	require.NoError(t, tx.QueryRow(t.Context(), `SELECT current_database()=$1 AND current_setting('server_version_num')::int/10000=16
	 AND NOT EXISTS (SELECT FROM public.users) AND NOT EXISTS (SELECT FROM public.work_items)`, config.Database).Scan(&ok))
	require.True(t, ok)
	return tx
}

func TestNextInventorySQLProbe(t *testing.T) {
	parent := inventoryProbe(t)
	tables := []string{"work_next_control", "runtime_artifact_sources", "interaction_receipt_control", "work_desk_occurrences",
		"work_preference_policy", "work_handover_fences", "work_check_groups", "work_regression_runs", "work_proof_guards",
		"work_share_snapshots", "work_session_scopes", "work_proposal_uploads", "work_review_anchors", "web_login_instances",
		"work_device_subscriptions", "runtime_delegation_policy", "runtime_delegation_capacity"}
	seen := map[string]bool{}
	for idx, table := range tables {
		v := 119 + int64(idx)
		t.Run(strconv.FormatInt(v, 10), func(t *testing.T) {
			tx, err := parent.Begin(t.Context())
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, tx.Rollback(context.Background())) })
			var installed bool
			require.NoError(t, tx.QueryRow(t.Context(), "SELECT to_regclass('public.'||$1) IS NOT NULL", table).Scan(&installed))
			if !installed {
				var version int64
				require.NoError(t, tx.QueryRow(t.Context(), "SELECT version FROM public.schema_migrations WHERE NOT dirty").Scan(&version))
				require.Less(t, version, v)
				t.Skip("package not installed in incremental SQL probe")
			}
			source, ok := nextInventorySources[v]
			require.True(t, ok, "installed module must be classified")
			require.Contains(t, source.tables, table)
			var n int64
			for _, name := range source.tables {
				require.False(t, seen[name])
				seen[name] = true
				var m int64
				require.NoError(t, tx.QueryRow(t.Context(), "SELECT count(*) FROM "+pgx.Identifier{"public", name}.Sanitize()).Scan(&m))
				n += m
			}
			var rows, unresolved, missing, difference, unsafe int64
			var invalid bool
			require.NoError(t, tx.QueryRow(t.Context(), `SELECT coalesce(sum(amount),0),coalesce(sum(blocked),0),
				coalesce(sum(gaps),0),coalesce(sum(bytes),0),coalesce(sum(hazards),0),coalesce(bool_or(invalid),false)
				FROM (`+source.aggregate()+`) s(domain,state,amount,oldest,blocked,gaps,bytes,hazards,invalid)`, time.Now()).Scan(
				&rows, &unresolved, &missing, &difference, &unsafe, &invalid))
			require.False(t, invalid)
			require.GreaterOrEqual(t, rows, n)
			require.Zero(t, unresolved)
			require.Zero(t, missing)
			require.Zero(t, difference)
			require.Zero(t, unsafe)
			t.Logf("package=%s tables=%d rows=%d observed=%d", source.name, len(source.tables), n, rows)
		})
	}
}
