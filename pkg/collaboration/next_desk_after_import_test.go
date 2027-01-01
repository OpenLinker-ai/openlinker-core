package collaboration

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func TestNextDeskAfterImportPlansPG(t *testing.T) {
	d := newDeskLoadProbe(t, nil)
	actors := d.seedLoad(25)
	ctx := t.Context()
	db, err := pgx.ConnectConfig(ctx, d.p.Config().ConnConfig.Copy())
	require.NoError(t, err)
	defer db.Close(context.Background())
	tx, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	run := func(stmt string) {
		t.Helper()
		_, err := tx.Exec(ctx, stmt)
		require.NoError(t, err)
	}
	tables := []string{"work_items", "work_terms", "work_inbox_entries", "work_flows", "work_stages", "work_sessions", "work_launches"}
	for _, name := range tables {
		table := pgx.Identifier{name}.Sanitize()
		run("CREATE TEMP TABLE " + table + " (LIKE public." + table + " INCLUDING ALL) ON COMMIT DROP")
		fill := "INSERT INTO pg_temp." + table + " SELECT * FROM public." + table
		run(fill)
		run("DELETE FROM pg_temp." + table)
		run("ANALYZE pg_temp." + table)
		run(fill)
	}
	var stale int
	require.NoError(t, tx.QueryRow(ctx, `SELECT count(*) FROM pg_class WHERE relnamespace=pg_my_temp_schema()
 AND relname=ANY($1::text[]) AND reltuples=0 AND relpages>0`, tables).Scan(&stale))
	require.Equal(t, len(tables), stale)
	visits := func() int64 {
		t.Helper()
		var n int64
		require.NoError(t, tx.QueryRow(ctx, `SELECT COALESCE(sum(seq_tup_read+idx_tup_fetch),0)::bigint
 FROM pg_stat_xact_user_tables s JOIN pg_class a ON a.oid=s.relid
 WHERE a.relnamespace=pg_my_temp_schema()`).Scan(&n))
		return n
	}
	plan := func() string {
		t.Helper()
		var settings string
		require.NoError(t, tx.QueryRow(ctx, `SELECT concat_ws(',',current_setting('enable_indexscan'),current_setting('enable_nestloop'),
 current_setting('enable_seqscan'),current_setting('jit'),current_setting('join_collapse_limit'))`).Scan(&settings))
		return settings
	}
	for _, phase := range []string{"stale", "analyzed"} {
		if phase == "analyzed" {
			for _, name := range tables {
				run("ANALYZE pg_temp." + pgx.Identifier{name}.Sanitize())
			}
		}
		for _, mode := range []string{"force_custom_plan", "force_generic_plan"} {
			run("SET LOCAL plan_cache_mode=" + mode)
			c := &command{cfg: d.cfg, actor: d.users[actors[0]], epoch: 1, tx: tx, ctx: ctx, realm: "next", kind: "/desk"}
			require.NoError(t, c.loadMode(" FOR SHARE", false))
			require.NoError(t, c.authenticate())
			require.NoError(t, c.loadNextPolicy())
			settings := plan()
			for _, source := range []string{"work", "flows"} {
				scope := deskSourceScope{adjacent: mode == "force_generic_plan"}
				if scope.adjacent {
					_, err = scope.scan(c, "operations", deskQuery{Purpose: "desk"})
					require.NoError(t, err)
				}
				before := visits()
				batch, err := scope.scan(c, source, deskQuery{Purpose: "desk"})
				require.NoError(t, scope.close(c))
				reads := visits() - before
				t.Logf("%s %s source=%s visits=%d actions=%d", phase, mode, source, reads, len(batch.rows))
				require.Equal(t, settings, plan())
				t.Run(phase+"/"+mode+"/"+source, func(t *testing.T) {
					require.NoError(t, err)
					require.Len(t, batch.rows, map[string]int{"work": 196, "flows": 1}[source])
					require.Positive(t, reads)
					limit := int64(24000)
					if phase == "analyzed" {
						limit = 9000
					}
					require.LessOrEqual(t, reads, limit)
				})
			}
		}
	}
}
