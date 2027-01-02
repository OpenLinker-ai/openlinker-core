package collaboration

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

type deskBoundaryProbe struct {
	settings int
	releases int
	combined int
	catalog  int
}

func (p *deskBoundaryProbe) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	if d.SQL == "SELECT to_regclass('public.work_session_scopes') IS NOT NULL" {
		p.catalog++
	}
	return ctx
}

func (p *deskBoundaryProbe) TraceBatchStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceBatchStartData) context.Context {
	queries := d.Batch.QueuedQueries
	if len(queries) >= 4 && queries[0].SQL == "ROLLBACK TO SAVEPOINT desk_source" &&
		queries[1].SQL == "SET LOCAL lock_timeout='45ms'" && queries[2].SQL == "SET LOCAL statement_timeout='470ms'" &&
		len(queries[len(queries)-1].Arguments) > 0 {
		p.combined++
	}
	return ctx
}

func (p *deskBoundaryProbe) TraceBatchQuery(_ context.Context, _ *pgx.Conn, d pgx.TraceBatchQueryData) {
	if d.SQL == "SET LOCAL statement_timeout='470ms'" && d.CommandTag.String() == "SET" {
		p.settings++
	}
}

func (*deskBoundaryProbe) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}
func (p *deskBoundaryProbe) TraceQueryEnd(_ context.Context, _ *pgx.Conn, d pgx.TraceQueryEndData) {
	switch d.CommandTag.String() {
	case "SET":
		p.settings++
	case "RELEASE":
		p.releases++
	}
}

func TestNextDeskPageSourceTransitionsPG(t *testing.T) {
	d := newDeskLoadProbe(t, nil)
	actors := d.seedLoad(2)
	ctx := t.Context()
	tracker := &deskBoundaryProbe{}
	cfg := d.p.Config().ConnConfig.Copy()
	cfg.Tracer = tracker
	db, err := pgx.ConnectConfig(ctx, cfg)
	require.NoError(t, err)
	defer db.Close(context.Background())
	tx, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	c := &command{cfg: d.cfg, actor: d.users[actors[0]], epoch: 1, tx: tx, ctx: ctx, realm: "next", kind: "/desk"}
	require.NoError(t, c.loadMode(" FOR SHARE", false))
	require.NoError(t, c.authenticate())
	require.NoError(t, c.loadNextPolicy())
	exec := func(sql string) {
		t.Helper()
		_, err := tx.Exec(ctx, sql)
		require.NoError(t, err)
	}
	exec(`SET LOCAL lock_timeout='900ms'; SET LOCAL statement_timeout='1800ms';SET LOCAL join_collapse_limit=7;
CREATE TEMP TABLE desk_scope_outer(x int) ON COMMIT DROP;INSERT INTO desk_scope_outer VALUES(1)`)
	visit := func(table, failed string) {
		t.Helper()
		var release func()
		if table != "" {
			block, err := d.p.Begin(ctx)
			require.NoError(t, err)
			defer block.Rollback(context.Background())
			_, err = block.Exec(ctx, "SET LOCAL lock_timeout='400ms'; LOCK TABLE "+pgx.Identifier{table}.Sanitize()+" IN ACCESS EXCLUSIVE MODE")
			require.NoError(t, err)
			release = func() { require.NoError(t, block.Rollback(ctx)) }
		}
		exec("SAVEPOINT desk_source; INSERT INTO desk_scope_outer VALUES(2)")
		*tracker = deskBoundaryProbe{}
		page := deskPage{Filter: deskFilter{Purpose: "desk", Lane: "mine", Limit: 20}, Fences: map[string]deskFence{}, Complete: true, AsOf: c.now}
		live, err := page.scan(c)
		require.NoError(t, err)
		if release != nil {
			release()
		}
		settings, releases := tracker.settings, tracker.releases
		var lock, statement, join string
		var count int
		require.NoError(t, tx.QueryRow(ctx, "SELECT current_setting('lock_timeout'),current_setting('statement_timeout'),current_setting('join_collapse_limit'),count(*) FROM desk_scope_outer").Scan(&lock, &statement, &join, &count))
		require.Equal(t, []string{"900ms", "1800ms", "7"}, []string{lock, statement, join})
		require.Equal(t, 2, count)
		exec("ROLLBACK TO SAVEPOINT desk_source; RELEASE SAVEPOINT desk_source")
		require.NoError(t, tx.QueryRow(ctx, "SELECT count(*) FROM desk_scope_outer").Scan(&count))
		require.Equal(t, 1, count)
		require.Equal(t, failed == "", page.Complete)
		require.Contains(t, page.Fences, "work")
		require.Contains(t, page.Fences, "flows")
		require.Contains(t, page.Fences, "access")
		for name, f := range page.Fences {
			if name == failed {
				require.Equal(t, "unknown", f.State)
			} else {
				require.Equal(t, "ready", f.State, name)
			}
		}
		if failed == "" {
			require.Len(t, live, 200)
		}
		for _, row := range live {
			require.NotEqual(t, failed, row.source)
		}
		t.Logf("%q sources=%d settings=%d releases=%d visible=%d", failed, len(page.Fences), settings, releases, len(live))
		require.Equal(t, len(page.Fences), settings)
		if failed == "" {
			require.Equal(t, 1, releases)
			require.Equal(t, len(page.Fences)-1, tracker.combined)
			require.Zero(t, tracker.catalog)
		} else {
			require.LessOrEqual(t, releases, 2)
		}
	}
	visit("", "")
	visit("collaboration_grants", "access")
	visit("work_stages", "flows")
	visit("work_inbox_entries", "work")
	visit("", "")
}
