package collaboration

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

type deskVisibilityPlan struct {
	sql  string
	args pgx.NamedArgs
}

func (p *deskVisibilityPlan) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if len(q.Args) == 1 {
		if args, ok := q.Args[0].(pgx.NamedArgs); ok && args["deployment"] != nil && args["items"] != nil && args["actor"] != nil {
			p.sql, p.args = q.SQL, args
		}
	}
	return ctx
}
func (*deskVisibilityPlan) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestNextDeskCurrentOwnerLookupBoundPG(t *testing.T) {
	d := newDeskLoadProbe(t, nil)
	actors := d.seedLoad(4)
	ctx := t.Context()
	cfg := d.p.Config().ConnConfig.Copy()
	p := &deskVisibilityPlan{}
	cfg.Tracer = p
	db, err := pgx.ConnectConfig(ctx, cfg)
	require.NoError(t, err)
	defer db.Close(context.Background())
	tx, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	exec := func(stmt string, args ...any) {
		t.Helper()
		_, err := tx.Exec(ctx, stmt, args...)
		require.NoError(t, err)
	}
	c := &command{cfg: d.cfg, actor: d.users[actors[0]], epoch: 1, tx: tx, ctx: ctx, realm: "next", kind: "/desk"}
	require.NoError(t, c.loadMode(" FOR SHARE", false))
	require.NoError(t, c.authenticate())
	require.NoError(t, c.loadNextPolicy())
	exec(`CREATE TEMP TABLE work_terms(LIKE public.work_terms INCLUDING ALL) ON COMMIT DROP;
	INSERT INTO pg_temp.work_terms SELECT * FROM public.work_terms;
	SET LOCAL plan_cache_mode=force_generic_plan`)
	read := func(keys []string, count int) []deskRow {
		t.Helper()
		p.sql = ""
		batch, err := deskScanSource(c, "work", deskQuery{Purpose: "desk", Keys: keys})
		require.NoError(t, err)
		require.Len(t, batch.rows, count)
		require.NotEmpty(t, p.sql)
		return batch.rows
	}
	explain := func(label string) {
		t.Helper()
		type node struct {
			Alias string
			Loops int `json:"Actual Loops"`
			Plans []node
		}
		var info []struct{ Plan node }
		require.NoError(t, tx.QueryRow(ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+p.sql, p.args).Scan(&info))
		require.Len(t, info, 1)
		nodes := []node{info[0].Plan}
		checks := 0
		for len(nodes) > 0 {
			child := nodes[0]
			nodes = append(nodes[1:], child.Plans...)
			if child.Alias == "current_owner" {
				checks += child.Loops
			}
		}
		t.Logf("%s owner visits=%d", label, checks)
		require.LessOrEqual(t, checks, 1)
	}
	var item string
	for _, phase := range []string{"fresh", "analyzed"} {
		if phase == "analyzed" {
			exec("ANALYZE pg_temp.work_terms")
		}
		rows := read(nil, 196)
		for _, row := range rows {
			if row.Kind == "prepare" {
				item = row.ItemID
			}
		}
		require.NotEmpty(t, item)
		explain(phase + " list")
		read([]string{item}, 6)
		explain(phase + " detail")
	}
	exec("SAVEPOINT active_owner")
	exec(`UPDATE pg_temp.work_terms SET ended_at=clock_timestamp(),to_seq=2,version=2 WHERE item_id=$1 AND slot='O'`, item)
	read([]string{item}, 0)
	exec("ROLLBACK TO SAVEPOINT active_owner; RELEASE SAVEPOINT active_owner")
	other := d.users["a"]
	exec("UPDATE pg_temp.work_terms SET user_id=$2 WHERE item_id=$1 AND slot='O'", item, other)
	require.Equal(t, "prepare", read([]string{item}, 1)[0].Kind)
	exec("UPDATE work_accounts SET pilot=false,eligible=false WHERE user_id=$1", other)
	read([]string{item}, 0)
	exec("UPDATE work_accounts SET pilot=true,eligible=true WHERE user_id=$1", other)
	read([]string{item}, 0)
	exec("UPDATE pg_temp.work_terms SET epoch=epoch+1 WHERE user_id=$1 AND item_id=$2 AND ended_at IS NULL", other, item)
	require.Equal(t, "prepare", read([]string{item}, 1)[0].Kind)
	c.epoch++
	read([]string{item}, 0)
}
