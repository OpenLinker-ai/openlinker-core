package collaboration

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

type deskRoundTrips struct{ count int }

func (r *deskRoundTrips) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	r.count++
	return ctx
}

func (*deskRoundTrips) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestNextDeskSourceIsolationRoundTripsPG(t *testing.T) {
	d := newDeskProbe(t)
	ctx := t.Context()
	trips := &deskRoundTrips{}
	cfg := d.p.Config().ConnConfig.Copy()
	cfg.Tracer = trips
	db, err := pgx.ConnectConfig(ctx, cfg)
	require.NoError(t, err)
	defer db.Close(context.Background())
	tx, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	c := &command{cfg: d.cfg, actor: d.users["a"], epoch: 1, tx: tx, ctx: ctx, realm: "next", kind: "/desk"}
	require.NoError(t, c.loadMode("", false))
	_, err = tx.Exec(ctx, `SET LOCAL lock_timeout='900ms'; SET LOCAL statement_timeout='1400ms'; SET LOCAL join_collapse_limit=5;
 CREATE TEMP TABLE desk_outer_guard(flag int) ON COMMIT DROP; INSERT INTO desk_outer_guard VALUES(1)`)
	require.NoError(t, err)
	verify := func(name string, keys []string, blocked bool) int {
		t.Helper()
		_, err := tx.Exec(ctx, "SAVEPOINT desk_source; INSERT INTO desk_outer_guard VALUES(2)")
		require.NoError(t, err)
		before := trips.count
		batch, err := deskScanSource(c, name, deskQuery{Purpose: "handover", Keys: keys})
		calls := trips.count - before
		if blocked {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
			require.Empty(t, batch.rows)
		}
		var lock, statement, join string
		var count int
		require.NoError(t, tx.QueryRow(ctx, `SELECT current_setting('lock_timeout'),current_setting('statement_timeout'),current_setting('join_collapse_limit'),count(*) FROM desk_outer_guard`).Scan(&lock, &statement, &join, &count))
		require.Equal(t, []string{"900ms", "1400ms", "5"}, []string{lock, statement, join})
		require.Equal(t, 2, count)
		_, err = tx.Exec(ctx, "ROLLBACK TO SAVEPOINT desk_source; RELEASE SAVEPOINT desk_source")
		require.NoError(t, err)
		require.NoError(t, tx.QueryRow(ctx, "SELECT count(*) FROM desk_outer_guard").Scan(&count))
		require.Equal(t, 1, count)
		return calls
	}
	calls := verify("operations", nil, false)
	verify("flows", nil, false)
	verify("flows", make([]string, 101), true)
	verify("missing", nil, true)
	blocker, err := d.p.Begin(ctx)
	require.NoError(t, err)
	defer blocker.Rollback(context.Background())
	_, err = blocker.Exec(ctx, "SET LOCAL lock_timeout='300ms'; LOCK TABLE work_flows IN ACCESS EXCLUSIVE MODE")
	require.NoError(t, err)
	started := time.Now()
	verify("flows", nil, true)
	require.Less(t, time.Since(started), 450*time.Millisecond)
	require.NoError(t, blocker.Rollback(ctx))
	verify("flows", nil, false)
	require.Equal(t, calls, verify("operations", nil, false))
	require.LessOrEqual(t, calls, 3)
}

func TestNextDeskOwnerQualificationAcrossEntriesHTTP(t *testing.T) {
	d := newDeskProbe(t)
	item, owner := inboxHTTPPublish(d.workFixture, M{})
	original := d.get("a", "/actions?view=all")
	seats := map[string]M{}
	for _, group := range list(original, "items") {
		for _, a := range list(group.(M), "actions") {
			seats[str(a.(M), "action_id")] = a.(M)
		}
	}
	require.Len(t, seats, 2)
	require.NoError(t, d.h.Tick(t.Context()))
	old := map[string]string{}
	for _, a := range deskTestRows(d.read("a", "/desk?source=work")) {
		ref := str(obj(a, "target"), "action_ref")
		require.Contains(t, seats, ref)
		require.Equal(t, seats[ref]["allowed_actions"], a["allowed_actions"])
		require.Equal(t, seats[ref]["slot"], obj(a, "target")["slot"])
		require.Equal(t, "O", a["role"])
		require.Equal(t, "fill_seat", a["kind"])
		require.Equal(t, item, obj(a, "target")["item_id"])
		detail := d.read("a", "/desk/actions/"+str(a, "action_ref"))
		require.Equal(t, a["allowed_actions"], detail["allowed_actions"])
		require.Equal(t, a["target"], detail["target"])
		d.get("a", "/preferences/"+ref)
		var n string
		require.NoError(t, d.p.QueryRow(t.Context(), "SELECT id::text FROM work_notices WHERE entry_id=$1", ref).Scan(&n))
		d.get("a", "/notices/"+n)
		require.Equal(t, seats[ref]["subject_ref"], d.get("a", "/notices/"+n+"/target"))
		old[ref] = str(a, "action_ref")
	}
	require.Len(t, old, 2)
	inboxHTTPAppoint(d.workFixture, item, owner, "L", "b")
	for ref, action := range old {
		if seats[ref]["slot"] != "L" {
			continue
		}
		d.read("a", "/desk/actions/"+action, 404)
		d.send("a", "GET", "/preferences/"+ref, nil, "", "", 404)
	}
	row := d.action("b", "mine", "prepare")
	target := str(obj(row, "target"), "action_ref")
	require.NoError(t, d.h.Tick(t.Context()))
	var n string
	require.NoError(t, d.p.QueryRow(t.Context(), "SELECT id::text FROM work_notices WHERE entry_id=$1", target).Scan(&n))
	d.get("b", "/preferences/"+target)
	d.get("b", "/notices/"+n+"/target")
	d.exec("UPDATE work_accounts SET pilot=false,eligible=false WHERE user_id=$1", d.users["a"])
	d.read("b", "/desk/actions/"+str(row, "action_ref"), 404)
	require.Empty(t, deskTestRows(d.read("b", "/desk?source=work")))
	for _, path := range []string{"/preferences/" + target, "/notices/" + n, "/notices/" + n + "/target"} {
		d.send("b", "GET", path, nil, "", "", 404)
	}
	require.Empty(t, list(d.get("b", "/actions?view=all"), "items"))
}
