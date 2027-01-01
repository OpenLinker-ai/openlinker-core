package collaboration

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

type deskPageCalls struct{ deskRoundTrips }

func (m *deskPageCalls) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	m.count++
	return ctx
}
func (*deskPageCalls) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}
func (*deskPageCalls) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData)     {}

func TestNextDeskCursorSnapshotBudgetPG(t *testing.T) {
	d := newDeskProbe(t)
	ctx := t.Context()
	trips := &deskPageCalls{}
	cfg := d.p.Config().ConnConfig.Copy()
	cfg.Tracer = trips
	db, err := pgx.ConnectConfig(ctx, cfg)
	require.NoError(t, err)
	defer db.Close(context.Background())
	tx, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	c := &command{ctx: ctx, tx: tx, cfg: d.cfg, actor: d.users["a"], epoch: 1, realm: "next", kind: "/desk"}
	require.NoError(t, c.loadMode(" FOR SHARE", false))
	require.NoError(t, c.authenticate())
	sample := func() deskPage {
		return deskPage{Filter: deskFilter{Purpose: "desk", Lane: "mine", Limit: 20}, Login: "l", Site: "s", Policy: "p", AsOf: c.now, Expiry: c.now.Add(time.Minute), Fences: map[string]deskFence{"work": {State: "ready"}}, Members: []deskMember{}}
	}
	for _, n := range []int{0, 1, 200} {
		page := sample()
		for i := range n {
			page.Members = append(page.Members, deskMember{Source: "sessions", Key: "组合\u2028/\n\\\"" + strconv.Itoa(i), Ref: "action-" + strconv.Itoa(i), Revision: "D7", Group: "group<&>", Lane: "mine"})
		}
		before := trips.count
		first, err := page.cursor(c, "groups", 1, "", "", "")
		require.NoError(t, err)
		count := trips.count - before
		require.NotEmpty(t, page.ID)
		require.NotEmpty(t, first)
		t.Logf("members=%d opens=%d", n, count)
		next, err := page.cursor(c, "groups", 1, "", "", "")
		require.NoError(t, err)
		require.Equal(t, first, next)
		var members []deskMember
		var children int
		require.NoError(t, tx.QueryRow(ctx, `SELECT members,(SELECT count(*) FROM work_desk_pages x WHERE x.page_ref=p.page_ref)
    FROM work_desk_page_sessions p WHERE p.page_ref=$1`, page.ID).Scan(&members, &children))
		require.Equal(t, 1, children)
		require.Equal(t, page.Members, members)
		if count > 2 {
			t.Errorf("opening one frozen page took %d database calls", count)
		}
	}
	old := sample()
	old.AsOf = c.now.Add(-time.Hour)
	old.Expiry = old.AsOf.Add(3 * time.Minute)
	_, err = old.cursor(c, "groups", 0, "", "", "")
	require.Error(t, err)
	require.Empty(t, old.ID)
	var stored int
	require.NoError(t, tx.QueryRow(ctx, `SELECT count(*) FROM work_desk_page_sessions WHERE user_id=$1 AND site_digest='s'`, c.actor).Scan(&stored))
	require.Equal(t, 3, stored)
}

func TestNextDeskCursorSamplesAfterWaitingPG(t *testing.T) {
	d := newDeskProbe(t)
	ctx := t.Context()
	holder, err := d.p.Begin(ctx)
	require.NoError(t, err)
	defer holder.Rollback(context.Background())
	tx, err := d.p.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	c := &command{ctx: ctx, tx: tx, cfg: d.cfg, actor: d.users["a"], epoch: 1, realm: "next", kind: "/desk"}
	require.NoError(t, c.loadMode(" FOR SHARE", false))
	require.NoError(t, c.authenticate())
	_, err = holder.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1,846375))", "desk.pages."+c.actor+".s")
	require.NoError(t, err)
	require.NoError(t, c.resample())
	p := deskPage{Filter: deskFilter{Purpose: "desk", Lane: "mine", Limit: 20}, Login: "l", Site: "s", Policy: "p", AsOf: c.now, Expiry: c.now.Add(220 * time.Millisecond), Fences: map[string]deskFence{}, Members: []deskMember{}}
	done := make(chan error, 1)
	pid := tx.Conn().PgConn().PID()
	go func() {
		_, e := p.cursor(c, "groups", 0, "", "", "")
		done <- e
	}()
	var sawWait, late bool
	for until := time.Now().Add(2 * time.Second); time.Now().Before(until); {
		var waiting bool
		err = holder.QueryRow(ctx, "SELECT EXISTS(SELECT FROM pg_locks WHERE pid=$1 AND locktype='advisory' AND NOT granted),clock_timestamp()>=$2", pid, p.Expiry).Scan(&waiting, &late)
		sawWait = sawWait || waiting
		if err != nil || late {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	unlock := holder.Rollback(ctx)
	result := <-done
	require.NoError(t, err)
	require.NoError(t, unlock)
	require.True(t, sawWait && late)
	require.Error(t, result)
	require.False(t, c.now.Before(p.Expiry))
	require.Empty(t, p.ID)
	var count int
	require.NoError(t, tx.QueryRow(ctx, "SELECT count(*) FROM work_desk_page_sessions WHERE user_id=$1 AND site_digest='s'", c.actor).Scan(&count))
	require.Zero(t, count)
}
