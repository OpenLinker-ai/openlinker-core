package collaboration

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

type nextPolicyReads struct {
	pgx.Tx
	groups []int
}

func (r *nextPolicyReads) QueryRow(ctx context.Context, query string, args ...any) pgx.Row {
	r.groups = append(r.groups, 1)
	return r.Tx.QueryRow(ctx, query, args...)
}

func (r *nextPolicyReads) Query(ctx context.Context, query string, args ...any) (pgx.Rows, error) {
	r.groups = append(r.groups, 1)
	return r.Tx.Query(ctx, query, args...)
}

func (r *nextPolicyReads) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	r.groups = append(r.groups, batch.Len())
	return r.Tx.SendBatch(ctx, batch)
}

func TestNextGovPolicyReadBudgetPG(t *testing.T) {
	p := govSite(t)
	ctx := t.Context()
	actor := p.users[0]
	run := func(t *testing.T, actorID string, allowed, eligible bool) {
		t.Helper()
		tx, err := p.pool.Begin(ctx)
		require.NoError(t, err)
		defer tx.Rollback(context.Background())
		spy := &nextPolicyReads{Tx: tx}
		c := &command{cfg: p.cfg, mode: "on", actor: actorID, eligible: allowed, realm: "next", tx: spy, ctx: ctx}
		require.NoError(t, c.loadMode(" FOR SHARE", false))
		spy.groups = nil
		require.NoError(t, c.loadNextPolicy())
		require.NotNil(t, c.nextState)
		require.Equal(t, eligible, c.nextState.eligible)
		require.True(t, c.nextState.coherent)
		require.NoError(t, c.loadNextPolicy())
		if actorID == "" {
			require.Equal(t, []int{1, 2}, spy.groups)
		} else {
			require.Equal(t, []int{1, 3}, spy.groups)
		}
	}
	t.Run("anonymous", func(t *testing.T) { run(t, "", false, true) })
	t.Run("all", func(t *testing.T) { run(t, actor, true, true) })
	t.Run("oldGate", func(t *testing.T) { run(t, actor, false, false) })
	_, err := p.pool.Exec(ctx, "INSERT INTO work_next_members(user_id,enabled) VALUES($1,false)", actor)
	require.NoError(t, err)
	t.Run("disabled", func(t *testing.T) { run(t, actor, true, false) })
	_, err = p.pool.Exec(ctx, "UPDATE work_next_members SET enabled=true WHERE user_id=$1", actor)
	require.NoError(t, err)
	t.Run("enabled", func(t *testing.T) { run(t, actor, true, true) })
}

func TestNextGovPolicyReadLocksPG(t *testing.T) {
	p := govSite(t)
	ctx := t.Context()
	actor := p.users[0]
	_, err := p.pool.Exec(ctx, "INSERT INTO work_next_members(user_id,enabled) VALUES($1,true)", actor)
	require.NoError(t, err)
	conn, err := p.pool.Acquire(ctx)
	require.NoError(t, err)
	defer conn.Release()
	for _, row := range []struct{ name, query, arg string }{
		{"member", "SELECT 1 FROM work_next_members WHERE user_id=$1 FOR UPDATE NOWAIT", actor},
		{"policy", "SELECT 1 FROM work_next_policies WHERE feature=$1 FOR UPDATE NOWAIT", "desk"},
	} {
		t.Run(row.name, func(t *testing.T) {
			peer, e := p.pool.Begin(ctx)
			require.NoError(t, e)
			defer peer.Rollback(context.Background())
			var one int
			require.NoError(t, peer.QueryRow(ctx, row.query, row.arg).Scan(&one))
			tx, e := conn.Begin(ctx)
			require.NoError(t, e)
			defer tx.Rollback(context.Background())
			_, e = tx.Exec(ctx, "SET LOCAL lock_timeout='80ms'")
			require.NoError(t, e)
			spy := &nextPolicyReads{Tx: tx}
			c := &command{cfg: p.cfg, mode: "on", actor: actor, eligible: true, realm: "next", ctx: ctx, tx: spy}
			require.NoError(t, c.loadMode(" FOR SHARE", false))
			spy.groups = nil
			var lock *pgconn.PgError
			require.ErrorAs(t, c.loadNextPolicy(), &lock)
			require.Equal(t, "55P03", lock.Code)
			require.Nil(t, c.nextState)
			require.NoError(t, tx.Rollback(ctx))
			require.NoError(t, peer.Rollback(ctx))
			retry, e := conn.Begin(ctx)
			require.NoError(t, e)
			defer retry.Rollback(context.Background())
			c.tx = retry
			require.NoError(t, c.loadMode(" FOR SHARE", false))
			require.NoError(t, c.loadNextPolicy())
			require.True(t, c.nextState.eligible && c.nextState.coherent)
			e = p.pool.QueryRow(ctx, row.query, row.arg).Scan(&one)
			require.ErrorAs(t, e, &lock)
			require.Equal(t, "55P03", lock.Code)
			require.Equal(t, []int{1, 3}, spy.groups)
		})
	}
}
