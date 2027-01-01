package collaboration

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

type deskFlowBatchProbe struct {
	pgx.Tx
	size, calls, failAt, malformed int
	rollback                       bool
}

func (p *deskFlowBatchProbe) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if p.rollback && p.calls > 0 {
		return p.Tx.Exec(ctx, "ROLLBACK TO SAVEPOINT missing_flow_probe")
	}
	return p.Tx.Exec(ctx, sql, args...)
}

func (p *deskFlowBatchProbe) SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults {
	p.calls++
	p.size = b.Len()
	if p.malformed > 0 && p.malformed <= p.size {
		shape := "SELECT 1,2"
		if p.failAt > 0 {
			shape += " LIMIT 0"
		}
		b.QueuedQueries[p.malformed-1] = &pgx.QueuedQuery{SQL: shape}
	}
	if p.failAt > 0 {
		q := &pgx.QueuedQuery{SQL: "SELECT 1/$1::int", Arguments: []any{0}}
		if p.failAt <= p.size {
			b.QueuedQueries[p.failAt-1] = q
		} else {
			b.QueuedQueries = append(b.QueuedQueries, q)
		}
	}
	return p.Tx.SendBatch(ctx, b)
}

func TestNextDeskFlowBatchFailureBranchesPG(t *testing.T) {
	d := newDeskLoadProbe(t, nil)
	actors := d.seedLoad(2)
	ctx := t.Context()
	tx, err := d.p.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	probe := &deskFlowBatchProbe{Tx: tx}
	c := &command{cfg: d.cfg, tx: probe, ctx: ctx, actor: d.users[actors[0]], epoch: 1, realm: "next", kind: "/desk"}
	require.NoError(t, c.loadMode(" FOR SHARE", false))
	require.NoError(t, c.authenticate())
	require.NoError(t, c.loadNextPolicy())
	_, err = tx.Exec(ctx, "SET LOCAL lock_timeout='850ms';SET LOCAL statement_timeout='1500ms';SET LOCAL join_collapse_limit=6")
	require.NoError(t, err)
	visit := func(failAt, malformed int) {
		t.Helper()
		*probe = deskFlowBatchProbe{Tx: tx, failAt: failAt, malformed: malformed}
		flows, err := deskScanSource(c, "flows", deskQuery{Purpose: "desk"})
		require.Equal(t, 1, probe.calls)
		require.Equal(t, 4, probe.size)
		if failAt == 0 && malformed == 0 {
			require.NoError(t, err)
			require.Len(t, flows.rows, 1)
			require.Equal(t, "flows", flows.rows[0].source)
		} else {
			require.Error(t, err)
			require.Empty(t, flows.rows)
			if failAt > 0 {
				var sqlErr *pgconn.PgError
				require.True(t, errors.As(err, &sqlErr), "%T", err)
				require.Equal(t, "22012", sqlErr.Code)
			}
		}
		var lock, statement, join string
		require.NoError(t, tx.QueryRow(ctx, "SELECT current_setting('lock_timeout'),current_setting('statement_timeout'),current_setting('join_collapse_limit')").Scan(&lock, &statement, &join))
		require.Equal(t, []string{"850ms", "1500ms", "6"}, []string{lock, statement, join})
		work, err := deskScanSource(c, "work", deskQuery{Purpose: "desk"})
		require.NoError(t, err)
		require.Len(t, work.rows, 196)
		t.Logf("fault=%d malformed=%d calls=%d statements=%d work=%d", failAt, malformed, probe.calls, probe.size, len(work.rows))
	}
	visit(0, 0)
	for fault := 1; fault <= 5; fault++ {
		visit(fault, 0)
	}
	for malformed := 1; malformed <= 4; malformed++ {
		visit(0, malformed)
	}
	visit(5, 2)
	visit(0, 0)
	*probe = deskFlowBatchProbe{Tx: tx, failAt: 4, rollback: true}
	_, err = deskScanSource(c, "flows", deskQuery{Purpose: "desk"})
	require.Error(t, err)
	var causes interface{ Unwrap() []error }
	require.ErrorAs(t, err, &causes)
	issues := causes.Unwrap()
	require.Len(t, issues, 2)
	var query, rollback *pgconn.PgError
	require.ErrorAs(t, issues[0], &query)
	require.ErrorAs(t, issues[1], &rollback)
	require.Equal(t, "22012", query.Code)
	require.Equal(t, "3B001", rollback.Code)
	_, err = tx.Exec(ctx, "ROLLBACK TO SAVEPOINT desk_source; RELEASE SAVEPOINT desk_source")
	require.NoError(t, err)
	visit(0, 0)
}
