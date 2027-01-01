package runtime

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

type budgetPlanTx struct {
	pgx.Tx
	t *testing.T
}

func (q budgetPlanTx) explain(ctx context.Context, sql string, args ...any) {
	q.t.Helper()
	rows, err := q.Tx.Query(ctx, "EXPLAIN (ANALYZE,BUFFERS,TIMING OFF) "+sql, args...)
	require.NoError(q.t, err)
	plan, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(q.t, err)
	for _, line := range plan {
		q.t.Log(line)
	}
}

func (q budgetPlanTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	q.t.Helper()
	q.explain(ctx, sql, args...)
	return q.Tx.QueryRow(ctx, sql, args...)
}

func (q budgetPlanTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	q.t.Helper()
	q.explain(ctx, sql, args...)
	return q.Tx.Query(ctx, sql, args...)
}

func MeasureDelegationBudgetForTesting(t *testing.T, tx pgx.Tx, actor, parent uuid.UUID) (int, int, int64) {
	t.Helper()
	ctx := t.Context()
	before := delegationBudgetScans(t, tx)
	require.NoError(t, lockDelegationBudget(ctx, tx, actor))
	started := time.Now()
	b, err := delegationBudget(ctx, tx, actor, parent, 500)
	require.NoError(t, err)
	t.Logf("budget query %v", time.Since(started))
	measured, err := delegationBudget(ctx, budgetPlanTx{Tx: tx, t: t}, actor, parent, 500)
	require.NoError(t, err)
	require.Equal(t, b, measured)
	inspected := delegationBudgetScans(t, tx)
	require.GreaterOrEqual(t, inspected, before)
	return b.free, b.keys, inspected - before
}

func delegationBudgetScans(t *testing.T, tx pgx.Tx) int64 {
	t.Helper()
	var inspected int64
	var stats string
	require.NoError(t, tx.QueryRow(t.Context(), `SELECT string_agg(relname||':'||seq_tup_read||':'||idx_tup_fetch,','), coalesce(sum(seq_tup_read),0)::bigint
        FROM pg_stat_xact_user_tables
        WHERE relname IN ('run_delegations','runtime_delegation_capacity','runs','runtime_delegation_authorizations')`).Scan(&stats, &inspected))
	t.Log(stats)
	return inspected
}
