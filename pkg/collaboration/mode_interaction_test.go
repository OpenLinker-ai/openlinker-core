package collaboration

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestModeChangeRequiresInteractionReconciliation(t *testing.T) {
	f := fixtureWork(t)
	ctx := t.Context()
	change := *f.cfg
	change.WorkExtensions = "interactions:on"
	require.NoError(t, ChangeMode(ctx, f.p, &change))
	tx, err := f.p.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(ctx, `CREATE FUNCTION pg_temp.fail_reconciliation() RETURNS trigger LANGUAGE plpgsql AS $f$
 BEGIN RAISE EXCEPTION 'injected close failure'; END $f$;
 CREATE TRIGGER fail_test_reconciliation BEFORE UPDATE ON interaction_requests
 FOR EACH STATEMENT EXECUTE FUNCTION pg_temp.fail_reconciliation()`)
	require.NoError(t, err)
	require.ErrorContains(t, applyModeTx(ctx, f.p, tx, f.cfg), "injected close failure")
	require.NoError(t, tx.Rollback(ctx))
	var unchanged string
	require.NoError(t, f.p.QueryRow(ctx, "SELECT extensions->>'interactions' FROM work_mode WHERE singleton").Scan(&unchanged))
	require.Equal(t, "on", unchanged)
	require.NoError(t, ChangeMode(ctx, f.p, f.cfg))
}
