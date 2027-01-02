package collaboration

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

type observedInventory struct {
	pgx.Tx
	plans     []string
	failAfter int
}

func (tx *observedInventory) Query(ctx context.Context, query string, args ...any) (pgx.Rows, error) {
	var plan string
	if err := tx.Tx.QueryRow(ctx, "SHOW jit").Scan(&plan); err != nil {
		return nil, err
	}
	tx.plans = append(tx.plans, plan)
	if len(tx.plans) == tx.failAfter {
		return nil, errors.New("stopped during inventory")
	}
	return tx.Tx.Query(ctx, query, args...)
}

func TestNextInventoryScopedPlanningPG(t *testing.T) {
	base := inventoryProbe(t)
	ctx := t.Context()
	catalog, err := nextInspectCatalog(ctx, base)
	require.NoError(t, err)
	require.GreaterOrEqual(t, catalog.version, int64(119))
	var now time.Time
	require.NoError(t, base.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now))
	for _, mode := range []string{"on", "off"} {
		t.Run(mode, func(t *testing.T) {
			for _, stop := range []int{0, 1} {
				tx, err := base.Begin(ctx)
				require.NoError(t, err)
				watch := &observedInventory{Tx: tx, failAfter: stop}
				var initial string
				require.NoError(t, tx.QueryRow(ctx, "SELECT set_config('jit',$1,true)", mode).Scan(&initial))
				require.Equal(t, mode, initial)
				result, err := catalog.inventory(ctx, watch, now, nil)
				if stop > 0 {
					require.Error(t, err)
					require.Nil(t, result)
					require.Len(t, watch.plans, stop)
				} else {
					require.NoError(t, err)
					require.Len(t, watch.plans, int(catalog.version-118))
					require.Len(t, obj(result.report, "packages"), len(watch.plans))
				}
				for _, plan := range watch.plans {
					require.Equal(t, "off", plan)
				}
				var restored string
				require.NoError(t, tx.QueryRow(ctx, "SHOW jit").Scan(&restored))
				require.Equal(t, mode, restored)
				require.NoError(t, tx.Rollback(ctx))
			}
		})
	}
}
