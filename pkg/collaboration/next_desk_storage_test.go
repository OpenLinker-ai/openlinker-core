package collaboration

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func TestNextDeskWorkBatchStoragePG(t *testing.T) {
	d := newDeskLoadProbe(t, nil)
	actor := d.seedLoad(1)[0]
	ctx := t.Context()
	tx, err := d.p.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	c := &command{cfg: d.cfg, actor: d.users[actor], realm: "next", kind: "/desk", ctx: ctx, tx: tx}
	require.NoError(t, c.loadMode(" FOR SHARE", false))
	require.NoError(t, c.authenticate())
	require.NoError(t, c.loadNextPolicy())
	expected := map[string]M{}
	rows, err := tx.Query(ctx, `SELECT id::text, item_id::text, slot FROM work_inbox_entries WHERE user_id=$1 AND epoch=$2`, c.actor, c.epoch)
	require.NoError(t, err)
	for rows.Next() {
		var ref, item, slot string
		require.NoError(t, rows.Scan(&ref, &item, &slot))
		expected[ref] = M{"type": "item", "item_id": item, "slot": slot, "action_ref": ref}
	}
	require.NoError(t, rows.Err())
	require.Len(t, expected, 196)
	for _, purpose := range []string{"desk", "handover"} {
		t.Run(purpose, func(t *testing.T) {
			var batch deskBatch
			fetch := func() {
				batch, err = deskScanSource(c, "work", deskQuery{Purpose: purpose})
				if err != nil {
					t.Fatal(err)
				}
			}
			t.Logf("allocations %.0f", testing.AllocsPerRun(3, fetch))
			seen := map[string]bool{}
			groups := map[string]string{}
			live := deskRows{}
			lazy := 0
			var masked string
			for _, r := range batch.rows {
				if r.legacy == "" {
					continue
				}
				require.False(t, seen[r.legacy])
				seen[r.legacy] = true
				require.Equal(t, expected[r.legacy], r.view()["target"])
				require.Equal(t, expected[r.legacy], r.listAction().Target)
				require.Equal(t, r.ItemID, r.Key)
				if prior, ok := groups[r.ItemID]; ok {
					require.Equal(t, prior, r.group)
				}
				groups[r.ItemID] = r.group
				if r.Kind == "fill_seat" {
					if r.Target == nil {
						lazy++
					}
					if masked == "" && len(r.Allowed) > 0 {
						masked = r.ref
					}
				}
				live[r.ref] = &r
			}
			require.Len(t, seen, len(expected))
			require.Len(t, groups, 96)
			if purpose == "desk" {
				require.NotEmpty(t, masked)
				row := live[masked]
				live["pending"] = &deskRow{source: "operations", deskAction: deskAction{covers: row.legacy, command: row.Allowed[0]}}
				deskMaskOperations(live)
				require.NotContains(t, live, masked)
				require.Len(t, live, len(expected))
			}
			require.Equal(t, 195, lazy, "defer seat maps until rendering")
		})
	}
}

func TestNextDeskFreezeAllocationBudget(t *testing.T) {
	c := deskProjectionCommand()
	rows, err := deskMaterialize(c, "work", "desk", deskProjectionActions(c, 200))
	require.NoError(t, err)
	p := deskPage{AsOf: c.now}
	allocations := testing.AllocsPerRun(10, func() {
		byRef := make(deskRows, len(rows))
		for i := range rows {
			byRef[rows[i].ref] = &rows[i]
		}
		p.freeze(byRef)
	})
	require.Len(t, p.Members, 200)
	t.Logf("allocations %.0f", allocations)
	require.Less(t, allocations, float64(len(rows)/4))
}
