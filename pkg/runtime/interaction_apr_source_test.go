package runtime_test

import (
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/interaction"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func TestInteractionAPRSourceAuthority(t *testing.T) {
	f, h, token := aprNew(t)
	ctx := t.Context()
	_, _, a := aprSubmit(t, f, h)
	msg, reply, b := aprSubmit(t, f, h)
	_, _, c := aprSubmit(t, f, h)
	ids := []uuid.UUID{uuid.MustParse(a["id"].(string)), uuid.MustParse(b["id"].(string)), uuid.MustParse(c["id"].(string))}
	aprSQL(t, f, `UPDATE interaction_requests SET deadline=(SELECT LEAST(min(deadline),clock_timestamp()+interval '5 seconds') FROM interaction_requests)`)
	read := func() pgx.Tx {
		tx, err := f.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly, IsoLevel: pgx.RepeatableRead})
		require.NoError(t, err)
		return tx
	}
	tx := read()
	defer tx.Rollback(ctx)
	var now time.Time
	require.NoError(t, tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now))
	var after *interaction.PendingKey
	var all []interaction.PendingRef
	for range 3 {
		page, next, err := f.svc.PendingInteractions(ctx, tx, f.owner, after, 1, now)
		require.NoError(t, err)
		require.Len(t, page, 1)
		require.Equal(t, "approval", page[0].Kind)
		require.Equal(t, "pending", page[0].Status)
		require.EqualValues(t, 1, page[0].ActorGeneration)
		require.EqualValues(t, 1, page[0].PolicyVersion)
		require.False(t, page[0].CreatedAt.IsZero())
		require.True(t, page[0].Deadline.After(now))
		all = append(all, page...)
		after = next
	}
	require.Nil(t, after)
	require.ElementsMatch(t, ids, []uuid.UUID{all[0].ID, all[1].ID, all[2].ID})
	require.Less(t, all[0].ID.String(), all[1].ID.String())
	require.Less(t, all[1].ID.String(), all[2].ID.String())
	one, err := f.svc.PendingInteraction(ctx, tx, f.owner, ids[2], now)
	require.NoError(t, err)
	require.Equal(t, ids[2], one.ID)
	_, err = f.svc.PendingInteraction(ctx, tx, f.owner, ids[2], one.CreatedAt.Add(-time.Microsecond))
	require.ErrorIs(t, err, pgx.ErrNoRows)
	_, err = f.svc.PendingInteraction(ctx, tx, f.owner, ids[2], one.CreatedAt)
	require.NoError(t, err)
	_, err = f.svc.PendingInteraction(ctx, tx, f.caller, ids[2], now)
	require.ErrorIs(t, err, pgx.ErrNoRows)
	for _, actor := range []uuid.UUID{f.caller, f.other} {
		rows, err := f.svc.PendingInteractionsByID(ctx, tx, actor, ids, now)
		require.NoError(t, err)
		require.Empty(t, rows)
	}
	for _, limit := range []int{0, -1, 101} {
		_, _, err := f.svc.PendingInteractions(ctx, tx, f.owner, nil, limit, now)
		require.ErrorIs(t, err, interaction.ErrInvalid)
	}
	for _, delta := range []time.Duration{-time.Microsecond, 0, time.Microsecond} {
		rows, err := f.svc.PendingInteractionsByID(ctx, tx, f.owner, ids, one.Deadline.Add(delta))
		require.NoError(t, err)
		if delta < 0 {
			require.Len(t, rows, 3)
		} else {
			require.Empty(t, rows)
		}
	}
	require.NoError(t, tx.Commit(ctx))
	h.web(token, "POST", "/"+a["id"].(string)+"/answer", aprAnswer(a, "deny"), 200)
	h.web(token, "POST", "/"+b["id"].(string)+"/answer", aprAnswer(b, "approve"), 200)
	h.worker(f, interactionPoll(msg, reply, "ack"), 200)
	tx = read()
	defer tx.Rollback(ctx)
	require.NoError(t, tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now))
	left, err := f.svc.PendingInteractionsByID(ctx, tx, f.owner, ids, now)
	require.NoError(t, err)
	require.Len(t, left, 1)
	require.Equal(t, ids[2], left[0].ID)
	waiting, next, err := f.svc.UnsettledInteractions(ctx, tx, f.owner, nil, 20, nil, now)
	require.NoError(t, err)
	require.Len(t, waiting, 2)
	require.Nil(t, next)
	noFilter, _, err := f.svc.UnsettledInteractions(ctx, tx, f.owner, nil, 20, []uuid.UUID{}, now)
	require.NoError(t, err)
	require.Equal(t, waiting, noFilter)
	valid := map[uuid.UUID]string{ids[0]: "answered", ids[1]: "execution_unknown"}
	for _, item := range waiting {
		require.Equal(t, valid[item.ID], item.Status)
	}
	specific, _, err := f.svc.UnsettledInteractions(ctx, tx, f.owner, nil, 0, ids[1:2], now)
	require.NoError(t, err)
	require.Len(t, specific, 1)
	require.Equal(t, ids[1], specific[0].ID)
	none, _, err := f.svc.UnsettledInteractions(ctx, tx, f.caller, nil, 20, nil, now)
	require.NoError(t, err)
	require.Empty(t, none)
	require.NoError(t, tx.Commit(ctx))
	require.Equal(t, 1, aprCount(t, f, `SELECT count(*) FROM interaction_requests WHERE status='pending'`))
	t.Log("X46 W04 repeatable-read source scan, precise keys, -1us/boundary/+1us, waiting and unknown separated")
}
