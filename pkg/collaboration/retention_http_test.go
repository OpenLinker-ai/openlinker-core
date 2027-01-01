package collaboration

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func retentionLoseOwner(t *testing.T, f *workFixture, age int) time.Time {
	t.Helper()
	ctx := t.Context()
	_, err := f.p.Exec(ctx, "UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", f.users["a"])
	require.NoError(t, err)
	var when time.Time
	err = f.p.QueryRow(ctx, `UPDATE work_invalidations SET effective_at=clock_timestamp()-$2::int*interval '24 hours' WHERE user_id=$1 AND epoch=1 RETURNING effective_at`, f.users["a"], age).Scan(&when)
	require.NoError(t, err)
	return when
}

func TestWorkFrozenDraftCleanupBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name   string
		lost   int
		today  int
		closed int
		reason string
	}{
		{"before-body", 29, 29, 59, ""},
		{"clear-before-cancel", 29, 30, 59, ""},
		{"frozen-late", 29, 58, 59, ""},
		{"frozen-cancel", 29, 59, 59, "owner_lost"},
		{"expiry-same", 30, 30, 30, "abandoned"},
		{"expiry-first", 31, 32, 30, "abandoned"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := fixtureWork(t)
			ctx := t.Context()
			item := str(f.act("a", "item.create", "/items", M{}, "", M{"create_id": nil, "draft": workTestDraft()}, 201), "item_id")
			lost := retentionLoseOwner(t, f, tc.today-tc.lost)
			start := lost.Add(-time.Duration(tc.lost) * day)
			body := start.Add(30 * day)
			closeAt := start.Add(time.Duration(tc.closed) * day)
			_, err := f.p.Exec(ctx, "UPDATE work_items SET created_at=$2,updated_at=$2,draft_until=$3 WHERE id=$1", item, start, body)
			require.NoError(t, err)
			var revision int
			for n := range 2 {
				h := NewHandler(f.p, f.cfg, nil)
				require.NoError(t, h.Tick(ctx))
				var current int
				var state, why string
				var preserved, expired bool
				var frozen, closed *time.Time
				var b, horizon time.Time
				var events, charges, operations int
				err = f.p.QueryRow(ctx, `SELECT state,closure,revision,frozen_at,closed_at,body_until,hold_until,brief IS NOT NULL,cleared_at IS NOT NULL,
(SELECT count(*) FROM work_events WHERE item_id=$1),
(SELECT count(*) FROM work_usage WHERE item_id=$1),
(SELECT count(*) FROM work_operations WHERE item_id=$1)
FROM work_items WHERE id=$1`, item).Scan(&state, &why, &current, &frozen, &closed, &b, &horizon, &preserved, &expired, &events, &charges, &operations)
				require.NoError(t, err)
				if n == 0 {
					revision = current
				}
				require.Equal(t, revision, current)
				require.Equal(t, tc.reason, why)
				require.True(t, b.Equal(body))
				require.True(t, horizon.Equal(closeAt.Add(365*day)))
				require.Equal(t, tc.today < 30, preserved)
				require.Equal(t, tc.today >= 30, expired)
				if expired {
					require.Zero(t, events)
					require.Zero(t, charges)
					require.Zero(t, operations)
				}
				if tc.lost < 30 {
					require.NotNil(t, frozen)
					require.True(t, frozen.Equal(lost))
				} else {
					require.Nil(t, frozen)
				}
				if tc.reason == "" {
					require.Equal(t, "draft", state)
					require.Nil(t, closed)
				} else {
					require.Equal(t, "canceled", state)
					require.NotNil(t, closed)
					require.True(t, closed.Equal(closeAt))
				}
			}
		})
	}
}

func TestWorkLateOwnerLossPreservesLogicalTimeline(t *testing.T) {
	for _, age := range []int{50, 119, 120, 394, 395} {
		t.Run(fmt.Sprint(age), func(t *testing.T) {
			f := inboxHTTPFixture(t)
			ctx := t.Context()
			item, owner := inboxHTTPPublish(f, M{})
			lead := inboxHTTPAppoint(f, item, owner, "L", "b")
			inboxHTTPAppoint(f, item, owner, "R1", "c")
			sent, _ := inboxHTTPDeliver(f, item, lead)
			detail := "/items/" + item + "/deliveries/" + str(sent, "delivery_id")
			lost := retentionLoseOwner(t, f, age)
			_, err := f.p.Exec(ctx, "UPDATE work_items SET created_at=$2,published_at=$2 WHERE id=$1", item, lost.Add(-day))
			require.NoError(t, err)
			for n := range 2 {
				cfg := *f.cfg
				cfg.WorkNoticesEnabled = n == 0
				require.NoError(t, NewHandler(f.p, &cfg, nil).Tick(ctx))
				f.send("d", "GET", detail+"/body", nil, "", "", 404)
				if age >= 395 {
					f.send("b", "GET", detail, nil, "", "", 404)
					f.send("c", "GET", detail+"/body", nil, "", "", 404)
					var remaining int
					require.NoError(t, f.p.QueryRow(ctx, "SELECT count(*) FROM work_items WHERE id=$1", item).Scan(&remaining))
					require.Zero(t, remaining)
					continue
				}
				var closeAt, body, hold time.Time
				var removed bool
				err = f.p.QueryRow(ctx, `SELECT closed_at,body_until,hold_until,cleared_at IS NOT NULL FROM work_items
WHERE id=$1 AND state='canceled' AND closure='owner_lost'`, item).Scan(&closeAt, &body, &hold, &removed)
				require.NoError(t, err)
				require.True(t, closeAt.Equal(lost.Add(30*day)))
				require.True(t, body.Equal(lost.Add(120*day)))
				require.True(t, hold.Equal(lost.Add(395*day)))
				require.Equal(t, age >= 120, removed)
				for _, actor := range []string{"b", "c"} {
					if removed {
						f.send(actor, "GET", detail+"/body", nil, "", "", 410)
					} else {
						require.Contains(t, string(canonical(f.get(actor, detail+"/body"))), "核对通过")
					}
				}
			}
		})
	}
}
