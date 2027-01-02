package collaboration

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWorkReplicaCannotScheduleWhileDisabled(t *testing.T) {
	f := plansSetup(t)
	pid := f.create(f.draft("isolated"))
	cfg := *f.cfg
	for _, mode := range []string{"off", "blocked", "drain"} {
		cfg.WorkItemsMode = mode
		require.NoError(t, NewHandler(f.db, &cfg, f.runtime).Tick(f.ctx))
		require.Equal(t, "0", f.value("SELECT count(*)::text FROM work_plan_jobs WHERE plan_id=$1", pid), mode)
		require.Equal(t, "0", f.value("SELECT count(*)::text FROM work_plan_occurrences WHERE plan_id=$1", pid), mode)
	}
	require.NoError(t, NewHandler(f.db, f.cfg, f.runtime).Tick(f.ctx))
	require.Equal(t, "1", f.value("SELECT count(*)::text FROM work_plan_occurrences WHERE plan_id=$1 AND item_id IS NOT NULL", pid))
}

func TestWorkReplicaSweepNeverRecreatesClearedHistory(t *testing.T) {
	f := fixtureWork(t)
	key := str(f.act("a", "item.create", "/items", M{}, "", M{"create_id": nil, "draft": workTestDraft()}, 201), "item_id")
	_, err := f.p.Exec(t.Context(), "UPDATE work_items SET draft_until=clock_timestamp()-interval '5 seconds' WHERE id=$1", key)
	require.NoError(t, err)
	handler := NewHandler(f.p, f.cfg, nil)
	for range 2 {
		require.NoError(t, handler.Tick(t.Context()))
		var state string
		var events, usage int
		err = f.p.QueryRow(t.Context(), `SELECT state,(SELECT count(*) FROM work_events WHERE item_id=$1),
(SELECT count(*) FROM work_usage WHERE item_id=$1) FROM work_items WHERE id=$1 AND brief IS NULL AND cleared_at IS NOT NULL AND hold_until>clock_timestamp()`, key).Scan(&state, &events, &usage)
		require.NoError(t, err)
		require.Equal(t, "canceled", state)
		require.Zero(t, events)
		require.Zero(t, usage)
	}
}

func TestWorkReplicaRestrictedInboxLeavesPendingJobs(t *testing.T) {
	for _, mode := range []string{"off", "blocked", "drain"} {
		t.Run(mode, func(t *testing.T) {
			f := inboxHTTPFixture(t)
			f.act("a", "preference.set", "/preferences/subscribe", M{"subject": "subscribe"}, "P0", M{"type": "subscribe", "value": true}, 200)
			inboxHTTPPublish(f, M{})
			local := *f.cfg
			local.WorkItemsMode = mode
			require.NoError(t, NewHandler(f.p, &local, nil).Tick(t.Context()))
			var pending int
			require.NoError(t, f.p.QueryRow(t.Context(), `SELECT count(*) FROM work_outbox WHERE user_id=$1
				AND completed_at IS NULL AND claim_ref IS NULL AND run_at<=clock_timestamp()`, f.users["a"]).Scan(&pending))
			require.Equal(t, 2, pending)
			require.EqualValues(t, 0, f.get("a", "/notices")["notice_unread"])
			h := NewHandler(f.p, f.cfg, nil)
			require.NoError(t, h.Tick(t.Context()))
			require.NoError(t, h.Tick(t.Context()))
			require.EqualValues(t, 2, f.get("a", "/notices")["notice_unread"])
		})
	}
}
