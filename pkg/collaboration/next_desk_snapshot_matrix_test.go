package collaboration

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
)

func TestNextDeskFrozenNestedGroupsHTTP(t *testing.T) {
	d := newDeskLoadProbe(t, nil)
	users := d.seedLoad(2)
	actor, foreign := users[0], users[1]
	owner := d.users[actor]
	d.exec("DELETE FROM work_items WHERE id IN (SELECT id FROM work_items WHERE owner_id=$1 AND state='open' ORDER BY id OFFSET 18)", owner)
	var early, working string
	require.NoError(t, d.p.QueryRow(t.Context(), "SELECT id::text FROM work_items WHERE owner_id=$1 AND state='open' ORDER BY id LIMIT 1", owner).Scan(&early))
	require.NoError(t, d.p.QueryRow(t.Context(), "SELECT id::text FROM work_items WHERE owner_id=$1 AND state='working'", owner).Scan(&working))
	d.exec("UPDATE work_items SET frozen_at=clock_timestamp() WHERE id=$1", early)
	d.exec("UPDATE work_inbox_entries SET due_at=clock_timestamp()-interval '1 day' WHERE item_id=$1", early)
	d.exec("UPDATE work_inbox_entries SET due_at=clock_timestamp()+interval '44 hours' WHERE item_id=$1 AND kind='prepare'", working)
	expected := map[string]bool{}
	rows, err := d.p.Query(t.Context(), `SELECT o.action_ref::text FROM work_desk_occurrences o JOIN work_items i ON i.id=o.item_id
       WHERE o.user_id=$1 AND o.ended_at IS NULL AND i.frozen_at IS NULL`, owner)
	require.NoError(t, err)
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	require.Len(t, ids, 40)
	for _, id := range ids {
		expected[id] = true
	}
	require.Equal(t, 1, d.count("SELECT count(*) FROM work_flows WHERE item_id=$1 AND status='needs_replan'", working))
	page := d.read(actor, "/desk")
	counts := obj(page, "counts")
	require.Equal(t, true, page["complete"])
	require.EqualValues(t, 21, counts["groups"])
	require.EqualValues(t, 44, counts["actions"])
	require.Len(t, list(page, "groups"), 20)
	first := list(page, "groups")[0].(M)
	require.Len(t, list(first, "actions"), 5)
	for _, v := range list(first, "actions") {
		a := v.(M)
		require.Equal(t, "fill_seat", a["kind"])
		require.Equal(t, working, obj(a, "target")["item_id"])
	}
	more := "/desk/groups/" + str(first, "group_ref") + "?cursor=" + str(first, "more")
	end := "/desk?cursor=" + str(page, "next")
	rest := d.read(actor, more)
	require.Len(t, list(rest, "actions"), 2)
	require.Nil(t, rest["more"])
	tail := d.read(actor, end)
	require.Len(t, list(tail, "groups"), 1)
	require.Nil(t, tail["next"])
	require.Equal(t, counts, tail["counts"])
	got := map[string]bool{}
	sources := map[string]int{}
	var prepare M
	appendAction := func(a M) {
		t.Helper()
		id := str(a, "action_ref")
		require.NotEmpty(t, id)
		require.False(t, got[id])
		got[id] = true
		source := str(a, "source")
		sources[source]++
		if source == "work" {
			require.True(t, expected[id])
			delete(expected, id)
		}
		if a["kind"] == "prepare" {
			prepare = a
		}
		if source == "flows" {
			require.Equal(t, "replan", a["kind"])
			detail := d.read(actor, "/desk/actions/"+id)
			require.Contains(t, detail["allowed_actions"], "flow.retry")
			require.NotContains(t, detail["allowed_actions"], "gate.confirm")
		}
	}
	for _, a := range deskTestRows(page) {
		appendAction(a)
	}
	for _, a := range deskTestRows(tail) {
		appendAction(a)
	}
	for _, v := range list(rest, "actions") {
		appendAction(v.(M))
	}
	require.Empty(t, expected)
	require.Len(t, got, 44)
	require.Equal(t, map[string]int{"work": 40, "sessions": 1, "access": 1, "rosters": 1, "flows": 1}, sources)
	require.NotEmpty(t, prepare)
	d.read(foreign, end, 409)
	d.read(foreign, more, 409)
	d.read(actor, end+"&role=O", 409)
	d.read(actor, end+"&lane=waiting", 409)
	d.read(actor, "/desk?cursor="+str(first, "more"), 409)
	token := d.tokens[actor]
	d.tokens[actor], err = auth.GenerateTokenWithVersion(owner, d.cfg.JWTSecret, 2*time.Hour, 0)
	require.NoError(t, err)
	d.read(actor, more, 409)
	d.read(actor, end, 409)
	d.tokens[actor] = token

	narrow := d.read(actor, "/desk?limit=19")
	continuation := "/desk?limit=19&cursor=" + str(narrow, "next")
	lastTwo := d.read(actor, continuation)
	require.Len(t, list(lastTwo, "groups"), 2)
	before := list(lastTwo, "groups")[0].(M)
	after := list(lastTwo, "groups")[1].(M)
	revoked := obj(list(before, "actions")[0].(M), "target")["item_id"]
	require.NotEmpty(t, revoked)
	require.Equal(t, after, list(tail, "groups")[0])
	d.write(actor, "desk.snooze", prepare, M{"until": time.Now().UTC().Add(time.Hour).Format(time.RFC3339)})
	original := d.read(actor, more)
	require.Len(t, list(original, "actions"), 1)
	require.Equal(t, "flows", list(original, "actions")[0].(M)["source"])
	require.Equal(t, true, original["updates"])
	require.Equal(t, false, original["complete"])
	require.Equal(t, page["as_of"], original["as_of"])
	require.Equal(t, prepare["action_ref"], d.action(actor, "later", "prepare")["action_ref"])
	changed := d.read(actor, end)
	require.Nil(t, changed["counts"])
	require.Nil(t, changed["lane_counts"])
	require.Equal(t, false, changed["updates"])
	require.Equal(t, list(tail, "groups"), list(changed, "groups"))
	lock, err := d.p.Begin(t.Context())
	require.NoError(t, err)
	defer lock.Rollback(context.Background())
	_, err = lock.Exec(t.Context(), "LOCK TABLE work_stages IN ACCESS EXCLUSIVE MODE")
	require.NoError(t, err)
	slow := d.read(actor, "/desk")
	require.False(t, slow["complete"].(bool))
	require.Nil(t, slow["counts"])
	require.Len(t, list(slow, "groups"), 20)
	slowFirst := list(slow, "groups")[0].(M)
	require.Len(t, list(slowFirst, "actions"), 5)
	require.Nil(t, slowFirst["more"])
	require.Equal(t, first["group_ref"], slowFirst["group_ref"])
	require.NoError(t, lock.Rollback(t.Context()))
	d.exec("UPDATE work_items SET frozen_at=NULL WHERE id=$1", early)
	slowEnd := "/desk?cursor=" + str(slow, "next")
	notices := 0
	for step := range 4 {
		d.exec("UPDATE work_inbox_entries SET due_at=due_at-interval '1 second' WHERE item_id=$1 AND kind='fill_seat'", working)
		old := d.read(actor, slowEnd)
		require.Equal(t, slow["as_of"], old["as_of"])
		require.Nil(t, old["counts"])
		require.Nil(t, old["lane_counts"])
		require.Equal(t, list(tail, "groups"), list(old, "groups"))
		require.Nil(t, old["next"])
		if old["updates"] == true {
			notices++
		}
		require.Equal(t, 1, notices, fmt.Sprint(step))
	}
	refreshed := d.read(actor, "/desk")
	require.True(t, refreshed["complete"].(bool))
	require.EqualValues(t, 22, obj(refreshed, "counts")["groups"])
	require.EqualValues(t, 46, obj(refreshed, "counts")["actions"])
	front := list(refreshed, "groups")
	require.Equal(t, early, obj(list(front[0].(M), "actions")[0].(M), "target")["item_id"])
	second := front[1].(M)
	require.Equal(t, first["group_ref"], second["group_ref"])
	newTail := d.read(actor, "/desk/groups/"+str(second, "group_ref")+"?cursor="+str(second, "more"))
	require.Len(t, list(newTail, "actions"), 1)
	require.Equal(t, "flows", list(newTail, "actions")[0].(M)["source"])
	d.exec("UPDATE work_terms SET ended_at=clock_timestamp(),version=2,to_seq=from_seq WHERE item_id=$1 AND user_id=$2 AND ended_at IS NULL", revoked, owner)
	next := d.read(actor, continuation)
	require.Nil(t, next["counts"])
	require.Nil(t, next["lane_counts"])
	require.Equal(t, []any{after}, next["groups"])
	require.Nil(t, next["next"])
	for _, a := range list(before, "actions") {
		d.read(actor, "/desk/actions/"+str(a.(M), "action_ref"), 404)
	}
	t.Logf("groups=21 head=20 tail=1 first=5+2 refs=%d moved=1 stale_group_size=5 recovered_group_size=6 earlier=1 updates=%d revoked=1 successor=1", len(got), notices)
}
