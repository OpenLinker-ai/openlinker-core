package collaboration

import (
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func deskRetentionResidue(t *testing.T, d *deskProbe, ids []string) map[string]int {
	t.Helper()
	rows, err := d.p.Query(t.Context(), `SELECT c.table_name,c.column_name FROM information_schema.columns c
 JOIN information_schema.tables b USING(table_schema,table_name)
 WHERE c.table_schema='public' AND b.table_type='BASE TABLE' AND c.udt_name IN ('uuid','text','varchar','jsonb') ORDER BY 1,2`)
	require.NoError(t, err)
	type column struct{ Table, Column string }
	columns, err := pgx.CollectRows(rows, pgx.RowToStructByPos[column])
	require.NoError(t, err)
	found := map[string]int{}
	for _, c := range columns {
		n := d.count(fmt.Sprintf(`SELECT count(*) FROM public.%s WHERE %s::text LIKE ANY(SELECT '%%'||x||'%%' FROM unnest($1::text[]) x)`,
			pgx.Identifier{c.Table}.Sanitize(), pgx.Identifier{c.Column}.Sanitize()), ids)
		if n > 0 {
			found[c.Table+"."+c.Column] = n
		}
	}
	return found
}

func TestNextDeskHistoryOutlivesItemHTTP(t *testing.T) {
	d := newDeskProbe(t)
	item, owner := inboxHTTPPublish(d.workFixture, M{})
	lead := inboxHTTPAppoint(d.workFixture, item, owner, "L", "b")
	reviewer := inboxHTTPAppoint(d.workFixture, item, owner, "R1", "c")
	inboxHTTPDeliver(d.workFixture, item, lead)
	d.read("c", "/desk?lane=mine")
	d.read("b", "/handover")
	var refs []string
	require.NoError(t, d.p.QueryRow(t.Context(), "SELECT array_agg(action_ref::text) FROM work_desk_occurrences WHERE item_id=$1", item).Scan(&refs))
	require.NotEmpty(t, refs)
	revision := str(d.get("a", "/items/"+item), "revision")
	d.act("a", "item.cancel", "/items/"+item+"/cancel", M{"item_id": item}, revision, M{"owner_term": owner, "reason_code": "changed_scope"}, 200)
	d.exec("UPDATE work_items SET body_until=clock_timestamp()-interval '2 seconds',hold_until=clock_timestamp()-interval '1 second' WHERE id=$1", item)
	for range 4 {
		require.NoError(t, d.h.Tick(t.Context()))
	}
	require.Zero(t, d.count("SELECT count(*) FROM work_items WHERE id=$1", item))
	require.Zero(t, d.count("SELECT count(*) FROM work_terms WHERE id=ANY($1::uuid[])", []string{owner, lead, reviewer}))
	d.exec("UPDATE work_desk_occurrences SET first_seen_at=first_seen_at-interval '800 days',ended_at=ended_at-interval '800 days' WHERE item_id=$1 AND ended_at IS NOT NULL", item)
	d.exec("UPDATE work_desk_changes SET recorded_at=recorded_at-interval '800 days' WHERE action_ref IN (SELECT action_ref FROM work_desk_occurrences WHERE item_id=$1)", item)
	for range 4 {
		require.NoError(t, d.h.Tick(t.Context()))
	}
	residue := deskRetentionResidue(t, d, []string{item, owner, lead, reviewer})
	for name, n := range residue {
		t.Logf("still holds the purged item or its terms: %s rows=%d", name, n)
	}
	linked := d.count("SELECT count(*) FROM work_desk_occurrences WHERE item_id=$1 AND user_id=ANY($2::uuid[])", item, []string{d.users["a"], d.users["b"], d.users["c"]})
	changes := d.count("SELECT count(*) FROM work_desk_changes WHERE action_ref IN (SELECT action_ref FROM work_desk_occurrences WHERE item_id=$1)", item)
	t.Logf("person to purged item rows=%d change rows=%d", linked, changes)
	require.Zero(t, linked, "the purged item is still linked to named users")
	require.Zero(t, d.count("SELECT count(*) FROM work_desk_changes WHERE action_ref=ANY($1::uuid[])", refs))
	require.Zero(t, d.count("SELECT count(*) FROM work_handover_fences WHERE user_id=ANY($1::uuid[])", []string{d.users["a"], d.users["b"], d.users["c"]}))
	require.Empty(t, residue)
}

func TestNextDeskRetentionSharedUserHTTP(t *testing.T) {
	d := newDeskProbe(t)
	item, owner := inboxHTTPPublish(d.workFixture, M{})
	lead := inboxHTTPAppoint(d.workFixture, item, owner, "L", "b")
	other, current := inboxHTTPPublish(d.workFixture, M{})
	kept := inboxHTTPAppoint(d.workFixture, other, current, "L", "c")
	first := d.read("a", "/handover?limit=1")
	cursor := str(first, "next")
	require.NotEmpty(t, cursor)
	d.read("a", "/handover")
	d.read("b", "/handover")
	d.read("c", "/handover")
	for _, user := range []string{"a", "c"} {
		require.Greater(t, d.count("SELECT count(*) FROM work_desk_refs WHERE user_id=$1 AND source_key=$2", d.users[user], other), 0)
	}
	revision := str(d.get("a", "/items/"+item), "revision")
	d.act("a", "item.cancel", "/items/"+item+"/cancel", M{"item_id": item}, revision, M{"owner_term": owner, "reason_code": "changed_scope"}, 200)
	d.exec("UPDATE work_items SET body_until=clock_timestamp()-interval '1 second' WHERE id=$1", item)
	require.NoError(t, d.h.Tick(t.Context()))
	require.Equal(t, 1, d.count("SELECT count(*) FROM work_items WHERE id=$1 AND cleared_at IS NOT NULL", item))
	require.Zero(t, d.count("SELECT count(*) FROM work_desk_refs WHERE source='work' AND source_key=$1", item))
	require.Zero(t, d.count("SELECT count(*) FROM work_desk_page_sessions WHERE members::text LIKE '%'||$1::text||'%'", item))
	d.exec("UPDATE work_items SET hold_until=clock_timestamp()-interval '1 millisecond' WHERE id=$1", item)
	require.NoError(t, d.h.Tick(t.Context()))
	require.Zero(t, d.count("SELECT count(*) FROM work_terms WHERE id=$1", lead))
	require.Zero(t, d.count("SELECT count(*) FROM work_handover_fences WHERE user_id=$1", d.users["b"]))
	for _, user := range []string{"a", "c"} {
		require.Equal(t, 1, d.count("SELECT count(*) FROM work_handover_fences WHERE user_id=$1", d.users[user]))
		require.Greater(t, d.count("SELECT count(*) FROM work_desk_refs WHERE user_id=$1 AND source_key=$2", d.users[user], other), 0)
		require.Greater(t, d.count("SELECT count(*) FROM work_limits WHERE subject=$1", d.users[user]), 0)
	}
	require.Equal(t, 1, d.count("SELECT count(*) FROM work_terms WHERE id=$1 AND ended_at IS NULL", kept))
	require.Greater(t, d.count("SELECT count(*) FROM work_desk_occurrences WHERE item_id=$1 AND ended_at IS NULL", other), 0)
	require.Greater(t, d.count("SELECT count(*) FROM work_limits WHERE subject=$1", other), 0)
	continued := d.read("a", "/handover?cursor="+cursor)
	require.NotEmpty(t, list(continued, "items"))
	require.NotContains(t, fmt.Sprint(continued), item)
}

func TestNextDeskRetentionTicketsHTTP(t *testing.T) {
	d := newDeskProbe(t)
	item, owner := inboxHTTPPublish(d.workFixture, M{})
	inboxHTTPAppoint(d.workFixture, item, owner, "L", "b")
	row := d.action("b", "mine", "prepare")
	input := M{"until": time.Now().UTC().Add(2 * time.Hour).Format(time.RFC3339)}
	open := d.issue("b", "desk.snooze", row, input)
	applied := d.issue("b", "desk.snooze", row, input)
	d.check("applied", d.post(1, "b", "desk.snooze", row, input, applied), 200)
	refs := []string{str(open, "op_ref"), str(applied, "op_ref")}
	require.Equal(t, 2, d.count("SELECT count(*) FROM work_next_operations WHERE op_ref=ANY($1::uuid[]) AND target->>'action_ref'=$2", refs, row["action_ref"]))
	revision := str(d.get("a", "/items/"+item), "revision")
	d.act("a", "item.cancel", "/items/"+item+"/cancel", M{"item_id": item}, revision, M{"owner_term": owner, "reason_code": "changed_scope"}, 200)
	d.exec("UPDATE work_items SET body_until=clock_timestamp()-interval '1 second' WHERE id=$1", item)
	require.NoError(t, d.h.Tick(t.Context()))
	for _, ref := range refs {
		t.Logf("B links for ticket %d, pending %d", d.count("SELECT count(*) FROM work_next_operations WHERE op_ref=$1 AND item_id=$2", ref, item), d.count("SELECT count(*) FROM work_next_operations WHERE op_ref=$1 AND state='open'", ref))
	}
	atB := d.count("SELECT count(*) FROM work_next_operations WHERE op_ref=ANY($1::uuid[]) AND (state='open' OR target->>'action_ref'=$2 OR condition IS NOT NULL)", refs, row["action_ref"])
	d.exec("UPDATE work_items SET hold_until=clock_timestamp()-interval '1 millisecond' WHERE id=$1", item)
	require.NoError(t, d.h.Tick(t.Context()))
	atH := d.count("SELECT count(*) FROM work_next_operations WHERE op_ref=ANY($1::uuid[]) AND (item_id=$2 OR term_id IS NOT NULL OR target->>'action_ref'=$3)", refs, item, row["action_ref"])
	require.Equal(t, []int{0, 0}, []int{atB, atH}, "tickets expose a stale B location or H association")
}

func TestNextDeskOrphanRetentionHTTP(t *testing.T) {
	d := newDeskProbe(t)
	item, owner := inboxHTTPPublish(d.workFixture, M{})
	inboxHTTPAppoint(d.workFixture, item, owner, "L", "b")
	d.read("b", "/handover")
	d.exec("DELETE FROM work_items WHERE id=$1", item)
	d.exec("UPDATE work_desk_occurrences SET first_seen_at=first_seen_at-interval '800 days',ended_at=ended_at-interval '800 days' WHERE item_id=$1", item)
	for range 4 {
		require.NoError(t, d.h.Tick(t.Context()))
	}
	require.Zero(t, d.count("SELECT count(*) FROM work_desk_occurrences WHERE item_id=$1", item))
	require.Zero(t, d.count("SELECT count(*) FROM work_handover_fences WHERE user_id=$1", d.users["b"]))
	require.Zero(t, d.count("SELECT count(*) FROM work_desk_refs WHERE source='work' AND source_key=$1", item))
}

func TestNextDeskTicketCutoffBeforeCleanupHTTP(t *testing.T) {
	d := newDeskProbe(t)
	item, owner := inboxHTTPPublish(d.workFixture, M{})
	lead := inboxHTTPAppoint(d.workFixture, item, owner, "L", "b")
	row := d.action("b", "mine", "prepare")
	next := d.issue("b", "desk.snooze", row, M{"until": time.Now().UTC().Add(time.Hour).Format(time.RFC3339)})
	legacy, _ := d.ticket("b", "term.end", M{"item_id": item, "term_id": lead}, "T1", M{"actor_term": lead, "reason_code": "leave"})
	other, _ := d.ticket("b", "item.create", M{}, "", M{"create_id": nil, "draft": workTestDraft()})
	listed := func(user string) map[string]string {
		t.Helper()
		rows := deskTestRows(d.read(user, "/desk?source=operations&lane=verify"))
		out := map[string]string{}
		for _, r := range rows {
			out[str(obj(r, "target"), "op_ref")] = str(r, "action_ref")
		}
		return out
	}
	second := listed("b")
	oldRef, newRef := second[str(legacy, "op_ref")], second[str(next, "op_ref")]
	require.NotEmpty(t, oldRef)
	require.NotEmpty(t, newRef)
	require.NotEmpty(t, second[str(other, "op_ref")])
	revision := str(d.get("a", "/items/"+item), "revision")
	d.act("a", "item.cancel", "/items/"+item+"/cancel", M{"item_id": item}, revision, M{"owner_term": owner, "reason_code": "changed_scope"}, 200)
	d.exec("UPDATE work_items SET body_until=clock_timestamp()-interval '1 second' WHERE id=$1", item)
	require.Equal(t, 1, d.count("SELECT count(*) FROM work_items WHERE id=$1 AND cleared_at IS NULL", item))
	expiredNew := listed("b")
	require.Equal(t, []string{"", ""}, []string{expiredNew[str(legacy, "op_ref")], expiredNew[str(next, "op_ref")]})
	require.Equal(t, second[str(other, "op_ref")], expiredNew[str(other, "op_ref")])
	d.read("b", "/desk/actions/"+oldRef, 404)
	d.read("b", "/desk/actions/"+newRef, 404)
}
