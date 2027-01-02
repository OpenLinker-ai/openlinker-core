package collaboration

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func (d *deskProbe) responsibility(who, kind string) M {
	d.t.Helper()
	page := d.read(who, "/handover")
	require.False(d.t, page["cleared"].(bool))
	for _, item := range list(page, "items") {
		row := item.(M)
		if row["kind"] == kind {
			require.NotEmpty(d.t, row["responsibility_ref"])
			require.NotEmpty(d.t, row["route_kind"])
			require.NotEmpty(d.t, row["domain"])
			require.NotEmpty(d.t, row["checked_at"])
			return row
		}
	}
	d.t.Fatalf("missing handover category %s", kind)
	return nil
}

func TestNextHandoverAuthorityNoSilentTransferHTTP(t *testing.T) {
	d := newDeskProbe(t)
	clear := d.read("d", "/handover")
	require.Equal(t, true, clear["complete"])
	require.Equal(t, true, clear["cleared"])
	require.NotEmpty(t, list(clear, "coverage"))
	d.read("b", "/handover?actor="+d.users["a"], 400, 422)
	item, owner := inboxHTTPPublish(d.workFixture, M{})
	d.responsibility("a", "owner")
	require.Equal(t, "vacant", d.responsibility("a", "fill_seat")["disposition"])
	candidate := inboxHTTPVerify(d.workFixture, item, owner, "L", "d")
	offer := str(candidate, "offer_id")
	pending := d.responsibility("d", "accept_offer")
	require.NotContains(t, string(canonical(pending)), item)
	d.act("d", "offer.decline", "/offers/"+offer+"/decline", M{"offer_id": offer}, "F3", M{}, 200)
	require.Equal(t, true, d.read("d", "/handover")["cleared"])
	lead := inboxHTTPAppoint(d.workFixture, item, owner, "L", "b")
	reviewer := inboxHTTPAppoint(d.workFixture, item, owner, "R1", "c")
	leadRow := d.responsibility("b", "lead")
	require.Equal(t, item, obj(leadRow, "target")["item_id"])
	d.responsibility("c", "reviewer")
	result, _ := inboxHTTPDeliver(d.workFixture, item, lead)
	old := d.action("c", "mine", "review")
	d.act("c", "term.end", "/items/"+item+"/terms/"+reviewer+"/end", M{"item_id": item, "term_id": reviewer}, "T1", M{"actor_term": reviewer, "reason_code": "leave"}, 200)
	d.read("c", "/desk/actions/"+str(old, "action_ref"), 404)
	require.True(t, d.read("c", "/handover")["cleared"].(bool))
	require.Equal(t, "vacant", d.responsibility("a", "fill_seat")["disposition"])
	require.Equal(t, 1, d.count("SELECT count(*) FROM work_reviews WHERE id=$1 AND status='void'", result["review_id"]))
	require.NotEmpty(t, d.action("b", "mine", "prepare"))
	next := inboxHTTPAppoint(d.workFixture, item, owner, "R1", "d")
	require.NotEqual(t, reviewer, next)
	require.Empty(t, deskTestRows(d.read("d", "/desk?lane=mine")))
	d.read("d", "/desk/actions/"+str(old, "action_ref"), 404)
	d.responsibility("d", "reviewer")
	d.exec("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", d.users["a"])
	d.read("a", "/handover", 401, 403, 404)
	require.Empty(t, deskTestRows(d.read("b", "/desk")))
	require.NoError(t, d.h.Tick(t.Context()))
	require.Equal(t, 1, d.count("SELECT count(*) FROM work_items WHERE id=$1 AND (frozen_at IS NOT NULL OR closed_at IS NOT NULL)", item))
}

func TestNextHandoverManagerAndOwnerIndependentHTTP(t *testing.T) {
	d := newDeskProbe(t)
	id, _ := inboxHTTPPublish(d.workFixture, M{})
	r := d.act("a", "roster.create", "/rosters", M{}, "", M{"name": "仅本人名册"}, 201)
	rid := str(r, "roster_id")
	path := "/rosters/" + rid
	d.responsibility("a", "roster_manager")
	var account string
	require.NoError(t, d.p.QueryRow(t.Context(), "SELECT applicant_ref FROM work_accounts WHERE user_id=$1", d.users["b"]).Scan(&account))
	invite := d.act("a", "roster.invite", path+"/invitations", M{"roster_id": rid}, "R1", M{"account_ref": account}, 201)
	member := str(invite, "membership_id")
	target := M{"roster_id": rid, "membership_id": member}
	m := path + "/members/" + member
	d.act("b", "roster.accept", m+"/accept", target, "R2", M{}, 200)
	d.act("a", "roster.transfer", m+"/transfer", target, "R3", M{}, 200)
	d.responsibility("b", "roster_manager")
	d.responsibility("a", "owner")
	require.Equal(t, 1, d.count("SELECT count(*) FROM work_terms WHERE item_id=$1 AND slot='O' AND user_id=$2 AND ended_at IS NULL", id, d.users["a"]))
	other := d.read("b", "/handover")
	require.False(t, strings.Contains(string(canonical(other)), id))
	require.True(t, d.read("c", "/handover")["cleared"].(bool))
}

func TestNextHandoverUnknownAndExistingSideBySidePG(t *testing.T) {
	d := newDeskProbe(t)
	inboxHTTPPublish(d.workFixture, M{})
	tx, err := d.p.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(t.Context(), "LOCK TABLE work_roster_members IN ACCESS EXCLUSIVE MODE")
	require.NoError(t, err)
	start := time.Now()
	page := d.read("a", "/handover")
	require.Less(t, time.Since(start), 2*time.Second)
	require.Equal(t, false, page["complete"])
	require.Equal(t, false, page["cleared"])
	require.NotEmpty(t, page["items"])
	require.Contains(t, string(canonical(page["coverage"])), "unknown")
	clear := d.read("b", "/handover")
	require.Equal(t, false, clear["cleared"])
	require.NoError(t, tx.Rollback(t.Context()))
	require.Equal(t, true, d.read("b", "/handover")["cleared"])
	require.Equal(t, false, d.read("a", "/handover")["cleared"])
	d.exec("UPDATE work_mode SET verified=false WHERE singleton")
	t.Cleanup(func() { _, _ = d.p.Exec(context.Background(), "UPDATE work_mode SET verified=true WHERE singleton") })
	d.read("a", "/handover", 403, 404, 503)
	d.read("a", "/closeout", 403, 404, 503)
	require.Zero(t, d.count("SELECT count(*) FROM work_desk_page_sessions"))
}

func TestNextHandoverPlanControlHTTP(t *testing.T) {
	d := newDeskProbe(t)
	plan := d.act("a", "plan.create", "/plans", M{}, "", M{"name": "月报", "goal": "draft", "calendar": "week", "zone": "Asia/Singapore", "rule": M{"day": 1, "local_time": "09:30", "template": workTestDraft()}}, 201)
	pid := str(plan, "plan_id")
	row := d.responsibility("a", "plan")
	require.Equal(t, pid, obj(row, "target")["plan_id"])
	d.act("a", "plan.disable", "/plans/"+pid+"/disable", M{"plan_id": pid}, "A1", M{}, 200)
	require.True(t, d.read("a", "/handover")["cleared"].(bool))
}
