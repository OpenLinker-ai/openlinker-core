package collaboration

import (
	"context"
	"fmt"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func inboxHTTPFixture(t *testing.T) *workFixture {
	t.Helper()
	inboxTestDatabase(t)
	f := fixtureWork(t)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_, err := f.p.Exec(ctx, "DELETE FROM work_items WHERE owner_id=$1", f.users["a"])
		require.NoError(t, err)
		ids := []string{f.users["a"], f.users["b"], f.users["c"], f.users["d"]}
		for _, stmt := range []string{
			"DELETE FROM work_snapshots WHERE user_id=ANY($1::uuid[])",
			"DELETE FROM work_inbox_users WHERE user_id=ANY($1::uuid[])",
			"DELETE FROM work_operations WHERE user_id=ANY($1::uuid[])",
			"DELETE FROM work_limits WHERE subject=ANY($1::uuid[])",
			"DELETE FROM users WHERE id=ANY($1::uuid[])",
		} {
			_, err = f.p.Exec(ctx, stmt, ids)
			require.NoError(t, err)
		}
	})
	f.cfg.WorkNoticesEnabled = true
	require.NoError(t, ChangeMode(t.Context(), f.p, f.cfg))
	return f
}

func inboxHTTPPublish(f *workFixture, ext M) (string, string) {
	f.t.Helper()
	created := f.act("a", "item.create", "/items", M{}, "", M{"create_id": nil, "draft": workTestDraft()}, 201)
	item := str(created, "item_id")
	detail := f.get("a", "/items/"+item)
	terms := detail["terms"].([]any)
	require.Len(f.t, terms, 1)
	owner := str(terms[0].(M), "term_id")
	require.NotEmpty(f.t, owner)
	f.act("a", "item.publish", "/items/"+item+"/publish", M{"item_id": item}, "J1", M{
		"owner_term": owner, "mode": "request", "policy": "independent", "initial_reviewer": "pending",
		"brief_ref": detail["brief_ref"], "extensions": ext,
	}, 200)
	return item, owner
}

func TestInboxHTTPPreferenceLifecycleAndClosure(t *testing.T) {
	f := inboxHTTPFixture(t)
	h := NewHandler(f.p, f.cfg, nil)
	item, owner := inboxHTTPPublish(f, M{})
	actions := f.get("a", "/actions")
	require.EqualValues(t, 2, actions["visible_actions"])
	require.EqualValues(t, 1, actions["unresolved_groups"])
	require.Empty(t, f.get("b", "/actions")["items"])
	first := str(inboxTestAction(t, actions, "L"), "action_id")
	path := "/preferences/" + first
	f.send("b", "GET", path, nil, "", "", 404)
	require.EqualValues(t, 0, f.get("a", path)["preference_version"])
	input := M{"type": "snooze", "value": time.Now().UTC().Add(2 * time.Hour).Format(time.RFC3339), "action_ref": first}
	ticket, _ := f.ticket("a", "preference.set", M{"subject": first}, "P0", input)
	key := str(ticket, "key")
	res := f.send("a", "PUT", path, input, key, "P0", 200)
	require.EqualValues(t, 1, obj(res, "result")["preference_version"])
	require.Equal(t, true, f.send("a", "PUT", path, input, key, "P0", 200)["replayed"])
	require.EqualValues(t, 1, f.get("a", "/actions")["visible_actions"])
	require.Equal(t, first, inboxTestAction(t, f.get("a", "/actions?view=snoozed"), "L")["action_id"])
	require.NoError(t, h.Tick(t.Context()))
	notices := f.get("a", "/notices")
	require.EqualValues(t, 1, notices["notice_unread"])
	message := notices["items"].([]any)[0].(M)
	require.Len(t, message, 5)
	require.Equal(t, "ordinary", message["kind"])
	npath := "/notices/" + str(message, "notice_id")
	require.Equal(t, M{"type": "item", "item_id": item}, f.get("a", npath+"/target"))
	f.send("b", "GET", npath+"/target", nil, "", "", 404)
	f.send("b", "GET", npath, nil, "", "", 404)
	f.act("a", "notice.read", npath+"/read", M{"notice_id": message["notice_id"]}, "N1", M{}, 200)
	require.NotNil(t, f.get("a", npath)["read_at"])
	require.NoError(t, h.Tick(t.Context()))
	require.EqualValues(t, 0, f.get("a", "/notices")["notice_unread"])
	f.act("a", "item.cancel", "/items/"+item+"/cancel", M{"item_id": item}, "J2", M{"owner_term": owner, "reason_code": "changed_scope"}, 200)
	f.send("a", "GET", path, nil, "", "", 404)
	f.send("a", "GET", npath, nil, "", "", 404)
	f.send("a", "GET", npath+"/target", nil, "", "", 404)
	require.Empty(t, f.get("a", "/actions?view=all")["items"])
	require.Empty(t, f.get("a", "/notices")["items"])
	require.Equal(t, M{"outcome": "saved"}, obj(f.send("a", "PUT", path, input, key, "P0", 200), "result"))
	archive := M{"type": "archive", "value": true, "item_id": item}
	f.act("a", "preference.set", "/preferences/"+item, M{"subject": item}, "P0", archive, 200)
	require.Equal(t, true, f.get("a", "/preferences/"+item)["value"])
	require.Empty(t, f.get("a", "/items?view=mine")["items"])
	require.Len(t, f.get("a", "/items?view=archived")["items"], 1)
	f.send("b", "GET", "/preferences/"+item, nil, "", "", 404)
	require.NoError(t, h.Tick(t.Context()))
	closed := f.get("a", "/notices")
	require.Len(t, closed["items"], 1)
	require.Equal(t, "canceled", closed["items"].([]any)[0].(M)["kind"])
}

func TestInboxHTTPReadThroughAcrossSnapshots(t *testing.T) {
	f := inboxHTTPFixture(t)
	h := NewHandler(f.p, f.cfg, nil)
	inboxHTTPPublish(f, M{"review_mode": "unanimous", "reviewer_count": 2})
	require.NoError(t, h.Tick(t.Context()))
	page := f.get("a", "/notices?view=unread&limit=1")
	require.EqualValues(t, 3, page["notice_unread"])
	require.Len(t, page["items"], 1)
	cursor := str(page, "next_cursor")
	require.NotEmpty(t, cursor)
	f.send("a", "GET", "/notices?view=read&limit=1&cursor="+cursor, nil, "", "", 409)
	f.send("b", "GET", "/notices?view=unread&limit=1&cursor="+cursor, nil, "", "", 409)
	ver := fmt.Sprintf("N%.0f", page["snapshot_version"])
	input := M{"scope": "page", "snapshot_ref": page["snapshot_ref"], "page_ref": page["page_ref"]}
	f.act("a", "notice.range", "/notices/read-through", M{}, ver, input, 200)
	require.EqualValues(t, 2, f.get("a", "/notices")["notice_unread"])
	inboxHTTPPublish(f, M{})
	require.NoError(t, h.Tick(t.Context()))
	next := f.get("a", "/notices?view=unread&limit=1&cursor="+cursor)
	require.Equal(t, page["as_of"], next["as_of"])
	require.Equal(t, true, next["refresh_available"])
	require.EqualValues(t, 4, next["notice_unread"])
	all := M{"scope": "filtered", "snapshot_ref": page["snapshot_ref"], "page_ref": nil}
	ticket, _ := f.ticket("a", "notice.range", M{}, ver, all)
	for _, replayed := range []bool{false, true} {
		res := f.send("a", "POST", "/notices/read-through", all, str(ticket, "key"), ver, 200)
		require.Equal(t, replayed, res["replayed"])
		require.Equal(t, M{"outcome": "processed"}, obj(res, "result"))
		require.EqualValues(t, 2, f.get("a", "/notices")["notice_unread"])
	}
}

func TestInboxHTTPDisabledAndResubscribed(t *testing.T) {
	f := inboxHTTPFixture(t)
	h := NewHandler(f.p, f.cfg, nil)
	sub := func(version string, enabled bool) M {
		return f.act("a", "preference.set", "/preferences/subscribe", M{"subject": "subscribe"}, version,
			M{"type": "subscribe", "value": enabled}, 200)
	}
	require.EqualValues(t, 1, sub("P0", true)["preference_version"])
	inboxHTTPPublish(f, M{})
	require.NoError(t, h.Tick(t.Context()))
	require.EqualValues(t, 2, f.get("a", "/notices")["notice_unread"])
	sub("P1", false)
	inboxHTTPPublish(f, M{})
	sub("P2", true)
	require.NoError(t, h.Tick(t.Context()))
	require.EqualValues(t, 2, f.get("a", "/notices")["notice_unread"])
	f.cfg.WorkNoticesEnabled = false
	require.NoError(t, ChangeMode(t.Context(), f.p, f.cfg))
	f.send("a", "GET", "/notices", nil, "", "", 404)
	f.send("a", "GET", "/preferences/subscribe", nil, "", "", 404)
	inboxHTTPPublish(f, M{})
	require.EqualValues(t, 6, f.get("a", "/actions")["visible_actions"])
	f.cfg.WorkNoticesEnabled = true
	require.NoError(t, ChangeMode(t.Context(), f.p, f.cfg))
	require.NoError(t, h.Tick(t.Context()))
	require.EqualValues(t, 2, f.get("a", "/notices")["notice_unread"])
}

func inboxHTTPVerify(f *workFixture, item, owner, slot, user string) M {
	f.t.Helper()
	path := "/items/" + item
	j := str(f.get("a", path), "revision")
	issued := f.act("a", "offer.issue", path+"/offers", M{"item_id": item}, j,
		M{"owner_term": owner, "slot": slot, "incumbent": nil, "reason_code": "vacancy", "replace": nil}, 201)
	offer := str(issued, "offer_id")
	f.act(user, "offer.apply", "/offers/apply", M{}, "", M{"token": issued["fragment"]}, 200)
	pending := f.get(user, "/offers/"+offer)
	require.NotContains(f.t, pending, "brief")
	require.Empty(f.t, f.get(user, "/actions?view=offers")["items"])
	check := inboxTestAction(f.t, f.get("a", "/actions?view=verify"), slot)
	require.Equal(f.t, "verify_offer", check["kind"])
	f.act("a", "offer.verify", "/offers/"+offer+"/verify", M{"offer_id": offer}, "F2",
		M{"owner_term": owner, "slot": slot, "applicant_ref": pending["applicant_ref"], "check_code": pending["check_code"]}, 200)
	list := f.get(user, "/actions?view=offers")
	group := list["items"].([]any)[0].(M)
	require.Nil(f.t, group["item_id"])
	require.Nil(f.t, group["item_code"])
	require.Equal(f.t, offer, group["offer_id"])
	require.Equal(f.t, M{"type": "offer", "offer_id": offer}, inboxTestAction(f.t, list, slot)["subject_ref"])
	return f.get(user, "/offers/"+offer)
}

func inboxHTTPAppoint(f *workFixture, item, owner, slot, user string) string {
	f.t.Helper()
	offer := inboxHTTPVerify(f, item, owner, slot, user)
	id := str(offer, "offer_id")
	res := f.act(user, "offer.accept", "/offers/"+id+"/accept", M{"offer_id": id}, "F3",
		M{"slot": slot, "brief_ref": offer["brief_ref"], "effects_ref": offer["effects_ref"]}, 200)
	return str(res, "term_id")
}

func TestInboxHTTPDeclineReissueAndQuestion(t *testing.T) {
	f := inboxHTTPFixture(t)
	h := NewHandler(f.p, f.cfg, nil)
	item, owner := inboxHTTPPublish(f, M{})
	initial := f.get("a", "/actions")
	leadAction := str(inboxTestAction(t, initial, "L"), "action_id")
	reviewerAction := str(inboxTestAction(t, initial, "R1"), "action_id")
	require.NoError(t, h.Tick(t.Context()))
	first := f.get("a", "/notices")
	for _, m := range first["items"].([]any) {
		key := str(m.(M), "notice_id")
		f.act("a", "notice.read", "/notices/"+key+"/read", M{"notice_id": key}, "N1", M{}, 200)
	}
	f.act("a", "preference.set", "/preferences/"+leadAction, M{"subject": leadAction}, "P0",
		M{"type": "snooze", "action_ref": leadAction, "value": time.Now().UTC().Add(time.Hour).Format(time.RFC3339)}, 200)
	offer := inboxHTTPVerify(f, item, owner, "L", "b")
	id := str(offer, "offer_id")
	f.send("a", "GET", "/preferences/"+leadAction, nil, "", "", 404)
	require.NoError(t, h.Tick(t.Context()))
	notices := f.get("b", "/notices")
	require.Len(t, notices["items"], 1)
	path := "/notices/" + str(notices["items"].([]any)[0].(M), "notice_id") + "/target"
	require.Equal(t, M{"type": "offer", "offer_id": id}, f.get("b", path))
	f.act("b", "offer.decline", "/offers/"+id+"/decline", M{"offer_id": id}, "F3", M{}, 200)
	f.send("b", "GET", path, nil, "", "", 404)
	next := f.get("a", "/actions")
	require.NotEqual(t, leadAction, inboxTestAction(t, next, "L")["action_id"])
	require.Equal(t, reviewerAction, inboxTestAction(t, next, "R1")["action_id"])
	require.EqualValues(t, 0, next["snoozed_actions"])
	require.NoError(t, h.Tick(t.Context()))
	require.EqualValues(t, 1, f.get("a", "/notices")["notice_unread"])
	lead := inboxHTTPAppoint(f, item, owner, "L", "b")
	prep := inboxTestAction(t, f.get("b", "/actions"), "L")
	require.Equal(t, "prepare", prep["kind"])
	area := "/items/" + item
	question := f.act("b", "blocker.open", area+"/blockers", M{"item_id": item}, str(f.get("b", area), "revision"),
		M{"lead_term": lead, "kind": "material", "mode": "ask_owner", "text": "附件由谁保管？"}, 201)
	require.Empty(t, f.get("b", "/actions")["items"])
	answer := inboxTestAction(t, f.get("a", "/actions"), "O")
	require.Equal(t, "answer", answer["kind"])
	target := M{"item_id": item, "blocker_id": question["blocker_id"]}
	bpath := area + "/blockers/" + str(question, "blocker_id")
	answered := f.act("a", "blocker.answer", bpath+"/answer", target, str(question, "revision"),
		M{"owner_term": owner, "lead_term": lead, "blocker_version": question["version"], "text": "由项目负责人保管。"}, 200)
	require.Equal(t, "check_answer", inboxTestAction(t, f.get("b", "/actions"), "L")["kind"])
	f.act("b", "blocker.resolve", bpath+"/resolve", target, str(answered, "revision"),
		M{"owner_term": owner, "lead_term": lead, "blocker_version": answered["version"]}, 200)
	resumed := inboxTestAction(t, f.get("b", "/actions"), "L")
	require.Equal(t, "prepare", resumed["kind"])
	require.NotEqual(t, prep["action_id"], resumed["action_id"])
	require.Equal(t, reviewerAction, inboxTestAction(t, f.get("a", "/actions"), "R1")["action_id"])
}

func inboxHTTPDeliver(f *workFixture, item, lead string) (M, []string) {
	f.t.Helper()
	area := "/items/" + item
	current := f.get("b", area)
	ids := []string{}
	findings := []M{}
	for _, v := range obj(current, "brief")["criteria"].([]any) {
		id := str(v.(M), "id")
		ids = append(ids, id)
		findings = append(findings, M{"criterion_id": id, "result": "met", "evidence": "逐项核查完成", "evidence_ref": nil})
	}
	target := M{"item_id": item}
	rev := str(current, "revision")
	draft := M{"summary": "核对通过", "findings": findings, "source_ref": nil, "extensions": M{}}
	preview := f.act("b", "delivery.preview", area+"/previews", target, rev, M{"lead_term": lead, "draft": draft}, 201)
	result := f.act("b", "delivery.submit", area+"/deliveries", target, rev, M{"lead_term": lead, "draft": draft,
		"preview_id": preview["preview_id"], "confirmation": preview["confirmation"]}, 201)
	return result, ids
}

func TestInboxHTTPConsensusPerTermAndFinalReceipt(t *testing.T) {
	f := inboxHTTPFixture(t)
	item, owner := inboxHTTPPublish(f, M{"review_mode": "unanimous", "reviewer_count": 2})
	lead := inboxHTTPAppoint(f, item, owner, "L", "b")
	inboxHTTPAppoint(f, item, owner, "R1", "c")
	inboxHTTPAppoint(f, item, owner, "R2", "d")
	result, ids := inboxHTTPDeliver(f, item, lead)
	round := str(result, "round_id")
	require.NotEmpty(t, round)
	target := M{"item_id": item, "round_id": round}
	expected := M{"type": "round", "item_id": item, "round_id": round}
	path := "/items/" + item + "/rounds/" + round
	h := NewHandler(f.p, f.cfg, nil)
	narrow := *f.cfg
	narrow.WorkExtensions = ""
	require.NoError(t, NewHandler(f.p, &narrow, nil).Tick(t.Context()))
	for _, user := range []string{"c", "d"} {
		require.Empty(t, f.get(user, "/notices?kind=ordinary")["items"])
	}
	require.NoError(t, h.Tick(t.Context()))
	var second any
	for n, user := range []string{"c", "d"} {
		action := inboxTestAction(t, f.get(user, "/actions"), fmt.Sprint("R", n+1))
		require.Equal(t, expected, action["subject_ref"])
		require.Equal(t, []any{"round.vote"}, action["allowed_actions"])
		events := f.get(user, "/notices?kind=ordinary")
		require.Len(t, events["items"], 1)
		npath := "/notices/" + str(events["items"].([]any)[0].(M), "notice_id") + "/target"
		require.Equal(t, expected, f.get(user, npath))
		require.Empty(t, f.get(user, "/notices?kind=submitted")["items"])
		if n == 0 {
			second = inboxTestAction(t, f.get("d", "/actions"), "R2")["action_id"]
		} else {
			require.Equal(t, second, action["action_id"])
		}
		detail := f.get(user, path)
		vote := f.act(user, "round.vote", path+"/votes", target, "V1", M{"base": detail["base"],
			"decision": M{"outcome": "accepted", "criterion_ids": ids, "reason": nil}}, 200)
		require.Equal(t, []string{"recorded", "accepted"}[n], vote["outcome"])
		require.Empty(t, f.get(user, "/actions")["items"])
		f.send(user, "GET", npath, nil, "", "", 404)
	}
	require.NoError(t, h.Tick(t.Context()))
	for _, user := range []string{"a", "b", "c", "d"} {
		receipts := f.get(user, "/notices?kind=accepted")
		require.Len(t, receipts["items"], 1)
		id := str(receipts["items"].([]any)[0].(M), "notice_id")
		require.Equal(t, M{"type": "delivery", "item_id": item, "delivery_id": result["delivery_id"]}, f.get(user, "/notices/"+id+"/target"))
	}
}

func TestInboxHTTPCompetingConsumersRecoverOrphanedClaim(t *testing.T) {
	f := inboxHTTPFixture(t)
	peer := workTestPool(t)
	ctx := t.Context()
	inboxHTTPPublish(f, M{})
	first, err := f.p.Begin(ctx)
	require.NoError(t, err)
	defer first.Rollback(ctx)
	second, err := peer.Begin(ctx)
	require.NoError(t, err)
	defer second.Rollback(ctx)
	var now time.Time
	require.NoError(t, first.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now))
	a, err := inboxClaim(ctx, first, now, 1, f.users["a"], inboxRestrictions{})
	require.NoError(t, err)
	require.Len(t, a, 1)
	b, err := inboxClaim(ctx, second, now, 10, f.users["a"], inboxRestrictions{})
	require.NoError(t, err)
	require.Len(t, b, 1)
	require.NotEqual(t, a[0].entry, b[0].entry)
	require.NoError(t, first.Commit(ctx))
	require.NoError(t, second.Rollback(ctx))
	h := NewHandler(f.p, f.cfg, nil)
	require.NoError(t, h.Tick(ctx))
	require.EqualValues(t, 1, f.get("a", "/notices")["notice_unread"])
	tag, err := f.p.Exec(ctx, `UPDATE work_outbox SET claim_until=clock_timestamp()
        WHERE id=$1 AND claim_ref=$2 AND claim_until>clock_timestamp() AND completed_at IS NULL`, a[0].id, a[0].claim)
	require.NoError(t, err)
	require.EqualValues(t, 1, tag.RowsAffected())
	results := make(chan error, 2)
	for _, worker := range []*Handler{h, NewHandler(peer, f.cfg, nil)} {
		go func() { results <- worker.Tick(ctx) }()
	}
	err1, err2 := <-results, <-results
	require.NoError(t, err1)
	require.NoError(t, err2)
	require.NoError(t, h.Tick(ctx))
	require.EqualValues(t, 2, f.get("a", "/notices")["notice_unread"])
	var count, seq int
	require.NoError(t, f.p.QueryRow(ctx, `SELECT count(*),count(DISTINCT seq) FROM work_notices WHERE user_id=$1`, f.users["a"]).Scan(&count, &seq))
	require.Equal(t, 2, count)
	require.Equal(t, 2, seq)
}

func TestInboxHTTPRevocationBeforeSweepAndSnapshotRead(t *testing.T) {
	f := inboxHTTPFixture(t)
	item, owner := inboxHTTPPublish(f, M{})
	lead := inboxHTTPAppoint(f, item, owner, "L", "b")
	inboxHTTPAppoint(f, item, owner, "R1", "c")
	result, _ := inboxHTTPDeliver(f, item, lead)
	h := NewHandler(f.p, f.cfg, nil)
	require.NoError(t, h.Tick(t.Context()))
	todo := inboxTestAction(t, f.get("c", "/actions"), "R1")
	require.Equal(t, M{"type": "review", "item_id": item, "review_id": result["review_id"]}, todo["subject_ref"])
	page := f.get("c", "/notices?kind=ordinary")
	require.Len(t, page["items"], 1)
	notice := str(page["items"].([]any)[0].(M), "notice_id")
	ref := fmt.Sprintf("N%.0f", page["snapshot_version"])
	input := M{"scope": "filtered", "snapshot_ref": page["snapshot_ref"], "page_ref": nil}
	ticket, _ := f.ticket("c", "notice.range", M{}, ref, input)
	_, err := f.p.Exec(t.Context(), "UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", f.users["b"])
	require.NoError(t, err)
	f.send("c", "GET", "/notices/"+notice+"/target", nil, "", "", 404)
	f.send("c", "GET", "/notices/"+notice, nil, "", "", 404)
	require.Empty(t, f.get("c", "/notices?kind=ordinary")["items"])
	f.send("c", "POST", "/notices/read-through", input, str(ticket, "key"), ref, 200)
	var untouched bool
	require.NoError(t, f.p.QueryRow(t.Context(), "SELECT read_at IS NULL FROM work_notices WHERE id=$1", notice).Scan(&untouched))
	require.True(t, untouched)
	replacement := inboxTestAction(t, f.get("a", "/actions"), "L")
	require.Equal(t, "fill_seat", replacement["kind"])
	require.Empty(t, f.get("c", "/actions")["items"])
	require.NoError(t, h.Tick(t.Context()))
	after := inboxTestAction(t, f.get("a", "/actions"), "L")
	require.Equal(t, replacement["action_id"], after["action_id"])
	require.Equal(t, replacement["available_since"], after["available_since"])
	require.Empty(t, f.get("c", "/notices?kind=ordinary")["items"])
}

func TestInboxHTTPRepairAndVoidNeverReopenOldReview(t *testing.T) {
	f := inboxHTTPFixture(t)
	item, owner := inboxHTTPPublish(f, M{})
	lead := inboxHTTPAppoint(f, item, owner, "L", "b")
	inboxHTTPAppoint(f, item, owner, "R1", "c")
	first, criteria := inboxHTTPDeliver(f, item, lead)
	path := "/items/" + item + "/reviews/" + str(first, "review_id")
	original := inboxTestAction(t, f.get("c", "/actions"), "R1")
	review := f.get("c", path)
	decision := M{"outcome": "changes_requested", "criterion_ids": criteria[:1], "reason": "请补复测依据"}
	f.act("c", "review.decide", path+"/decision", M{"item_id": item, "review_id": first["review_id"]},
		str(review, "revision"), M{"base": review["base"], "decision": decision}, 200)
	require.Equal(t, "revise", inboxTestAction(t, f.get("b", "/actions"), "L")["kind"])
	require.Empty(t, f.get("c", "/actions")["items"])
	second, _ := inboxHTTPDeliver(f, item, lead)
	reopened := inboxTestAction(t, f.get("c", "/actions"), "R1")
	require.NotEqual(t, original["action_id"], reopened["action_id"])
	path = "/items/" + item + "/reviews/" + str(second, "review_id")
	pending := f.get("b", path)
	f.act("b", "review.withdraw", path+"/withdraw", M{"item_id": item, "review_id": second["review_id"]},
		str(pending, "revision"), M{"base": pending["base"]}, 200)
	require.Empty(t, f.get("c", "/actions")["items"])
	require.Equal(t, "prepare", inboxTestAction(t, f.get("b", "/actions"), "L")["kind"])
	h := NewHandler(f.p, f.cfg, nil)
	require.NoError(t, h.Tick(t.Context()))
	require.Empty(t, f.get("b", "/notices?kind=changes_requested")["items"])
	require.Empty(t, f.get("c", "/notices?kind=ordinary")["items"])
}

func TestInboxHTTPFirstGroupReplacementKeepsLastReachable(t *testing.T) {
	f := inboxHTTPFixture(t)
	owners := map[string]string{}
	last := ""
	for range 21 {
		item, owner := inboxHTTPPublish(f, M{})
		owners[item] = owner
		last = item
	}
	head := f.get("a", "/actions")
	require.Len(t, head["items"], 20)
	require.EqualValues(t, 21, head["visible_groups"])
	first := str(head["items"].([]any)[0].(M), "item_id")
	require.NotEqual(t, first, last)
	cursor := str(head, "next_cursor")
	require.NotEmpty(t, cursor)
	for range 3 {
		j := str(f.get("a", "/items/"+first), "revision")
		offer := f.act("a", "offer.issue", "/items/"+first+"/offers", M{"item_id": first}, j,
			M{"owner_term": owners[first], "slot": "R1", "incumbent": nil, "reason_code": "vacancy", "replace": nil}, 201)
		id := str(offer, "offer_id")
		f.act("a", "offer.revoke", "/offers/"+id+"/revoke", M{"offer_id": id}, "F1", M{"owner_term": owners[first]}, 200)
		tail := f.get("a", "/actions?cursor="+cursor)
		require.Equal(t, true, tail["refresh_available"])
		require.Equal(t, head["as_of"], tail["as_of"])
		require.Len(t, tail["items"], 1)
		require.Equal(t, last, tail["items"].([]any)[0].(M)["item_id"])
	}
	f.act("a", "item.cancel", "/items/"+last+"/cancel", M{"item_id": last}, "J2",
		M{"owner_term": owners[last], "reason_code": "no_longer_needed"}, 200)
	require.Empty(t, f.get("a", "/actions?cursor="+cursor)["items"])
	firstCode := str(f.get("a", "/items/"+first), "item_code")
	matched := f.get("a", "/actions?sort=oldest&item_code="+firstCode)
	require.Len(t, matched["items"], 1)
	require.Equal(t, first, matched["items"].([]any)[0].(M)["item_id"])
}

func TestInboxHTTPPlatformPauseAndOldAccountRetention(t *testing.T) {
	f := inboxHTTPFixture(t)
	h := NewHandler(f.p, f.cfg, nil)
	item, owner := inboxHTTPPublish(f, M{})
	inboxHTTPAppoint(f, item, owner, "L", "b")
	require.NoError(t, h.Tick(t.Context()))
	active := inboxTestAction(t, f.get("b", "/actions"), "L")
	require.Len(t, f.get("b", "/notices?kind=ordinary")["items"], 1)
	f.cfg.WorkItemsMode = "blocked"
	require.NoError(t, ChangeMode(t.Context(), f.p, f.cfg))
	defer func() {
		if f.cfg.WorkItemsMode == "blocked" {
			f.cfg.WorkItemsMode = "drain"
			require.NoError(t, ChangeMode(t.Context(), f.p, f.cfg))
		}
	}()
	f.send("b", "GET", "/actions", nil, "", "", 404)
	f.cfg.WorkItemsMode = "drain"
	require.NoError(t, ChangeMode(t.Context(), f.p, f.cfg))
	f.cfg.WorkItemsMode = "on"
	require.NoError(t, ChangeMode(t.Context(), f.p, f.cfg))
	require.Equal(t, active["action_id"], inboxTestAction(t, f.get("b", "/actions"), "L")["action_id"])
	_, err := f.p.Exec(t.Context(), "UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", f.users["b"])
	require.NoError(t, err)
	_, err = f.p.Exec(t.Context(), "UPDATE users SET disabled_at=NULL WHERE id=$1", f.users["b"])
	require.NoError(t, err)
	require.NoError(t, h.Tick(t.Context()))
	var retired int
	require.NoError(t, f.p.QueryRow(t.Context(), `SELECT count(*) FROM work_inbox_users p JOIN work_accounts a ON a.user_id=p.user_id
        WHERE p.user_id=$1 AND p.epoch<>a.epoch`, f.users["b"]).Scan(&retired))
	require.Zero(t, retired)
	require.Empty(t, f.get("b", "/actions")["items"])
	f.send("b", "GET", "/preferences/"+str(active, "action_id"), nil, "", "", 404)
	require.Empty(t, f.get("b", "/notices")["items"])
}

func TestInboxHTTPRecoverOpenPreferenceAndReadTickets(t *testing.T) {
	f := inboxHTTPFixture(t)
	inboxHTTPPublish(f, M{})
	h := NewHandler(f.p, f.cfg, nil)
	require.NoError(t, h.Tick(t.Context()))
	notice := f.get("a", "/notices?limit=1")
	n := str(notice["items"].([]any)[0].(M), "notice_id")
	action := str(inboxTestAction(t, f.get("a", "/actions"), "R1"), "action_id")
	for _, tc := range []struct {
		kind, path, method, condition string
		target, input                 M
	}{
		{"preference.set", "/preferences/" + action, "PUT", "P0", M{"subject": action}, M{"type": "snooze", "action_ref": action, "value": nil}},
		{"preference.set", "/preferences/subscribe", "PUT", "P0", M{"subject": "subscribe"}, M{"type": "subscribe", "value": false}},
		{"notice.range", "/notices/read-through", "POST", fmt.Sprintf("N%.0f", notice["snapshot_version"]), M{}, M{
			"scope": "page", "snapshot_ref": notice["snapshot_ref"], "page_ref": notice["page_ref"]}},
		{"notice.read", "/notices/" + n + "/read", "POST", "N1", M{"notice_id": n}, M{}},
	} {
		ticket, intent := f.ticket("a", tc.kind, tc.target, tc.condition, tc.input)
		path := "/operations/" + str(ticket, "op_ref")
		duplicate := f.send("a", "POST", "/operations", intent, "", "", 200)
		require.NotContains(t, duplicate, "key")
		require.Equal(t, "open", f.get("a", path)["state"])
		require.Equal(t, ticket["op_ref"], duplicate["op_ref"])
		f.send("b", "GET", path, nil, "", "", 404)
		require.Equal(t, "closed_unused", f.send("a", "POST", path+"/settle", M{}, "", "", 200)["state"])
		f.send("a", tc.method, tc.path, tc.input, str(ticket, "key"), tc.condition, 409)
		require.Equal(t, "closed_unused", f.get("a", path)["state"])
	}
	require.EqualValues(t, 0, f.get("a", "/preferences/"+action)["preference_version"])
	require.Equal(t, true, f.get("a", "/preferences/subscribe")["value"])
	require.EqualValues(t, 2, f.get("a", "/notices")["notice_unread"])
}

func TestInboxHTTPPreparationReflectsRosterAndDrain(t *testing.T) {
	f := inboxHTTPFixture(t)
	item, owner := inboxHTTPPublish(f, M{})
	inboxHTTPAppoint(f, item, owner, "L", "b")
	prepare := func() M {
		return inboxTestAction(t, f.get("b", "/actions"), "L")
	}
	first := prepare()
	require.Equal(t, "prepare", first["kind"])
	require.Equal(t, []any{"blocker.open"}, first["allowed_actions"])
	inboxHTTPAppoint(f, item, owner, "R1", "c")
	ready := prepare()
	require.Equal(t, first["action_id"], ready["action_id"])
	require.ElementsMatch(t, []any{"blocker.open", "delivery.preview"}, ready["allowed_actions"])
	f.cfg.WorkItemsMode = "drain"
	require.NoError(t, ChangeMode(t.Context(), f.p, f.cfg))
	defer func() {
		f.cfg.WorkItemsMode = "on"
		require.NoError(t, ChangeMode(t.Context(), f.p, f.cfg))
	}()
	draining := prepare()
	require.Equal(t, first["action_id"], draining["action_id"])
	require.Equal(t, []any{"delivery.preview"}, draining["allowed_actions"])
}

func TestInboxHTTPMixedSnapshotsShareRoomAndCascade(t *testing.T) {
	f := inboxHTTPFixture(t)
	inboxHTTPPublish(f, M{})
	inboxHTTPPublish(f, M{})
	require.NoError(t, NewHandler(f.p, f.cfg, nil).Tick(t.Context()))
	const regular = "/items?view=mine&limit=1"
	const reminders = "/notices?limit=1"
	const todo = "/actions?limit=1"
	more := func(root string, page M) string {
		cursor := str(page, "next_cursor")
		require.NotEmpty(t, cursor)
		return root + "&cursor=" + url.QueryEscape(cursor)
	}
	regularNext := more(regular, f.get("a", regular))
	noticePage := f.get("a", reminders)
	noticeNext := more(reminders, noticePage)
	version := fmt.Sprintf("N%.0f", noticePage["snapshot_version"])
	selected := M{"scope": "page", "snapshot_ref": noticePage["snapshot_ref"], "page_ref": noticePage["page_ref"]}
	ticket, _ := f.ticket("a", "notice.range", M{}, version, selected)
	todoNext := more(todo, f.get("a", todo))
	for range 7 {
		f.get("a", reminders)
	}
	require.Len(t, f.get("a", regularNext)["items"], 1)
	f.get("a", todo)
	f.send("a", "GET", regularNext, nil, "", "", 409)
	require.Len(t, f.get("a", noticeNext)["items"], 1)
	f.get("a", regular)
	f.send("a", "GET", noticeNext, nil, "", "", 409)
	f.send("a", "POST", "/notices/read-through", selected, str(ticket, "key"), version, 409)
	require.Len(t, f.get("a", todoNext)["items"], 1)
	require.Equal(t, noticePage["notice_unread"], f.get("a", reminders)["notice_unread"])
	var rows int
	require.NoError(t, f.p.QueryRow(t.Context(), `SELECT
        (SELECT count(*) FROM work_inbox_pages WHERE snapshot_id=$1)+
        (SELECT count(*) FROM work_inbox_segments WHERE snapshot_id=$1)+
        (SELECT count(*) FROM work_inbox_snapshots WHERE id=$1)`, noticePage["snapshot_ref"]).Scan(&rows))
	require.Zero(t, rows)
	f.get("b", reminders)
	statuses := make(chan int, 12)
	for n := range cap(statuses) {
		path := [...]string{regular, reminders, todo}[n%3]
		go func() {
			req := httptest.NewRequest("GET", "/api/v1/collaboration"+path, nil).WithContext(t.Context())
			req.Header.Set("Authorization", "Bearer "+f.tokens["a"])
			rec := httptest.NewRecorder()
			f.api.ServeHTTP(rec, req)
			statuses <- rec.Code
		}()
	}
	var failed []int
	for range cap(statuses) {
		if code := <-statuses; code != 200 {
			failed = append(failed, code)
		}
	}
	require.Empty(t, failed)
	for user, want := range map[string]int{"a": 10, "b": 1} {
		require.NoError(t, f.p.QueryRow(t.Context(), "SELECT count(*) FROM work_snapshots WHERE user_id=$1", f.users[user]).Scan(&rows))
		require.Equal(t, want, rows)
	}
}
