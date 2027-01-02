package collaboration

import (
	"net/url"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
)

func proofHTTPRow(f *workFixture, who, code, state string, archived bool) string {
	f.t.Helper()
	view := "mine"
	if archived {
		view = "archived"
	}
	rows := list(f.get(who, "/items?view="+view), "items")
	require.Len(f.t, rows, 1)
	row := rows[0].(M)
	ref := str(row, "proof_ref")
	require.NotEmpty(f.t, ref)
	require.Equal(f.t, M{"item_code": code, "state": state, "body_removed": true, "archived": archived, "proof_ref": ref}, row)
	require.Equal(f.t, rows, list(f.get(who, "/items?item_code="+url.QueryEscape(code)), "items"))
	for _, view := range []string{"mine", "closed", "archived"} {
		area := "/items?view=" + view
		for _, query := range []string{area, area + "&q=" + url.QueryEscape(code)} {
			page := list(f.get(who, query), "items")
			if (view == "archived") == archived {
				require.Equal(f.t, []any{row}, page)
			} else {
				require.Empty(f.t, page)
			}
		}
		require.Empty(f.t, list(f.get(who, area+"&q="+url.QueryEscape("巡检")), "items"))
	}
	return "/proofs/" + url.PathEscape(ref)
}

func proofHTTPGone(f *workFixture, who, code, id, path string) {
	f.t.Helper()
	for _, query := range []string{"view=mine", "view=archived", "view=closed", "item_code=" + url.QueryEscape(code), "q=" + url.QueryEscape(code), "view=archived&q=" + url.QueryEscape(code), "q=" + url.QueryEscape("巡检")} {
		require.Empty(f.t, list(f.get(who, "/items?"+query), "items"))
	}
	require.Empty(f.t, list(f.get(who, "/access/terms?item_code="+url.QueryEscape(code)), "items"))
	for _, direct := range []string{path, "/items/" + id, "/preferences/" + id} {
		f.send(who, "GET", direct, nil, "", "", 404)
	}
}

func proofHTTPEnd(f *workFixture, who, code, slot, authority string) {
	f.t.Helper()
	find := func() M {
		for _, entry := range list(f.get(who, "/access/terms?item_code="+url.QueryEscape(code)), "items") {
			row := entry.(M)
			if row["slot"] == slot {
				return row
			}
		}
		return nil
	}
	entry := find()
	require.NotNil(f.t, entry)
	require.Equal(f.t, code, entry["item_code"])
	require.Equal(f.t, authority, entry["authority"])
	require.EqualValues(f.t, 1, entry["term_version"])
	reason := "leave"
	if authority == "owner" {
		reason = "remove"
	}
	ref := str(entry, "term_ref")
	result := f.act(who, "access.end", "/access/terms/"+ref+"/end", M{"term_ref": ref}, "T1", M{"authority": authority, "reason_code": reason}, 200)
	require.Equal(f.t, M{"outcome": "ended"}, result)
	require.Nil(f.t, find())
}

func proofHTTPAge(f *workFixture, item string, days int) {
	f.t.Helper()
	tag, err := f.p.Exec(f.t.Context(), `UPDATE work_items SET closed_at=t.closed,body_until=t.closed+interval '90 days',hold_until=t.closed+interval '365 days'
        FROM (SELECT clock_timestamp()-$2::int*interval '24 hours' AS closed) t WHERE id=$1 AND closed_at IS NOT NULL`, item, days)
	require.NoError(f.t, err)
	require.EqualValues(f.t, 1, tag.RowsAffected())
}

func proofHTTPFreshLogin(f *workFixture, who string) {
	f.t.Helper()
	token, err := auth.GenerateTokenWithVersion(f.users[who], f.cfg.JWTSecret, 2*time.Hour, 0)
	require.NoError(f.t, err)
	require.True(f.t, f.tokens[who] != token)
	f.tokens[who] = token
}

func TestWorkHTTPEmptyProofLifecycle(t *testing.T) {
	for _, closure := range []string{"abandoned", "canceled", "owner_lost"} {
		t.Run(closure, func(t *testing.T) {
			f := inboxHTTPFixture(t)
			var item, code, owner string
			who := "a"
			if closure == "abandoned" {
				item, _, _ = lifecycleCreate(t, f, "巡检草稿")
				detail := f.get("a", "/items/"+item)
				owner = str(list(detail, "terms")[0].(M), "term_id")
				code = str(detail, "item_code")
				f.act("a", "item.cancel", "/items/"+item+"/cancel", M{"item_id": item}, "J1", M{"owner_term": owner, "reason_code": "abandon"}, 200)
			} else {
				who = "b"
				item, owner = inboxHTTPPublish(f, M{})
				inboxHTTPAppoint(f, item, owner, "L", "b")
				inboxHTTPAppoint(f, item, owner, "R1", "c")
				detail := f.get("a", "/items/"+item)
				code = str(detail, "item_code")
				if closure == "owner_lost" {
					lost := retentionLoseOwner(t, f, 121)
					_, err := f.p.Exec(t.Context(), "UPDATE work_items SET created_at=$2,published_at=$2 WHERE id=$1", item, lost.Add(-day))
					require.NoError(t, err)
				} else {
					f.act("a", "item.cancel", "/items/"+item+"/cancel", M{"item_id": item}, str(detail, "revision"), M{"owner_term": owner, "reason_code": "changed_scope"}, 200)
					proofHTTPAge(f, item, 91)
				}
			}
			h := NewHandler(f.p, f.cfg, nil)
			require.NoError(t, h.Tick(t.Context()))
			check := func(actor string) string {
				t.Helper()
				proofHTTPFreshLogin(f, actor)
				ref := proofHTTPRow(f, actor, code, "canceled", false)
				receipt := f.get(actor, ref)
				require.NotEmpty(t, receipt["closed_at"])
				require.Equal(t, M{"item_code": code, "state": "canceled", "closure": closure, "closed_at": receipt["closed_at"], "versions": []any{}, "next_cursor": nil}, receipt)
				f.send(actor, "GET", "/items/"+item, nil, "", "", 410)
				return ref
			}
			ref := check(who)
			proofHTTPGone(f, "d", code, item, ref)
			var versions int
			require.NoError(t, f.p.QueryRow(t.Context(), "SELECT count(*) FROM work_deliveries WHERE item_id=$1", item).Scan(&versions))
			require.Zero(t, versions)
			if closure == "abandoned" {
				require.Empty(t, list(f.get("a", "/access/terms"), "items"))
				_, err := f.p.Exec(t.Context(), "UPDATE work_items SET hold_until=clock_timestamp() WHERE id=$1", item)
				require.NoError(t, err)
			} else {
				second := check("c")
				require.NotEqual(t, ref, second)
				f.send("c", "GET", ref, nil, "", "", 404)
				if closure == "canceled" {
					proofHTTPEnd(f, "a", code, "L", "owner")
				} else {
					proofHTTPEnd(f, "b", code, "L", "self")
				}
				proofHTTPGone(f, "b", code, item, ref)
				require.Empty(t, f.get("c", second)["versions"])
				proofHTTPEnd(f, "c", code, "R1", "self")
				proofHTTPGone(f, "c", code, item, second)
			}
			require.NoError(t, h.Tick(t.Context()))
			proofHTTPGone(f, who, code, item, ref)
		})
	}
}

func proofHTTPDecide(f *workFixture, item, lead, reviewer, outcome string) (string, string) {
	f.t.Helper()
	sent, criteria := inboxHTTPDeliver(f, item, lead)
	q := "/items/" + item + "/reviews/" + str(sent, "review_id")
	review := f.get(reviewer, q)
	decision := M{"outcome": outcome, "criterion_ids": criteria, "reason": nil}
	if outcome == "changes_requested" {
		decision["reason"] = "复核原件"
		decision["criterion_ids"] = criteria[:1]
	}
	f.act(reviewer, "review.decide", q+"/decision", M{"item_id": item, "review_id": sent["review_id"]}, str(review, "revision"), M{"base": review["base"], "decision": decision}, 200)
	return str(sent, "delivery_id"), q
}

func TestWorkHTTPProofComparisonFiltersEitherSide(t *testing.T) {
	f := inboxHTTPFixture(t)
	item, owner := inboxHTTPPublish(f, M{})
	lead := inboxHTTPAppoint(f, item, owner, "L", "b")
	inboxHTTPAppoint(f, item, owner, "R1", "c")
	area := "/items/" + item
	code := str(f.get("b", area), "item_code")
	first, q1 := proofHTTPDecide(f, item, lead, "c", "changes_requested")
	proofHTTPEnd(f, "c", code, "R1", "self")
	inboxHTTPAppoint(f, item, owner, "R1", "d")
	second, q2 := proofHTTPDecide(f, item, lead, "d", "accepted")
	body := func(delivery string) string {
		return area + "/deliveries/" + delivery + "/body"
	}
	for _, cleared := range []bool{false, true} {
		status := 200
		if cleared {
			proofHTTPAge(f, item, 91)
			require.NoError(t, NewHandler(f.p, f.cfg, nil).Tick(t.Context()))
			status = 410
		}
		for _, path := range []string{q1, body(first), body(second) + "?compare_to=" + first, body(first) + "?compare_to=" + second} {
			f.send("d", "GET", path, nil, "", "", 404)
			f.send("c", "GET", path, nil, "", "", 404)
			f.send("b", "GET", path, nil, "", "", status)
		}
		for _, path := range []string{q2, body(second)} {
			f.send("d", "GET", path, nil, "", "", status)
			f.send("c", "GET", path, nil, "", "", 404)
		}
	}
	path := proofHTTPRow(f, "d", code, "accepted", false)
	delivery := f.get("d", path)
	require.Len(t, delivery["versions"], 1)
	require.EqualValues(t, 2, list(delivery, "versions")[0].(M)["version"])
	require.Nil(t, delivery["next_cursor"])
	all := proofHTTPRow(f, "b", code, "accepted", false)
	require.Len(t, f.get("b", all)["versions"], 2)
	f.send("d", "GET", all, nil, "", "", 404)
	proofHTTPGone(f, "c", code, item, path)
}

func TestWorkHTTPProofExpiryAndRevocation(t *testing.T) {
	f := inboxHTTPFixture(t)
	item, owner := inboxHTTPPublish(f, M{})
	lead := inboxHTTPAppoint(f, item, owner, "L", "b")
	inboxHTTPAppoint(f, item, owner, "R1", "c")
	area := "/items/" + item
	code := str(f.get("b", area), "item_code")
	require.Len(t, list(f.get("c", "/items?q="+url.QueryEscape("巡检")), "items"), 1)
	old, q1 := proofHTTPDecide(f, item, lead, "c", "changes_requested")
	current, q2 := proofHTTPDecide(f, item, lead, "c", "accepted")
	first := area + "/deliveries/" + old
	second := area + "/deliveries/" + current
	compare := second + "/body?compare_to=" + old
	require.NotNil(t, f.get("c", compare)["compare_to"])
	for _, who := range []string{"a", "c"} {
		f.act(who, "preference.set", "/preferences/"+item, M{"subject": item}, "P0", M{"type": "archive", "item_id": item, "value": true}, 200)
		require.Len(t, list(f.get(who, "/items?view=archived&q="+url.QueryEscape("巡检")), "items"), 1)
	}
	paths := []string{area, area + "/activity", area + "/deliveries", q1, q2, first, second, first + "/body", second + "/body", compare}
	body := func(who string, status int) {
		t.Helper()
		for _, path := range paths {
			reply := f.send(who, "GET", path, nil, "", "", status)
			if status == 410 {
				require.Equal(t, "body_removed", obj(obj(reply, "error"), "details")["reason"])
			}
			for _, hidden := range []string{"巡检", "核对通过", "复核原件", old, item} {
				require.NotContains(t, string(canonical(reply)), hidden)
			}
		}
		f.send(who, "GET", second+"/body?compare_to="+uuid.NewString(), nil, "", "", 404)
	}
	proofHTTPAge(f, item, 91)
	h := NewHandler(f.p, f.cfg, nil)
	require.NoError(t, h.Tick(t.Context()))
	pathsByUser := map[string]string{}
	pagesByUser := map[string]string{}
	actors := []string{"a", "b", "c"}
	for _, actor := range actors {
		proofHTTPFreshLogin(f, actor)
		path := proofHTTPRow(f, actor, code, "accepted", actor != "b")
		receipt := f.get(actor, path)
		require.Equal(t, "accepted", receipt["closure"])
		require.Equal(t, "accepted", receipt["state"])
		require.Len(t, receipt["versions"], 2)
		for i, kind := range []string{"changes_requested", "accepted"} {
			version := list(receipt, "versions")[i].(M)
			require.EqualValues(t, i+1, version["version"])
			require.Equal(t, kind, version["outcome"])
			require.NotEmpty(t, version["decision_ref"])
			require.NotEmpty(t, version["receipt_ref"])
		}
		for _, hidden := range []string{"巡检", "核对通过", "复核原件", old, item, lead, f.users["c"]} {
			require.NotContains(t, string(canonical(receipt)), hidden)
		}
		body(actor, 410)
		pathsByUser[actor] = path
		firstPage := f.get(actor, path+"?limit=1")
		require.Equal(t, []any{list(receipt, "versions")[0]}, firstPage["versions"])
		cursor := str(firstPage, "next_cursor")
		require.NotEmpty(t, cursor)
		next := "?limit=1&cursor=" + url.QueryEscape(cursor)
		pagesByUser[actor] = path + next
		secondPage := f.get(actor, pagesByUser[actor])
		require.Equal(t, []any{list(receipt, "versions")[1]}, secondPage["versions"])
		require.Nil(t, secondPage["next_cursor"])
		if actor == "a" {
			for _, query := range []string{"?limit=0", "?limit=101"} {
				f.send(actor, "GET", path+query, nil, "", "", 422)
			}
			for _, query := range []string{"?limit=1&limit=1", "?other=1", next + "&cursor=" + url.QueryEscape(cursor)} {
				f.send(actor, "GET", path+query, nil, "", "", 400)
			}
		} else {
			f.send("a", "GET", pathsByUser["a"]+next, nil, "", "", 404)
		}
	}
	require.NotEqual(t, pathsByUser["b"], pathsByUser["c"])
	f.send("b", "GET", pathsByUser["c"], nil, "", "", 404)
	proofHTTPGone(f, "d", code, item, pathsByUser["b"])
	body("d", 404)
	proofHTTPAge(f, item, 364)
	for _, actor := range actors {
		require.Equal(t, pathsByUser[actor], proofHTTPRow(f, actor, code, "accepted", actor != "b"))
		require.Len(t, f.get(actor, pathsByUser[actor])["versions"], 2)
		body(actor, 410)
	}
	gone := func(who string) {
		t.Helper()
		proofHTTPGone(f, who, code, item, pathsByUser[who])
		f.send(who, "GET", pagesByUser[who], nil, "", "", 404)
		body(who, 404)
	}
	proofHTTPEnd(f, "c", code, "R1", "self")
	gone("c")
	require.Len(t, f.get("b", pathsByUser["b"])["versions"], 2)
	proofHTTPAge(f, item, 365)
	gone("a")
	gone("b")
	require.NoError(t, h.Tick(t.Context()))
	for _, actor := range actors {
		gone(actor)
	}
	var rows int
	require.NoError(t, f.p.QueryRow(t.Context(), "SELECT count(*) FROM work_items WHERE id=$1", item).Scan(&rows))
	require.Zero(t, rows)
}
