package collaboration_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWorkHTTPCloseSetUsesExactLiveReferences(t *testing.T) {
	p, _ := newCorrectionScenario(t)
	other, _ := newCorrectionScenario(t)
	path, _ := p.answeredBlocker()
	p.write(p.offer("L", p.term["L"], "仅供承办交接"), 201)
	p.write(p.offer("R1", p.term["R1"], ""), 201)
	other.write(other.offer("R1", other.term["R1"], ""), 201)
	outside := other.write(other.preview("另一项的真实邀请", nil), 201)["confirmation"].(reviewJSON)["close_offers"].([]any)[0].(reviewJSON)
	preview := p.preview("预览校验", nil)
	shown := p.write(preview, 201)
	exact := p.submit(preview, shown)
	offers := shown["confirmation"].(reviewJSON)["close_offers"].([]any)
	require.Len(t, offers, 2)
	own := offers[1].(reviewJSON)
	require.Equal(t, outside["slot"], own["slot"])
	require.Equal(t, outside["version"], own["version"])
	require.NotEqual(t, outside["closure_ref"], own["closure_ref"])
	for _, change := range []func(reviewJSON){
		func(c reviewJSON) { c["close_offers"] = offers[:1] },
		func(c reviewJSON) { c["close_offers"] = []any{offers[0], offers[1], outside} },
		func(c reviewJSON) { c["close_offers"] = []any{offers[0], offers[0]} },
		func(c reviewJSON) { c["close_offers"] = []any{offers[0], outside} },
		func(c reviewJSON) { c["close_blocker"].(reviewJSON)["state"] = "open" },
	} {
		bad := reviewsCopy(t, exact)
		change(bad.input["confirmation"].(reviewJSON))
		p.write(bad, 409)
	}
	p.count(1, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", p.item)
	p.count(2, "SELECT count(*) FROM work_offers WHERE item_id=$1 AND closed_at IS NULL", p.item)
	require.Equal(t, "answered", p.get("L", path, 200)["state"])
	ticket := p.check(exact.kind, p.ticket(exact), 201)
	result := p.result(exact, ticket, p.send(0, exact, ticket), 201, false)
	require.Equal(t, result, p.result(exact, ticket, p.send(1, exact, ticket), 200, true))
	p.count(2, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", p.item)
	p.count(2, "SELECT count(*) FROM work_offers WHERE item_id=$1 AND stage='item_closed'", p.item)
	p.count(1, "SELECT count(*) FROM work_offers WHERE item_id=$1 AND closed_at IS NULL", other.item)
	require.Equal(t, "submitted", p.get("O", path, 200)["reason"])
}

func TestWorkHTTPReviewTextCodePointLimits(t *testing.T) {
	p := newReviewProbe(t, 1)
	w := p.preview(strings.Repeat("审", 4000), nil)
	first := w.input["draft"].(reviewJSON)["findings"].([]any)[0].(reviewJSON)
	first["evidence"] = strings.Repeat("🍀", 2000)
	first["evidence_ref"] = strings.Repeat("证", 128)
	for _, key := range []string{"summary", "evidence", "evidence_ref"} {
		bad := reviewsCopy(t, w)
		field := bad.input["draft"].(reviewJSON)
		if key != "summary" {
			field = field["findings"].([]any)[0].(reviewJSON)
		}
		field[key] = field[key].(string) + "界"
		p.write(bad, 422)
	}
	sent := p.write(p.submit(w, p.write(w, 201)), 201)
	p.write(p.answer("R1", sent, strings.Repeat("改", 1001)), 422)
	p.write(p.answer("R1", sent, " 　\r\n"), 422)
	p.write(p.answer("R1", sent, strings.Repeat("改", 1000)), 200)
	p.count(1, "SELECT count(*) FROM work_decisions WHERE item_id=$1", p.item)
}

func TestWorkHTTPReplayAfterDroppedResults(t *testing.T) {
	p := newStaffingScenario(t, "independent")
	p.fill("L", "L", "", "")
	p.fill("R1", "R1", "", "")
	w := p.preview("只对预览披露\r\ne\u0301", nil)
	key := p.check(w.kind, p.ticket(w), 201)
	require.Equal(t, 201, p.send(1, w, key).status)
	get := func(who string, key reviewJSON, want int) reviewJSON {
		t.Helper()
		return p.get(who, "/operations/"+key["op_ref"].(string), want)
	}
	alternate := reviewsCopy(t, w)
	alternate.input["draft"].(reviewJSON)["summary"] = "只对预览披露\né"
	minimal := p.result(alternate, key, p.send(0, alternate, key), 200, true)
	require.Equal(t, get("L", key, 200)["result"], minimal)
	require.Len(t, minimal, 3)
	require.NotContains(t, reviewsWire(t, minimal), "披露")
	alternate.input["draft"].(reviewJSON)["summary"] = "只对预览披露\né "
	p.check("different preview", p.send(0, alternate, key), 409)
	p.count(1, "SELECT count(*) FROM work_previews WHERE item_id=$1", p.item)
	sent := p.deliver("补发预览后交付", nil)
	change := p.answer("R1", sent, "验收人的退修理由")
	decision := p.check(change.kind, p.ticket(change), 201)
	require.Equal(t, 200, p.send(1, change, decision).status)
	applied := get("R1", decision, 200)
	require.NotContains(t, reviewsWire(t, applied), "验收人的退修理由")
	require.Equal(t, applied["result"], p.result(change, decision, p.send(0, change, decision), 200, true))
	variant := reviewsCopy(t, change)
	variant.input["decision"].(reviewJSON)["reason"] = "不同的理由"
	p.check("different decision", p.send(0, variant, decision), 409)
	p.count(1, "SELECT count(*) FROM work_decisions WHERE item_id=$1", p.item)
	term := p.term["R1"]
	code := p.get("R1", p.path, 200)["item_code"].(string)
	leave := reviewWrite{"R1", "term.end", p.path + "/terms/" + term + "/end", "T1", reviewJSON{"item_id": p.item, "term_id": term}, reviewJSON{"actor_term": term, "reason_code": "leave"}}
	departing := p.check(leave.kind, p.ticket(leave), 201)
	require.Equal(t, 200, p.send(0, leave, departing).status)
	receipt := get("R1", departing, 200)
	for _, key := range []string{"target", "item_code", "term_code", "condition"} {
		require.NotContains(t, receipt, key)
	}
	for _, raw := range []string{term, p.item, "验收人的退修理由"} {
		require.NotContains(t, reviewsWire(t, receipt), raw)
	}
	require.Equal(t, receipt["result"], p.result(leave, departing, p.send(1, leave, departing), 200, true))
	edited := reviewsCopy(t, leave)
	edited.input["reason_code"] = "remove"
	p.check("different termination", p.send(1, edited, departing), 409)
	get("outside", departing, 404)
	anonymous := p.get("R1", "/operations?recent=1&kind=term.end", 200)["items"].([]any)
	require.Len(t, anonymous, 1)
	require.NotContains(t, anonymous[0].(reviewJSON), "item_code")
	require.Empty(t, p.get("R1", "/operations?recent=1&kind=term.end&item_code="+code, 200)["items"])
	get("R1", decision, 404)
	p.check("lost reviewer", p.send(1, change, decision), 404)
	p.leave("L")
	get("L", key, 404)
	p.check("lost lead", p.send(1, w, key), 404)
	p.count(2, "SELECT count(*) FROM work_terms WHERE item_id=$1 AND ended_at IS NOT NULL AND version=2", p.item)
}

func TestWorkHTTPReplayAfterDroppedCreation(t *testing.T) {
	p := newReviewAccounts(t, []string{"O"})
	w := reviewWrite{"O", "item.create", "/items", "", reviewJSON{}, reviewJSON{"create_id": nil, "draft": reviewBrief("初版标题")}}
	ticket := p.check(w.kind, p.ticket(w), 201)
	require.Equal(t, 201, p.send(0, w, ticket).status)
	path := "/operations/" + ticket["op_ref"].(string)
	receipt := p.get("O", path, 200)
	require.NotContains(t, reviewsWire(t, receipt), "初版标题")
	p.get("outside", path, 404)
	item := p.result(w, ticket, p.send(1, w, ticket), 200, true)
	require.Equal(t, receipt["result"], item)
	wrong := reviewsCopy(t, w)
	wrong.input["draft"].(reviewJSON)["title"] = "另一事项"
	p.check("different draft", p.send(1, wrong, ticket), 409)
	p.count(1, "SELECT count(*) FROM work_items WHERE owner_id=$1 AND revision=1", p.user["O"])
	p.exec("UPDATE work_items SET draft_until=clock_timestamp() WHERE id=$1", item["item_id"])
	p.get("O", "/items/"+item["item_id"].(string), 410)
	p.get("O", path, 404)
	p.check("draft disappeared", p.send(0, w, ticket), 404)
}

func TestWorkHTTPAbandonedDraftReceiptIsAnonymous(t *testing.T) {
	p := newReviewAccounts(t, []string{"O"})
	code := p.create("马上放弃的草稿")["item_code"].(string)
	w := reviewWrite{"O", "item.cancel", p.path + "/cancel", "J1", reviewJSON{"item_id": p.item}, reviewJSON{"owner_term": p.term["O"], "reason_code": "abandon"}}
	ticket := p.check(w.kind, p.ticket(w), 201)
	require.Equal(t, 200, p.send(1, w, ticket).status)
	byRef := p.get("O", "/operations/"+ticket["op_ref"].(string), 200)
	require.Equal(t, reviewJSON{"outcome": "canceled"}, byRef["result"])
	require.NotContains(t, byRef, "target")
	require.NotContains(t, byRef, "condition")
	require.NotContains(t, reviewsWire(t, byRef), p.item)
	require.NotContains(t, reviewsWire(t, byRef), code)
	require.Empty(t, p.get("O", "/operations?recent=1&kind=item.cancel&item_code="+code, 200)["items"])
	require.Len(t, p.get("O", "/operations?recent=1&kind=item.cancel", 200)["items"], 1)
}

func TestWorkHTTPAnswerReceiptEndsWithOwnerAuthority(t *testing.T) {
	p, _ := newCorrectionScenario(t)
	path, ticket := p.answeredBlocker()
	ref := "/operations/" + ticket["op_ref"].(string)
	receipt := p.get("O", ref, 200)
	blocker := p.get("O", path, 200)
	w := reviewWrite{"O", "blocker.answer", path + "/answer", receipt["condition"].(string),
		reviewJSON{"item_id": p.item, "blocker_id": blocker["blocker_id"]},
		reviewJSON{"owner_term": p.term["O"], "lead_term": p.term["L"], "blocker_version": 1, "text": blocker["answer"]}}
	require.Equal(t, receipt["result"], p.result(w, ticket, p.send(0, w, ticket), 200, true))
	p.exec("UPDATE work_accounts SET pilot=false,eligible=false WHERE user_id=$1", p.user["O"])
	p.get("O", path, 404)
	p.get("O", ref, 404)
	p.check("lost owner", p.send(1, w, ticket), 404)
	p.exec("UPDATE work_accounts SET pilot=true,eligible=true WHERE user_id=$1", p.user["O"])
	p.get("O", path, 404)
	p.get("O", ref, 404)
	p.check("new generation", p.send(0, w, ticket), 404)
	p.count(1, "SELECT count(*) FROM work_operations WHERE op_ref=$1 AND state='committed'", ticket["op_ref"])
}
