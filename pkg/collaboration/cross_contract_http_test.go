package collaboration_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestWorkHTTPSeparateOperationRealms(t *testing.T) {
	for _, winner := range []string{"access", "work"} {
		t.Run(winner, func(t *testing.T) {
			p := newStaffingScenario(t, "independent")
			lead := p.fill("L", "L", "", "")
			page := p.get("L", "/access/terms", 200)
			row := page["items"].([]any)[0].(reviewJSON)
			ref := row["term_ref"].(string)
			work := reviewWrite{"L", "term.end", p.path + "/terms/" + lead + "/end", "T1",
				reviewJSON{"item_id": p.item, "term_id": lead}, reviewJSON{"actor_term": lead, "reason_code": "leave"}}
			access := reviewWrite{"L", "access.end", "/access/terms/" + ref + "/end", "T1",
				reviewJSON{"term_ref": ref}, reviewJSON{"authority": "self", "reason_code": "leave"}}
			suffix := "." + uuid.NewString()
			workIntent, controlIntent := p.window["L"]+suffix, page["intent_window"].(string)+suffix
			require.NotEqual(t, workIntent, controlIntent)
			issue := func(w reviewWrite, realm, intent string, status int) reviewJSON {
				t.Helper()
				body := reviewJSON{"schema": 1, "intent_id": intent, "kind": w.kind, "target": w.target, "condition": w.condition, "input": w.input}
				return p.check(w.kind, p.exchange(0, w.who, "/collaboration"+realm+"/operations", "", "", body), status)
			}
			ordinary := issue(work, "", workIntent, 201)
			issue(access, "/access", workIntent, 410)
			control := issue(access, "/access", controlIntent, 201)
			issue(work, "", controlIntent, 410)
			issue(access, "", workIntent, 404)
			issue(work, "/access", controlIntent, 404)
			p.check("ordinary key on restricted path", p.send(0, access, ordinary), 404)
			p.check("restricted key on ordinary path", p.send(1, work, control), 404)
			for _, path := range []string{"/access/operations/" + ordinary["op_ref"].(string), "/operations/" + control["op_ref"].(string)} {
				p.get("L", path, 404)
				p.check("settle wrong realm", p.exchange(1, "L", "/collaboration"+path+"/settle", "", "", reviewJSON{}), 404)
			}
			p.count(2, "SELECT count(*) FROM work_operations WHERE user_id=$1 AND state='open'", p.user["L"])
			chosen, other, ticket, unused, prefix := work, access, ordinary, control, ""
			if winner == "access" {
				chosen, other, ticket, unused, prefix = access, work, control, ordinary, "/access"
			}
			result := p.result(chosen, ticket, p.send(0, chosen, ticket), 200, false)
			require.Equal(t, reviewJSON{"outcome": "ended"}, result)
			path := prefix + "/operations/" + ticket["op_ref"].(string)
			receipt := p.get("L", path, 200)
			for _, field := range []string{"target", "condition", "item_code", "term_ref", "term_code", "item_id", "term_id"} {
				require.NotContains(t, receipt, field)
			}
			p.get("O", path, 404)
			p.get("L", p.path, 404)
			require.Equal(t, reviewJSON{"outcome": "already_ended"}, p.result(other, unused, p.send(1, other, unused), 200, false))
			require.Equal(t, result, p.result(chosen, ticket, p.send(1, chosen, ticket), 200, true))
			p.count(1, "SELECT count(*) FROM work_terms WHERE id=$1 AND version=2 AND ended_at IS NOT NULL", lead)
			p.count(2, "SELECT count(*) FROM work_operations WHERE op_ref IN ($1,$2) AND state='committed'", ordinary["op_ref"], control["op_ref"])
			p.count(1, "SELECT count(*) FROM work_operations WHERE op_ref IN ($1,$2) AND result->>'outcome'='ended'", ordinary["op_ref"], control["op_ref"])
		})
	}
}

func TestWorkHTTPCommittedSubmissionRetainsExactBinding(t *testing.T) {
	p := newReviewProbe(t, 1)
	preview := p.preview("original inspection", nil)
	shown := p.write(preview, 201)
	w := p.submit(preview, shown)
	ticket := p.check("issue delivery", p.ticket(w), 201)
	committed := p.result(w, ticket, p.send(0, w, ticket), 201, false)
	p.exec("UPDATE work_previews SET created_at=clock_timestamp()-interval '15 minutes',expires_at=clock_timestamp()-interval '5 minutes' WHERE id=$1", shown["preview_id"])
	for _, change := range []func(*reviewWrite){
		func(v *reviewWrite) { v.condition = "J998" },
		func(v *reviewWrite) { v.input["draft"].(reviewJSON)["summary"] = "not the submitted version" },
	} {
		wrong := reviewsCopy(t, w)
		change(&wrong)
		p.check("changed after commit", p.send(1, wrong, ticket), 409)
	}
	raw, err := json.Marshal(w.input)
	require.NoError(t, err)
	req, err := http.NewRequestWithContext(t.Context(), "POST", p.api[1].URL+"/api/v1/collaboration"+w.path, bytes.NewReader(raw))
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+p.token[w.who])
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", "https://reviews.example.test")
	req.Header.Set("X-Collaboration-Schema", "2")
	req.Header.Set("Idempotency-Key", ticket["key"].(string))
	req.Header.Set("If-Match", `"`+w.condition+`"`)
	response, err := p.api[1].Client().Do(req)
	require.NoError(t, err)
	defer response.Body.Close()
	require.Equal(t, 400, response.StatusCode)
	require.Equal(t, committed, p.result(w, ticket, p.send(1, w, ticket), 200, true))
	p.count(1, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", p.item)
	p.count(1, "SELECT count(*) FROM work_reviews WHERE item_id=$1 AND status='pending'", p.item)
	p.count(1, "SELECT count(*) FROM work_operations WHERE op_ref=$1 AND state='committed'", ticket["op_ref"])
}

func TestWorkHTTPUnavailableReviewer(t *testing.T) {
	t.Run("owner-alone", func(t *testing.T) {
		p := &staffingScenario{newReviewAccounts(t, []string{"O"})}
		draft := p.create("only the owner")
		publish := reviewWrite{"O", "item.publish", p.path + "/publish", "J1", reviewJSON{"item_id": p.item}, reviewJSON{
			"owner_term": p.term["O"], "brief_ref": draft["brief_ref"], "mode": "self", "policy": "independent", "initial_reviewer": "owner", "extensions": reviewJSON{}}}
		p.write(publish, 422)
		publish.input["initial_reviewer"] = "pending"
		publish.input["extensions"] = reviewJSON{"review_mode": "unanimous", "reviewer_count": 6}
		p.write(publish, 422)
		publish.input["extensions"] = reviewJSON{}
		p.write(publish, 200)
		rev := p.get("O", p.path, 200)["revision"].(string)
		p.write(reviewWrite{"O", "seat.take", p.path + "/take-review", rev, reviewJSON{"item_id": p.item},
			reviewJSON{"owner_term": p.term["O"], "slot": "R1", "reason_code": "owner_take", "close_offer": nil}}, 409)
		sent := p.write(p.offer("R1", "", ""), 201)
		p.write(reviewWrite{"O", "offer.apply", "/offers/apply", "", reviewJSON{}, reviewJSON{"token": sent["fragment"]}}, 409)
		p.count(0, "SELECT count(*) FROM work_terms WHERE item_id=$1 AND slot='R1'", p.item)
		p.count(0, "SELECT count(*) FROM work_decisions WHERE item_id=$1", p.item)
		rev = p.get("O", p.path, 200)["revision"].(string)
		p.write(reviewWrite{"O", "item.cancel", p.path + "/cancel", rev, reviewJSON{"item_id": p.item},
			reviewJSON{"owner_term": p.term["O"], "reason_code": "no_longer_needed"}}, 200)
		p.count(1, "SELECT count(*) FROM work_items WHERE id=$1 AND state='canceled' AND accepted_delivery_id IS NULL", p.item)
	})
	t.Run("all-known-leads-recused", func(t *testing.T) {
		p := newStaffingScenario(t, "independent")
		for _, previous := range []string{"L", "R1"} {
			p.fill(previous, "L", "", "")
			p.leave(previous)
		}
		p.fill("D", "L", "", "")
		invite := p.write(p.offer("R1", "", ""), 201)
		for _, who := range []string{"L", "R1", "D", "O"} {
			p.write(reviewWrite{who, "offer.apply", "/offers/apply", "", reviewJSON{}, reviewJSON{"token": invite["fragment"]}}, 409)
		}
		p.count(0, "SELECT count(*) FROM work_terms WHERE item_id=$1 AND slot='R1'", p.item)
		p.write(p.acceptAction("E", p.candidate("E", "R1", invite)), 200)
		p.count(1, "SELECT count(*) FROM work_terms WHERE item_id=$1 AND slot='R1' AND user_id=$2 AND ended_at IS NULL", p.item, p.user["E"])
		require.Equal(t, true, p.get("D", p.path+"/work", 200)["roles_ready"])
	})
}
