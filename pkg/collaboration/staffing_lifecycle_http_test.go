package collaboration_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

type staffingScenario struct {
	*reviewProbe
}

func newStaffingScenario(t *testing.T, policy string) *staffingScenario {
	t.Helper()
	p := newReviewAccounts(t, []string{"O", "L", "R1", "D", "E"})
	draft := p.create("交接验收")
	p.write(reviewWrite{"O", "item.publish", p.path + "/publish", "J1", reviewJSON{"item_id": p.item},
		reviewJSON{"owner_term": p.term["O"], "mode": "request", "policy": policy, "initial_reviewer": "pending", "brief_ref": draft["brief_ref"], "extensions": reviewJSON{}}}, 200)
	return &staffingScenario{p}
}

func (p *staffingScenario) offer(slot, incumbent, note string) reviewWrite {
	p.t.Helper()
	base := p.get("O", p.path+"/staffing", 200)
	input := reviewJSON{"owner_term": p.term["O"], "slot": slot, "incumbent": nil, "reason_code": "vacancy", "replace": nil}
	if incumbent != "" {
		input["incumbent"] = reviewJSON{"term_id": incumbent, "term_version": 1}
		input["reason_code"] = "handoff"
	}
	if note != "" {
		input["handover"] = note
	}
	return reviewWrite{"O", "offer.issue", p.path + "/offers", base["revision"].(string), reviewJSON{"item_id": p.item}, input}
}

func (p *staffingScenario) candidate(who, slot string, sent reviewJSON) reviewJSON {
	p.t.Helper()
	id := sent["offer_id"].(string)
	path := "/offers/" + id
	p.write(reviewWrite{who, "offer.apply", "/offers/apply", "", reviewJSON{}, reviewJSON{"token": sent["fragment"]}}, 200)
	pending := p.get(who, path, 200)
	for _, field := range []string{"brief", "handover", "terms", "item_id", "owner_term", "applicant_id"} {
		require.NotContains(p.t, pending, field)
	}
	check := reviewWrite{"O", "offer.verify", path + "/verify", "F2", reviewJSON{"offer_id": id}, reviewJSON{
		"owner_term": p.term["O"], "applicant_ref": pending["applicant_ref"], "slot": slot, "check_code": pending["check_code"]}}
	p.write(check, 200)
	verified := p.get(who, path, 200)
	for _, field := range []string{"handover", "terms", "item_id", "check_code", "applicant_ref"} {
		require.NotContains(p.t, verified, field)
	}
	require.NotEmpty(p.t, verified["brief"])
	require.NotContains(p.t, reviewsWire(p.t, verified), p.user["O"])
	require.NotContains(p.t, reviewsWire(p.t, verified), p.user["R1"])
	return verified
}

func (p *staffingScenario) acceptAction(who string, offer reviewJSON) reviewWrite {
	return reviewWrite{who, "offer.accept", "/offers/" + offer["offer_id"].(string) + "/accept", fmt.Sprint("F", offer["version"]),
		reviewJSON{"offer_id": offer["offer_id"]}, reviewJSON{"slot": offer["slot"], "brief_ref": offer["brief_ref"], "effects_ref": offer["effects_ref"]}}
}

func (p *staffingScenario) fill(who, slot, incumbent, note string) string {
	p.t.Helper()
	sent := p.write(p.offer(slot, incumbent, note), 201)
	accepted := p.write(p.acceptAction(who, p.candidate(who, slot, sent)), 200)
	p.term[who] = accepted["term_id"].(string)
	return p.term[who]
}

func (p *staffingScenario) leave(who string) {
	p.t.Helper()
	term := p.term[who]
	p.write(reviewWrite{who, "term.end", p.path + "/terms/" + term + "/end", "T1", reviewJSON{"item_id": p.item, "term_id": term}, reviewJSON{"actor_term": term, "reason_code": "leave"}}, 200)
}

func TestWorkHTTPStaffingSameRevisionRace(t *testing.T) {
	p := newStaffingScenario(t, "independent")
	lead, reviewer := p.offer("L", "", ""), p.offer("R1", "", "")
	require.Equal(t, lead.condition, reviewer.condition)
	results := p.race(lead, reviewer)
	require.ElementsMatch(t, []int{201, 409}, []int{results[0].status, results[1].status})
	original, other := "L", "R1"
	winner := 0
	if results[1].status == 201 {
		original, other = "R1", "L"
		winner = 1
	}
	issued := results[winner].body["result"].(reviewJSON)
	second := p.write(p.offer(other, "", ""), 201)
	p.count(2, "SELECT count(*) FROM work_offers WHERE item_id=$1 AND closed_at IS NULL", p.item)
	a := p.candidate(original, original, issued)
	b := p.candidate(other, other, second)
	one := p.get(original, "/offers/"+a["offer_id"].(string), 200)
	require.Equal(t, a["effects_ref"], one["effects_ref"])
	require.Equal(t, a["version"], one["version"])
	p.write(p.acceptAction(original, a), 200)
	two := p.get(other, "/offers/"+b["offer_id"].(string), 200)
	require.NotEqual(t, b["effects_ref"], two["effects_ref"])
	p.write(p.acceptAction(other, two), 200)
	p.count(3, "SELECT count(*) FROM work_terms WHERE item_id=$1 AND ended_at IS NULL", p.item)
}

func TestWorkHTTPStaffingReviewChangeRequiresNewEffects(t *testing.T) {
	for _, transition := range []string{"gain", "lose", "same"} {
		t.Run(transition, func(t *testing.T) {
			p := newStaffingScenario(t, "independent")
			if transition != "gain" {
				p.fill("R1", "R1", "", "")
			}
			before := p.candidate("L", "L", p.write(p.offer("L", "", ""), 201))
			switch transition {
			case "gain":
				p.fill("R1", "R1", "", "")
			case "lose":
				p.leave("R1")
			case "same":
				p.fill("D", "R1", p.term["R1"], "")
			}
			after := p.get("L", "/offers/"+before["offer_id"].(string), 200)
			require.Equal(t, transition != "lose", after["effects"].(reviewJSON)["can_submit_after"])
			if transition == "same" {
				require.Equal(t, before["effects_ref"], after["effects_ref"])
				p.write(p.acceptAction("L", before), 200)
			} else {
				require.NotEqual(t, before["effects_ref"], after["effects_ref"])
				rejection := p.write(p.acceptAction("L", before), 409)
				require.Contains(t, reviewsWire(t, rejection), "effects_changed")
				p.count(0, "SELECT count(*) FROM work_terms WHERE item_id=$1 AND slot='L'", p.item)
				p.write(p.acceptAction("L", after), 200)
			}
		})
	}
}

func TestWorkHTTPStaffingExclusiveCandidate(t *testing.T) {
	for _, seat := range []string{"L", "R1"} {
		t.Run(seat, func(t *testing.T) {
			p := newStaffingScenario(t, "independent")
			other := "R1"
			if seat == "R1" {
				other = "L"
			}
			first := p.candidate("D", seat, p.write(p.offer(seat, "", ""), 201))
			second := p.candidate("D", other, p.write(p.offer(other, "", ""), 201))
			p.write(p.acceptAction("D", first), 409)
			updated := p.get("D", "/offers/"+first["offer_id"].(string), 200)
			require.Len(t, updated["effects"].(reviewJSON)["closes_mine"], 1)
			p.write(p.acceptAction("D", updated), 200)
			remaining := p.get("D", "/offers/"+second["offer_id"].(string), 200)
			require.Equal(t, "role_conflict", remaining["stage"])
			require.NotContains(t, remaining, "brief")
			p.count(1, "SELECT count(*) FROM work_terms WHERE item_id=$1 AND user_id=$2 AND ended_at IS NULL", p.item, p.user["D"])
			p.count(0, "SELECT count(*) FROM work_offers WHERE item_id=$1 AND closed_at IS NULL", p.item)
		})
	}
}

func TestWorkHTTPHandoverRequiresSameIncumbent(t *testing.T) {
	p := newStaffingScenario(t, "independent")
	current := p.fill("L", "L", "", "")
	p.write(p.offer("L", current, "new lead only"), 409)
	p.write(p.offer("R1", "", "wrong audience"), 422)
	p.fill("R1", "R1", "", "")
	w := p.offer("L", current, "new lead only")
	other := w
	other.who = "L"
	p.write(other, 404)
	candidate := p.candidate("D", "L", p.write(w, 201))
	accept := p.acceptAction("D", candidate)
	ticket := p.check("handoff ticket", p.ticket(accept), 201)
	p.leave("L")
	p.check("incumbent already left", p.send(1, accept, ticket), 409)
	p.count(1, "SELECT count(*) FROM work_offers WHERE id=$1 AND stage='role_conflict' AND handover IS NULL", candidate["offer_id"])
	p.count(0, "SELECT count(*) FROM work_terms WHERE item_id=$1 AND slot='L' AND ended_at IS NULL", p.item)
	p.get("D", p.path+"/work", 404)
	p.fill("D", "L", "", "fresh note")
	require.Equal(t, "fresh note", p.get("D", p.path+"/work", 200)["handover"])
}

func TestWorkHTTPHandoverRemovedBeforeNewTerm(t *testing.T) {
	for _, why := range []string{"declined", "revoked", "expired", "superseded"} {
		t.Run(why, func(t *testing.T) {
			p := newStaffingScenario(t, "independent")
			p.fill("R1", "R1", "", "")
			old := p.candidate("L", "L", p.write(p.offer("L", "", "private first note"), 201))
			id := old["offer_id"].(string)
			path := "/offers/" + id
			require.Contains(t, reviewsWire(t, p.get("O", p.path+"/staffing", 200)), "private first note")
			var fresh reviewJSON
			switch why {
			case "declined":
				p.write(reviewWrite{"L", "offer.decline", path + "/decline", "F3", reviewJSON{"offer_id": id}, reviewJSON{}}, 200)
			case "revoked":
				p.write(reviewWrite{"O", "offer.revoke", path + "/revoke", "F3", reviewJSON{"offer_id": id}, reviewJSON{"owner_term": p.term["O"]}}, 200)
			case "expired":
				p.exec("UPDATE work_offers SET created_at=clock_timestamp()-interval '96 hours',expires_at=clock_timestamp()-interval '1 second' WHERE id=$1", id)
			case "superseded":
				w := p.offer("L", "", "new note only")
				w.input["replace"] = reviewJSON{"offer_id": id, "version": 3}
				fresh = p.write(w, 201)
			}
			closed := p.get("L", path, 200)
			require.Equal(t, why, closed["stage"])
			require.NotContains(t, closed, "brief")
			p.count(1, "SELECT count(*) FROM work_offers WHERE id=$1 AND handover IS NULL AND check_code IS NULL AND token_digest IS NULL", id)
			if fresh == nil {
				fresh = p.write(p.offer("L", "", "new note only"), 201)
			}
			joined := p.write(p.acceptAction("L", p.candidate("L", "L", fresh)), 200)
			p.term["L"] = joined["term_id"].(string)
			require.Equal(t, "new note only", p.get("L", p.path+"/work", 200)["handover"])
			require.NotContains(t, reviewsWire(t, p.get("O", p.path+"/staffing", 200)), "private first note")
			p.leave("L")
			p.get("L", p.path+"/work", 404)
			p.fill("L", "L", "", "")
			require.Nil(t, p.get("L", p.path+"/work", 200)["handover"])
		})
	}
}
