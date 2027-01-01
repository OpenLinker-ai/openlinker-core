package collaboration_test

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func newCorrectionScenario(t *testing.T) (*staffingScenario, reviewJSON) {
	t.Helper()
	p := newStaffingScenario(t, "independent")
	p.fill("L", "L", "", "")
	p.fill("R1", "R1", "", "")
	first := p.deliver("退修前的版本", nil)
	p.write(p.answer("R1", first, "只给原接收人补正"), 200)
	return p, first
}

func (p *staffingScenario) requireAction(who, slot, kind string) {
	p.t.Helper()
	var kinds []string
	for _, row := range p.get(who, "/actions", 200)["items"].([]any) {
		for _, a := range row.(reviewJSON)["actions"].([]any) {
			action := a.(reviewJSON)
			if action["slot"] == slot {
				kinds = append(kinds, action["kind"].(string))
			}
		}
	}
	require.Equal(p.t, []string{kind}, kinds)
}

func (p *staffingScenario) answeredBlocker() (string, reviewJSON) {
	p.t.Helper()
	area := p.get("L", p.path+"/work", 200)
	opened := p.write(reviewWrite{"L", "blocker.open", p.path + "/blockers", area["revision"].(string), reviewJSON{"item_id": p.item}, reviewJSON{"lead_term": p.term["L"], "kind": "material", "mode": "ask_owner", "text": "需确认的私有问题"}}, 201)
	path := p.path + "/blockers/" + opened["blocker_id"].(string)
	w := reviewWrite{"O", "blocker.answer", path + "/answer", opened["revision"].(string), reviewJSON{"item_id": p.item, "blocker_id": opened["blocker_id"]}, reviewJSON{
		"owner_term": p.term["O"], "lead_term": p.term["L"], "blocker_version": opened["version"], "text": "原任期的私有答复"}}
	ticket := p.check(w.kind, p.ticket(w), 201)
	require.Equal(p.t, 200, p.send(0, w, ticket).status)
	ref := "/operations/" + ticket["op_ref"].(string)
	receipt := p.get("O", ref, 200)
	require.NotContains(p.t, reviewsWire(p.t, receipt), "私有")
	p.get("L", ref, 404)
	p.get("outside", ref, 404)
	first := p.result(w, ticket, p.send(1, w, ticket), 200, true)
	require.Equal(p.t, receipt["result"], first)
	require.EqualValues(p.t, 2, first["version"])
	edited := reviewsCopy(p.t, w)
	edited.input["text"] = "改过的答复"
	p.check("different answer", p.send(1, edited, ticket), 409)
	p.count(1, `SELECT count(*) FROM work_blockers WHERE item_id=$1 AND version=2 AND state='answered' AND answer=$2`, p.item, w.input["text"])
	return path, ticket
}

func TestWorkHTTPCheckAnswerPrecedesRevision(t *testing.T) {
	p, first := newCorrectionScenario(t)
	p.requireAction("L", "L", "revise")
	path, _ := p.answeredBlocker()
	preview := p.preview("原接收人确认", nil)
	stale := p.submit(preview, p.write(preview, 201))
	signature := p.check(stale.kind, p.ticket(stale), 201)
	p.leave("R1")
	p.requireAction("O", "R1", "fill_seat")
	p.requireAction("L", "L", "check_answer")
	area := p.get("L", p.path+"/work", 200)
	require.Equal(t, true, area["may_prepare"])
	require.Equal(t, false, area["roles_ready"])
	require.Equal(t, []any{"R1"}, area["missing"])
	require.Equal(t, "只给原接收人补正", area["last_change"].(reviewJSON)["reason"])
	require.Equal(t, "原任期的私有答复", area["blocker"].(reviewJSON)["answer"])
	require.NotContains(t, area["allowed_actions"], "preview")
	p.write(p.preview("缺员时不可预览", nil), 409)
	p.check("submit while reviewer is gone", p.send(1, stale, signature), 409)
	p.count(1, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", p.item)
	p.fill("D", "R1", "", "")
	p.get("D", p.reviewPath(first), 404)
	p.get("D", path, 404)
	p.get("D", p.path+"/deliveries/"+first["delivery_id"].(string)+"/body", 404)
	p.requireAction("L", "L", "check_answer")
	second := p.deliver("补正后重新提交", nil)
	p.get("D", p.reviewPath(first), 404)
	detail := p.get("D", p.reviewPath(second), 200)
	require.NotContains(t, reviewsWire(t, detail), "只给原接收人补正")
	require.NotContains(t, reviewsWire(t, detail), "私有")
	require.Equal(t, "submitted", p.get("L", path, 200)["reason"])
	require.Equal(t, "accepted", p.write(p.answer("D", second, ""), 200)["outcome"])
}

func TestWorkHTTPVoidDoesNotRepeatCorrection(t *testing.T) {
	for _, reason := range []string{"withdrawn", "reviewer_ended"} {
		t.Run(reason, func(t *testing.T) {
			p, first := newCorrectionScenario(t)
			second := p.deliver("第二次交付", nil)
			if reason == "withdrawn" {
				p.write(p.withdraw(second), 200)
			} else {
				p.leave("R1")
			}
			require.Equal(t, reason, p.get("L", p.reviewPath(second), 200)["void_reason"])
			p.requireAction("L", "L", "prepare")
			require.Nil(t, p.get("L", p.path+"/work", 200)["last_change"])
			require.Contains(t, reviewsWire(t, p.get("L", p.reviewPath(first), 200)), "只给原接收人补正")
			p.count(1, `SELECT count(*) FROM work_decisions WHERE item_id=$1`, p.item)
			p.count(1, `SELECT count(*) FROM work_reviews WHERE id=$1 AND status='void'`, second["review_id"])
			if reason == "reviewer_ended" {
				p.get("R1", p.reviewPath(first), 404)
			}
		})
	}
}

func TestWorkHTTPNewLeadCannotReadPriorCorrection(t *testing.T) {
	for _, who := range []string{"L", "R1"} {
		t.Run(who, func(t *testing.T) {
			p, first := newCorrectionScenario(t)
			path, _ := p.answeredBlocker()
			prior := p.term[who]
			p.leave("L")
			if who == "R1" {
				p.leave("R1")
				p.fill("D", "R1", "", "")
			}
			require.NotEqual(t, prior, p.fill(who, "L", "", ""))
			work := p.get(who, p.path+"/work", 200)
			require.Nil(t, work["last_change"])
			require.Nil(t, work["blocker"])
			require.NotContains(t, reviewsWire(t, work), "私有")
			p.get(who, p.reviewPath(first), 404)
			p.get(who, path, 404)
			p.requireAction(who, "L", "prepare")
		})
	}
}

func TestWorkHTTPReviewerHasNoBlockerRouteThroughReview(t *testing.T) {
	p := &staffingScenario{newReviewAccounts(t, []string{"O", "L", "R1", "D"})}
	draft := p.create("兼任验收")
	p.write(reviewWrite{"O", "item.publish", p.path + "/publish", "J1", reviewJSON{"item_id": p.item}, reviewJSON{
		"owner_term": p.term["O"], "mode": "request", "policy": "assignable", "initial_reviewer": "owner", "brief_ref": draft["brief_ref"], "extensions": reviewJSON{}}}, 200)
	p.fill("L", "L", "", "")
	path, _ := p.answeredBlocker()
	require.Equal(t, "原任期的私有答复", p.get("O", path, 200)["answer"])
	sent := p.deliver("公开版", nil)
	review := p.get("O", p.reviewPath(sent), 200)
	require.NotContains(t, reviewsWire(t, review), "私有")
	require.NotContains(t, review, "blocker")
	p.write(p.answer("O", sent, ""), 200)
}
