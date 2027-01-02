package collaboration_test

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReviewsHTTPConsensusRequiresEveryOriginalSeat(t *testing.T) {
	p := newReviewProbe(t, 3)
	sent := p.deliver("全员核对", nil)
	require.NotContains(t, sent, "review_id")
	require.NotEmpty(t, sent["round_id"])
	path := p.reviewPath(sent)
	p.get("outside", path, 404)
	p.get("L", p.path+"/reviews/"+sent["round_id"].(string), 404)
	var privateQ string
	require.NoError(t, p.pool.QueryRow(t.Context(), "SELECT id FROM work_reviews WHERE delivery_id=$1", sent["delivery_id"]).Scan(&privateQ))
	p.get("R1", p.path+"/reviews/"+privateQ, 404)
	require.Nil(t, p.get("L", path, 200)["seat_version"])
	require.Nil(t, p.get("O", path, 200)["base"].(reviewJSON)["seat_term"])
	first := p.answer("R1", sent, "")
	second := p.answer("R2", sent, "")
	third := p.answer("R3", sent, "")
	unseen := p.get("R2", path, 200)
	require.Equal(t, "V1", first.condition)
	require.Equal(t, p.term["R1"], first.input["base"].(reviewJSON)["seat_term"])
	for _, key := range []string{"round_ref", "set_ref", "lead_term", "seat_term", "delivery_id", "brief_ref", "manifest_ref"} {
		swapped := reviewsCopy(t, first)
		swapped.input["base"].(reviewJSON)[key] = p.term["R2"]
		p.write(swapped, 409)
	}
	bad := reviewsCopy(t, first)
	bad.condition = "V2"
	p.write(bad, 409)
	foreign := reviewsCopy(t, first)
	foreign.who = "outside"
	p.write(foreign, 404)
	ticket := p.check(first.kind, p.ticket(first), 201)
	partial := p.result(first, ticket, p.send(1, first, ticket), 200, false)
	require.Equal(t, "recorded", partial["outcome"])
	require.Len(t, partial, 3)
	require.NotContains(t, partial, "result_id")
	require.Equal(t, unseen, p.get("R2", path, 200))
	mine := p.get("R1", path, 200)
	require.Equal(t, true, mine["voted"])
	require.Equal(t, float64(2), mine["seat_version"])
	require.Empty(t, mine["allowed_actions"])
	p.write(first, 409)
	require.Len(t, p.get("L", p.path+"/activity", 200)["items"], 1)
	p.count(0, "SELECT count(*) FROM round_results WHERE round_id=$1", sent["round_id"])
	p.count(1, "SELECT count(*) FROM work_reviews WHERE item_id=$1 AND status='pending'", p.item)
	responses := p.race(second, third)
	outcomes := map[string]int{}
	for _, response := range responses {
		result := p.check("final votes", response, 200)["result"].(reviewJSON)
		outcomes[result["outcome"].(string)]++
		require.Equal(t, sent["round_id"], result["round_id"])
		if result["outcome"] == "accepted" {
			require.NotEmpty(t, result["result_id"])
		}
	}
	require.Equal(t, map[string]int{"recorded": 1, "accepted": 1}, outcomes)
	events := p.get("L", p.path+"/activity", 200)["items"].([]any)
	require.Len(t, events, 2)
	require.Equal(t, "round.vote", events[0].(reviewJSON)["kind"])
	require.Equal(t, sent["delivery_id"], events[0].(reviewJSON)["delivery_id"])
	p.count(0, "SELECT count(*) FROM work_decisions WHERE item_id=$1", p.item)
	p.count(3, "SELECT count(*) FROM review_votes WHERE round_id=$1", sent["round_id"])
	p.count(1, `SELECT count(*) FROM round_results r JOIN review_votes v ON r.round_id=v.round_id AND r.decisive_vote=v.id
		WHERE r.round_id=$1 AND r.verdict=v.outcome AND r.verdict='accepted'`, sent["round_id"])
	require.Equal(t, partial, p.result(first, ticket, p.send(0, first, ticket), 200, true))
	final := p.get("O", path, 200)
	require.Equal(t, "accepted", final["status"])
	require.NotContains(t, reviewsWire(t, final), privateQ)
	require.NotContains(t, reviewsWire(t, final), p.user["R1"])
	p.write(p.withdraw(sent), 409)
	p.count(1, "SELECT count(*) FROM work_items WHERE id=$1 AND state='accepted' AND accepted_delivery_id=$2", p.item, sent["delivery_id"])
}

func TestReviewsHTTPConsensusFirstReturnAndWithdrawal(t *testing.T) {
	p := newReviewProbe(t, 3)
	first := p.deliver("首次", nil)
	p.write(p.answer("R2", first, ""), 200)
	answers := p.race(p.answer("R1", first, "缺仓 A"), p.answer("R3", first, "缺仓 C"))
	winner := 0
	if answers[1].status == 200 {
		winner = 1
	}
	result := p.check("first return", answers[winner], 200)["result"].(reviewJSON)
	require.Equal(t, "changes_requested", result["outcome"])
	require.NotEmpty(t, result["result_id"])
	err := p.check("late return", answers[1-winner], 409)["error"].(reviewJSON)
	require.Equal(t, "review_closed", err["details"].(reviewJSON)["reason"])
	q := p.get("L", p.reviewPath(first), 200)
	who, reason := []string{"R1", "R3"}[winner], []string{"缺仓 A", "缺仓 C"}[winner]
	require.Equal(t, p.term[who], q["decision"].(reviewJSON)["actor_term"])
	require.Equal(t, reason, q["decision"].(reviewJSON)["reason"])
	require.Equal(t, reviewJSON{"delivery_id": first["delivery_id"], "version": float64(1), "round_id": first["round_id"], "criterion_ids": []any{"K1"}, "reason": reason}, p.get("L", p.path+"/work", 200)["last_change"])
	p.count(2, "SELECT count(*) FROM review_votes WHERE round_id=$1", first["round_id"])
	second := p.deliver("补齐", nil)
	require.NotEqual(t, first["round_id"], second["round_id"])
	require.Equal(t, float64(1), p.get("R2", p.reviewPath(second), 200)["seat_version"])
	p.write(p.answer("R1", second, ""), 200)
	p.write(p.withdraw(first), 409)
	p.write(p.withdraw(second), 200)
	require.Nil(t, p.get("L", p.path+"/work", 200)["last_change"])
	closed := p.get("O", p.reviewPath(second), 200)
	require.Equal(t, "void", closed["status"])
	require.Equal(t, "withdrawn", closed["void_reason"])
	require.NotContains(t, closed, "decision")
	p.count(0, "SELECT count(*) FROM round_results WHERE round_id=$1", second["round_id"])
	p.count(1, "SELECT count(*) FROM review_votes WHERE round_id=$1", second["round_id"])
	third := p.deliver("重开", nil)
	p.write(p.answer("R3", third, ""), 200)
	last := p.answer("R2", third, "")
	p.exec("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", p.user["R3"])
	invalid := p.get("L", p.reviewPath(third), 200)
	require.Equal(t, "void", invalid["status"])
	require.Equal(t, "reviewer_ended", invalid["void_reason"])
	p.write(last, 409)
	p.count(0, "SELECT count(*) FROM round_results WHERE round_id=$1", third["round_id"])
}

func TestReviewsHTTPConsensusRaceAndDisabledMode(t *testing.T) {
	p := newReviewProbe(t, 2)
	sent := p.deliver("撤回竞争", nil)
	p.write(p.answer("R1", sent, ""), 200)
	responses := p.race(p.answer("R2", sent, "证据不足"), p.withdraw(sent))
	if responses[1].status == 200 {
		p.check("vote closed", responses[0], 409)
		p.count(0, "SELECT count(*) FROM round_results WHERE round_id=$1", sent["round_id"])
	} else {
		p.check("winner", responses[0], 200)
		p.check("withdraw closed", responses[1], 409)
		p.count(1, "SELECT count(*) FROM round_results WHERE round_id=$1 AND verdict='changes_requested'", sent["round_id"])
	}
	next := p.deliver("保持人数", nil)
	p.exec("UPDATE work_mode SET mode='drain',extensions='{\"consensus\":\"finishing\"}' WHERE singleton")
	require.Equal(t, "recorded", p.write(p.answer("R2", next, ""), 200)["outcome"])
	p.get("L", "/eligible-runs", 404)
	p.exec("UPDATE work_mode SET extensions='{}' WHERE singleton")
	require.Empty(t, p.get("R1", p.reviewPath(next), 200)["allowed_actions"])
	p.write(p.answer("R1", next, ""), 404)
	p.write(p.withdraw(next), 200)
	p.write(p.preview("禁止降级", nil), 409)
	p.count(0, "SELECT count(*) FROM work_decisions WHERE item_id=$1", p.item)
}

func TestReviewsHTTPDecisionVerifiesFrozenFacts(t *testing.T) {
	p := newReviewProbe(t, 2)
	sent := p.deliver("全员都要复核", nil)
	p.write(p.answer("R1", sent, ""), 200)
	second := p.answer("R2", sent, "")
	p.exec("UPDATE work_deliveries SET summary='意外变更' WHERE id=$1", sent["delivery_id"])
	p.write(second, 409)
	p.exec("UPDATE work_deliveries SET summary='全员都要复核' WHERE id=$1", sent["delivery_id"])
	p.exec("UPDATE round_members SET epoch=epoch+1 WHERE round_id=$1 AND slot='R1'", sent["round_id"])
	p.write(second, 409)
	p.exec("UPDATE round_members SET epoch=epoch-1 WHERE round_id=$1 AND slot='R1'", sent["round_id"])
	p.exec(`UPDATE review_votes SET criterion_ids='["K7"]' WHERE round_id=$1`, sent["round_id"])
	p.write(second, 409)
	p.count(0, "SELECT count(*) FROM round_results WHERE round_id=$1", sent["round_id"])
	p.count(1, "SELECT count(*) FROM review_votes WHERE round_id=$1", sent["round_id"])
	p.exec(`UPDATE review_votes SET criterion_ids='["K7","K1"]' WHERE round_id=$1`, sent["round_id"])
	p.write(second, 200)
	p.count(1, `SELECT count(*) FROM work_events WHERE item_id=$1 AND delivery_id=$2 AND kind='round.vote'`, p.item, sent["delivery_id"])
}

func TestReviewsHTTPFrozenHidesDisplaysButKeepsReceivedEvidence(t *testing.T) {
	p := newReviewProbe(t, 2)
	sent := p.deliver("已披露正文", nil)
	p.write(p.answer("R1", sent, ""), 200)
	last := p.answer("R2", sent, "")
	p.exec("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", p.user["O"])
	q := p.get("R2", p.reviewPath(sent), 200)
	require.Equal(t, "void", q["status"])
	require.Equal(t, "owner_lost", q["void_reason"])
	require.Equal(t, "已披露正文", q["summary"])
	require.Empty(t, q["allowed_actions"])
	require.NotContains(t, q, "decision")
	for _, name := range q["display"].(reviewJSON) {
		require.Nil(t, name)
	}
	p.write(last, 409)
	p.count(0, "SELECT count(*) FROM round_results WHERE round_id=$1", sent["round_id"])
	p.count(1, "SELECT count(*) FROM review_votes WHERE round_id=$1", sent["round_id"])
	p.exec("UPDATE users SET disabled_at=NULL WHERE id=$1", p.user["O"])
	p.get("O", p.reviewPath(sent), 404)
	q = p.get("R1", p.reviewPath(sent), 200)
	require.Equal(t, "void", q["status"])
	require.Empty(t, q["allowed_actions"])
}

func TestReviewsHTTPFiveSeatsThroughPublicationAndOffers(t *testing.T) {
	users := []string{"O", "L", "R1", "R2", "R4", "R5"}
	p := newReviewAccounts(t, users)
	draft := p.create("五人验收")
	p.write(reviewWrite{"O", "item.publish", p.path + "/publish", draft["revision"].(string), reviewJSON{"item_id": p.item},
		reviewJSON{"owner_term": p.term["O"], "brief_ref": draft["brief_ref"], "mode": "request", "policy": "assignable", "initial_reviewer": "owner",
			"extensions": reviewJSON{"review_mode": "unanimous", "reviewer_count": 5, "owner_slot": "R3"}}}, 200)
	for _, who := range users[1:] {
		if who == "R5" {
			p.write(p.preview("尚缺一席", nil), 409)
		}
		p.invite(who)
	}
	sent := p.deliver("五人核对", nil)
	a := p.get("O", p.reviewPath(sent), 200)
	members := a["audience"].([]any)
	require.Len(t, members, 7)
	require.Len(t, a["display"], 6)
	require.Equal(t, "R3", members[4].(reviewJSON)["slot"])
	require.Equal(t, members[0].(reviewJSON)["person_ref"], members[4].(reviewJSON)["person_ref"])
	require.Equal(t, members[4].(reviewJSON)["term_id"], a["base"].(reviewJSON)["seat_term"])
	other := p.get("R1", p.reviewPath(sent), 200)
	for _, who := range []string{"R2", "R4", "O", "R5"} {
		require.Equal(t, "recorded", p.write(p.answer(who, sent, ""), 200)["outcome"])
	}
	require.Equal(t, other, p.get("R1", p.reviewPath(sent), 200))
	require.Equal(t, "changes_requested", p.write(p.answer("R1", sent, "复测范围不清"), 200)["outcome"])
	again := p.deliver("五人全部复测", nil)
	for _, who := range []string{"O", "R5", "R2", "R1", "R4"} {
		vote := p.answer(who, again, "")
		require.Equal(t, "V1", vote.condition)
		want := "recorded"
		if who == "R4" {
			want = "accepted"
		}
		require.Equal(t, want, p.write(vote, 200)["outcome"])
	}
	for _, who := range users {
		require.Equal(t, "accepted", p.get(who, p.path, 200)["state"])
		current := p.get(who, p.path+"/deliveries/"+again["delivery_id"].(string)+"/body?compare_to="+sent["delivery_id"].(string), 200)
		require.Equal(t, "accepted", current["status"])
		require.Equal(t, "changes_requested", current["compare_to"].(reviewJSON)["status"])
		require.NotContains(t, current, "review_id")
	}
	p.count(0, "SELECT count(*) FROM work_decisions WHERE item_id=$1", p.item)
	p.count(10, "SELECT count(*) FROM review_votes v JOIN review_rounds r ON r.id=v.round_id WHERE r.item_id=$1", p.item)
	p.count(2, "SELECT count(*) FROM round_results v JOIN review_rounds r ON r.id=v.round_id WHERE r.item_id=$1", p.item)
}
