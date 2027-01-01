package collaboration_test

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func checkWriteOrders(t *testing.T, left, right string, exercise func(*testing.T, int) int) {
	t.Helper()
	count := 1
	switch os.Getenv("COLLABORATION_ORDER_STRESS") {
	case "1":
		count = 100
	case "", "0":
	default:
		t.Fatal("COLLABORATION_ORDER_STRESS must be 0 or 1")
	}
	for first, name := range []string{left, right} {
		t.Run(name+"_first", func(t *testing.T) {
			require.Equal(t, first, exercise(t, first))
		})
	}
	var wins [2]int
	for n := 1; n <= count; n++ {
		if !t.Run(fmt.Sprintf("free_%03d", n), func(t *testing.T) {
			wins[exercise(t, -1)]++
		}) {
			break
		}
	}
	t.Logf("unordered wins %s=%d %s=%d", left, wins[0], right, wins[1])
}

func competeForItem(t *testing.T, pool *pgxpool.Pool, item string, first int, send func(int) reviewResponse) [2]reviewResponse {
	t.Helper()
	ctx := t.Context()
	observer, err := pgxpool.NewWithConfig(ctx, pool.Config())
	require.NoError(t, err)
	defer observer.Close()
	lock, err := observer.Begin(ctx)
	require.NoError(t, err)
	var group sync.WaitGroup
	defer func() {
		_ = lock.Rollback(context.Background())
		group.Wait()
	}()
	var blocker int32
	require.NoError(t, lock.QueryRow(ctx, "SELECT pg_backend_pid() FROM work_items WHERE id=$1 FOR UPDATE", item).Scan(&blocker))
	waitFor := func(n int) {
		t.Helper()
		require.Eventually(t, func() bool {
			var count int
			err := observer.QueryRow(ctx, `WITH RECURSIVE waiting(pid) AS (
				SELECT $1::integer UNION SELECT a.pid FROM pg_stat_activity a
				JOIN waiting w ON w.pid=ANY(pg_blocking_pids(a.pid))
				WHERE a.datname=current_database() AND a.pid<>pg_backend_pid())
				SELECT count(*)-1 FROM waiting`, blocker).Scan(&count)
			return err == nil && count == n
		}, 5*time.Second, 5*time.Millisecond, "expected %d blocked PostgreSQL writes", n)
	}
	var replies [2]reviewResponse
	if first < 0 {
		start := make(chan struct{})
		var ready sync.WaitGroup
		ready.Add(len(replies))
		for i := range replies {
			group.Go(func() {
				ready.Done()
				<-start
				replies[i] = send(i)
			})
		}
		ready.Wait()
		close(start)
	} else {
		group.Go(func() { replies[first] = send(first) })
		waitFor(1)
		group.Go(func() { replies[1-first] = send(1 - first) })
	}
	waitFor(2)
	require.NoError(t, lock.Rollback(ctx))
	group.Wait()
	return replies
}

func (p *reviewProbe) ordered(first int, a, b reviewWrite) ([2]reviewResponse, [2]reviewJSON) {
	p.t.Helper()
	actions := [2]reviewWrite{a, b}
	tickets := [2]reviewJSON{p.check(a.kind, p.ticket(a), 201), p.check(b.kind, p.ticket(b), 201)}
	return competeForItem(p.t, p.pool, p.item, first, func(i int) reviewResponse {
		return p.send(i, actions[i], tickets[i])
	}), tickets
}

func TestReviewsHTTPCompetingReturns(t *testing.T) {
	checkWriteOrders(t, "R2", "R3", func(t *testing.T, first int) int {
		p := newReviewProbe(t, 3)
		sent := p.deliver("三席会签", nil)
		p.write(p.answer("R1", sent, ""), 200)
		return p.returnOrder(first, sent, p.answer("R3", sent, "缺仓 C"))
	})
}

func TestReviewsHTTPReturnWithdrawalOrders(t *testing.T) {
	checkWriteOrders(t, "return", "withdraw", func(t *testing.T, first int) int {
		p := newReviewProbe(t, 2)
		sent := p.deliver("退修和撤回", nil)
		p.write(p.answer("R1", sent, ""), 200)
		return p.returnOrder(first, sent, p.withdraw(sent))
	})
}

func (p *reviewProbe) returnOrder(first int, sent reviewJSON, other reviewWrite) int {
	p.t.Helper()
	actions := [2]reviewWrite{p.answer("R2", sent, "缺仓 B"), other}
	replies, tickets := p.ordered(first, actions[0], actions[1])
	winner := 0
	if replies[1].status == 200 {
		winner = 1
	}
	w := actions[winner]
	result := p.result(w, tickets[winner], replies[winner], 200, false)
	late := p.check("late competing request", replies[1-winner], 409)
	require.Equal(p.t, "review_closed", late["error"].(reviewJSON)["details"].(reviewJSON)["reason"])
	require.Equal(p.t, result, p.result(w, tickets[winner], p.send(1-winner, w, tickets[winner]), 200, true))
	view := p.get("L", p.reviewPath(sent), 200)
	if w.kind == "round.withdraw" {
		require.Equal(p.t, "void", result["outcome"])
		require.Equal(p.t, "void", view["status"])
		require.Equal(p.t, "withdrawn", view["void_reason"])
		require.NotContains(p.t, view, "decision")
		p.count(0, "SELECT count(*) FROM round_results WHERE round_id=$1", sent["round_id"])
		p.count(1, "SELECT count(*) FROM review_votes WHERE round_id=$1", sent["round_id"])
	} else {
		require.Equal(p.t, "changes_requested", result["outcome"])
		reason := w.input["decision"].(reviewJSON)["reason"]
		require.Equal(p.t, p.term[w.who], view["decision"].(reviewJSON)["actor_term"])
		require.Equal(p.t, reason, view["decision"].(reviewJSON)["reason"])
		p.count(2, "SELECT count(*) FROM review_votes WHERE round_id=$1", sent["round_id"])
		p.decisiveVote(sent, result, w.who, reason)
	}
	return winner
}

func (p *reviewProbe) decisiveVote(sent, result reviewJSON, actor string, reason any) {
	p.t.Helper()
	p.count(1, "SELECT count(*) FROM round_results WHERE round_id=$1", sent["round_id"])
	p.count(1, `SELECT count(*) FROM round_results r JOIN review_votes v ON v.round_id=r.round_id AND v.id=r.decisive_vote
		WHERE r.round_id=$1 AND r.id=$2 AND v.id=$3 AND v.seat_term=$4 AND r.verdict=$5 AND v.outcome=r.verdict
		AND v.reason IS NOT DISTINCT FROM $6`, sent["round_id"], result["result_id"], result["vote_id"], p.term[actor], result["outcome"], reason)
}

func TestReviewsHTTPLastVoteCancellationOrders(t *testing.T) {
	checkWriteOrders(t, "vote", "cancel", func(t *testing.T, first int) int {
		p := newReviewProbe(t, 2)
		sent := p.deliver("末票和取消", nil)
		p.write(p.answer("R1", sent, ""), 200)
		revision := p.get("O", p.path, 200)["revision"].(string)
		cancel := reviewWrite{"O", "item.cancel", p.path + "/cancel", revision, reviewJSON{"item_id": p.item},
			reviewJSON{"owner_term": p.term["O"], "reason_code": "no_longer_needed"}}
		return p.lastVoteOrder(first, sent, cancel, "item_canceled")
	})
}

func TestReviewsHTTPLastVoteDepartureOrders(t *testing.T) {
	checkWriteOrders(t, "vote", "leave", func(t *testing.T, first int) int {
		p := newReviewProbe(t, 2)
		sent := p.deliver("已投者离任", nil)
		old := p.term["R1"]
		firstVote := p.answer("R1", sent, "")
		ticket := p.check("R1 ticket", p.ticket(firstVote), 201)
		p.result(firstVote, ticket, p.send(1, firstVote, ticket), 200, false)
		leave := reviewWrite{"R1", "term.end", p.path + "/terms/" + old + "/end", "T1", reviewJSON{"item_id": p.item, "term_id": old},
			reviewJSON{"actor_term": old, "reason_code": "leave"}}
		winner := p.lastVoteOrder(first, sent, leave, "reviewer_ended")
		p.get("R1", p.reviewPath(sent), 404)
		if winner == 1 {
			offer := p.verifySeat("R1", "R1", "vacancy")
			p.term["R1"] = p.write(p.acceptSeat("R1", offer), 200)["term_id"].(string)
			require.NotEqual(t, old, p.term["R1"])
			p.get("R1", p.reviewPath(sent), 404)
			p.check("retired vote replay", p.send(0, firstVote, ticket), 404)
			again := p.deliver("重邀后再交", nil)
			require.NotEqual(t, sent["round_id"], again["round_id"])
			p.count(0, "SELECT count(*) FROM review_votes WHERE round_id=$1", again["round_id"])
			require.Equal(t, "recorded", p.write(p.answer("R2", again, ""), 200)["outcome"])
			require.Equal(t, "accepted", p.write(p.answer("R1", again, ""), 200)["outcome"])
		}
		return winner
	})
}

func (p *reviewProbe) lastVoteOrder(first int, sent reviewJSON, other reviewWrite, cause string) int {
	p.t.Helper()
	vote := p.answer("R2", sent, "")
	replies, tickets := p.ordered(first, vote, other)
	view := p.get("L", p.reviewPath(sent), 200)
	if replies[0].status == 200 {
		result := p.result(vote, tickets[0], replies[0], 200, false)
		require.Equal(p.t, "accepted", result["outcome"])
		if other.kind == "term.end" {
			p.result(other, tickets[1], replies[1], 200, false)
		} else {
			p.check("cancel after acceptance", replies[1], 409)
		}
		require.Equal(p.t, "accepted", view["status"])
		require.Equal(p.t, "accepted", p.get("O", p.path, 200)["state"])
		p.count(2, "SELECT count(*) FROM review_votes WHERE round_id=$1", sent["round_id"])
		p.decisiveVote(sent, result, vote.who, nil)
		return 0
	}
	p.result(other, tickets[1], replies[1], 200, false)
	p.check("late vote", replies[0], 409)
	require.Equal(p.t, "void", view["status"])
	require.Equal(p.t, cause, view["void_reason"])
	require.NotContains(p.t, view, "decision")
	p.count(0, "SELECT count(*) FROM round_results WHERE round_id=$1", sent["round_id"])
	p.count(1, "SELECT count(*) FROM review_votes WHERE round_id=$1", sent["round_id"])
	return 1
}

func (p *reviewProbe) verifySeat(who, slot, reason string) string {
	p.t.Helper()
	roster := p.get("O", p.path+"/staffing", 200)
	issued := p.write(reviewWrite{"O", "offer.issue", p.path + "/offers", roster["revision"].(string), reviewJSON{"item_id": p.item},
		reviewJSON{"owner_term": p.term["O"], "slot": slot, "incumbent": nil, "reason_code": reason, "replace": nil}}, 201)
	p.write(reviewWrite{who, "offer.apply", "/offers/apply", "", reviewJSON{}, reviewJSON{"token": issued["fragment"]}}, 200)
	id := issued["offer_id"].(string)
	path := "/offers/" + id
	candidate := p.get(who, path, 200)
	p.write(reviewWrite{"O", "offer.verify", path + "/verify", fmt.Sprint("F", candidate["version"]), reviewJSON{"offer_id": id},
		reviewJSON{"owner_term": p.term["O"], "applicant_ref": candidate["applicant_ref"], "slot": slot, "check_code": candidate["check_code"]}}, 200)
	return id
}

func (p *reviewProbe) acceptSeat(who, id string) reviewWrite {
	p.t.Helper()
	path := "/offers/" + id
	verified := p.get(who, path, 200)
	return reviewWrite{who, "offer.accept", path + "/accept", fmt.Sprint("F", verified["version"]), reviewJSON{"offer_id": id},
		reviewJSON{"slot": verified["slot"], "brief_ref": verified["brief_ref"], "effects_ref": verified["effects_ref"]}}
}

func TestReviewsHTTPCompetingSeatOffers(t *testing.T) {
	for _, slot := range []string{"R2", "L"} {
		t.Run(slot, func(t *testing.T) {
			checkWriteOrders(t, "R1", slot, func(t *testing.T, first int) int {
				p := newReviewAccounts(t, []string{"O", "candidate"})
				draft := p.create("双席邀请")
				p.write(reviewWrite{"O", "item.publish", p.path + "/publish", draft["revision"].(string), reviewJSON{"item_id": p.item},
					reviewJSON{"owner_term": p.term["O"], "brief_ref": draft["brief_ref"], "mode": "request", "policy": "independent", "initial_reviewer": "pending",
						"extensions": reviewJSON{"review_mode": "unanimous", "reviewer_count": 2, "owner_slot": nil}}}, 200)
				left := p.verifySeat("candidate", "R1", "initial")
				right := p.verifySeat("candidate", slot, "initial")
				actions := [2]reviewWrite{p.acceptSeat("candidate", left), p.acceptSeat("candidate", right)}
				replies, tickets := p.ordered(first, actions[0], actions[1])
				winner := 0
				if replies[1].status == 200 {
					winner = 1
				}
				accepted := p.result(actions[winner], tickets[winner], replies[winner], 200, false)
				p.check("second acceptance", replies[1-winner], 409)
				p.count(1, "SELECT count(*) FROM work_terms WHERE item_id=$1 AND user_id=$2", p.item, p.user["candidate"])
				p.count(1, "SELECT count(*) FROM work_terms WHERE id=$1 AND slot=$2 AND ended_at IS NULL", accepted["term_id"], actions[winner].input["slot"])
				p.count(1, "SELECT count(*) FROM work_offers WHERE id=$1 AND accepted_term=$2 AND stage='accepted'", actions[winner].target["offer_id"], accepted["term_id"])
				p.count(1, "SELECT count(*) FROM work_offers WHERE id=$1 AND stage='role_conflict' AND closed_at IS NOT NULL AND accepted_term IS NULL", actions[1-winner].target["offer_id"])
				return winner
			})
		})
	}
}

func TestReviewsHTTPSingleDecisionStaysSingle(t *testing.T) {
	p := newReviewProbe(t, 1)
	p.exec("UPDATE work_mode SET extensions='{}' WHERE singleton")
	sent := p.deliver("启用会签前已完成单签", nil)
	decision := p.write(p.answer("R1", sent, ""), 200)
	require.NotEmpty(t, decision["decision_id"])
	p.exec(`UPDATE work_mode SET extensions='{"consensus":"on"}' WHERE singleton`)
	view := p.get("R1", p.reviewPath(sent), 200)
	require.Equal(t, "accepted", view["status"])
	require.NotContains(t, view, "round_id")
	p.get("R1", p.path+"/rounds/"+sent["review_id"].(string), 404)
	p.count(1, "SELECT count(*) FROM work_decisions WHERE id=$1 AND review_id=$2 AND outcome='accepted'", decision["decision_id"], sent["review_id"])
	p.count(0, "SELECT count(*) FROM review_rounds WHERE item_id=$1", p.item)
	p.count(0, "SELECT count(*) FROM review_votes WHERE seat_term=$1", p.term["R1"])
}
