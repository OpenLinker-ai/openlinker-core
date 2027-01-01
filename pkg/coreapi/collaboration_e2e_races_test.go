package coreapi_test

import (
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"
)

var competitions = []string{
	"accept_withdraw", "revise_withdraw", "accept_revise", "cancel_accept",
	"cancel_submit", "retire_accept", "remove_submit", "handoff_submit",
	"execute_settle", "execute_replay",
}

func (h *harness) competition(t *testing.T) {
	count := 10
	if raw := os.Getenv("COLLABORATION_E2E_RUNS_PER_PAIR"); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 10 {
			t.Fatal("at least ten free runs per pairing required")
		}
		count = value
	}
	for _, name := range competitions {
		if !t.Run(name, func(t *testing.T) {
			distribution := map[string]int{}
			for _, order := range []string{"left", "right", "free"} {
				n := 1
				if order == "free" {
					n = count
				}
				for run := 1; run <= n; run++ {
					if !t.Run(fmt.Sprintf("%s/%03d", order, run), func(t *testing.T) {
						s := h.scenario(t, name, order, run)
						winner := s.compete(name, order)
						if order != "free" && winner != order {
							t.Fatalf("forced %s first, got %s", order, winner)
						}
						s.report["winner"] = winner
						if order == "free" {
							distribution[winner]++
						}
					}) {
						t.FailNow()
					}
				}
			}
			t.Logf("%s unordered runs left=%d right=%d", name, distribution["left"], distribution["right"])
		}) {
			t.FailNow()
		}
	}
}

func (s *scenario) race(order string, left, right request) (reply, reply) {
	s.t.Helper()
	gates := transactionPair(order)
	done := [2]chan reply{make(chan reply, 1), make(chan reply, 1)}
	for i, req := range []request{left, right} {
		req.actor.node = i
		s.gate[i].Store(gates[i])
		defer s.gate[i].Store(nil)
		defer gates[i].open()
		go func() { done[i] <- s.send(req) }()
	}
	started := simultaneous(s.t, s.pools[0], gates)
	s.report["barrier"] = obj{"transactions": 2, "distinct_backends": 2, "db_time": started.UTC(), "order": order}
	var out [2]reply
	if order == "free" {
		gates[0].open()
		out[0], out[1] = <-done[0], <-done[1]
	} else {
		first := 0
		if order == "right" {
			first = 1
		}
		gates[first].open()
		out[first] = <-done[first]
		gates[1-first].open()
		out[1-first] = <-done[1-first]
	}
	var ended time.Time
	checkSQL(s.t, s.pools[1].QueryRow(s.t.Context(), "SELECT clock_timestamp()").Scan(&ended))
	s.report["race_end"] = ended.UTC()
	s.report["left"] = obj{"action": left.action, "intent_alias": left.alias, "actor": left.actor.alias, "http": out[0].status}
	s.report["right"] = obj{"action": right.action, "intent_alias": right.alias, "actor": right.actor.alias, "http": out[1].status}
	return out[0], out[1]
}

func (s *scenario) competingOps(name string, q delivery) (operation, operation) {
	s.t.Helper()
	switch name {
	case "accept_withdraw":
		return s.decision(q, "accepted"), s.withdraw(q)
	case "revise_withdraw":
		return s.decision(q, "changes_requested"), s.withdraw(q)
	case "accept_revise":
		return s.prepareDecision(q, "accepted"), s.prepareDecision(q, "changes_requested")
	case "cancel_accept":
		return s.cancel(), s.decision(q, "accepted")
	case "retire_accept":
		return s.end(s.c, "R1", false), s.decision(q, "accepted")
	case "cancel_submit":
		return s.cancel(), s.submitOp(s.preview(2, true))
	case "remove_submit":
		return s.end(s.a, "L", true), s.submitOp(s.preview(2, true))
	case "handoff_submit":
		s.d = s.register("D", 1)
		handoff := s.verify(s.d, "L", s.terms["L"], privateHandover)
		return handoff.confirmation, s.submitOp(s.preview(2, true))
	case "execute_settle":
		op := s.cancel()
		return op, operation{request: op.settle()}
	case "execute_replay":
		op := s.decision(q, "accepted")
		return op, op
	default:
		s.t.Fatal("unknown competition")
	}
	return operation{}, operation{}
}

func (s *scenario) decisionReservation(left, right operation, l, r reply) string {
	s.t.Helper()
	side := "left"
	if r.status == 201 {
		side = "right"
		left, right, l, r = right, left, r, l
	}
	first := s.sign(left, l)
	s.reason(s.expect(r, 409), "intent_conflict")
	var open int
	checkSQL(s.t, s.pools[1].QueryRow(s.t.Context(), `SELECT count(*) FROM work_operations
        WHERE user_id=$1 AND kind='review.decide' AND target=$2 AND state='open' AND reserved`,
		s.c.id, s.object(first.issuance.body, "target")).Scan(&open))
	s.report["open_decision_tickets"] = open
	s.equal("one reserved decision ticket", open, 1)
	s.checkFacts("review", "changes_requested", "pending")
	s.raceCommit(first, s.send(first.request))
	late := s.sign(right, s.send(right.issuance.other()))
	s.raceReject(late, s.send(late.request.other()), false)
	return side
}

func (s *scenario) raceCommit(op operation, r reply) obj {
	s.t.Helper()
	result := s.success(op, r, op.status, false)
	switch op.request.action {
	case "review.decide":
		s.match(result, obj{"outcome": s.object(op.request.body, "decision")["outcome"], "delivery_id": s.object(op.request.body, "base")["delivery_id"]})
		s.string(result, "decision_id")
	case "review.withdraw":
		s.match(result, obj{"outcome": "void"})
	case "item.cancel":
		s.match(result, obj{"outcome": "canceled"})
	case "term.end":
		s.match(result, obj{"outcome": "ended"})
	case "delivery.submit":
		s.match(result, obj{"version": 2, "item_id": s.id})
		s.string(result, "review_id")
		s.string(result, "delivery_id")
	case "offer.accept":
		s.match(result, obj{"term_version": 1, "item_id": s.id})
		s.distinct("handoff term", s.string(result, "term_id"), s.terms["L"])
	}
	s.checkTicketState(op, "committed")
	return result
}

func (s *scenario) raceReject(op operation, r reply, mayLoseAccess bool) {
	s.t.Helper()
	if mayLoseAccess && r.status == 404 {
		data := s.expect(r, 404)
		s.match(s.object(data, "error"), obj{"code": "unavailable"})
		var committed bool
		checkSQL(s.t, s.pools[0].QueryRow(s.t.Context(), "SELECT state='committed' FROM work_operations WHERE op_ref=$1", op.ref).Scan(&committed))
		s.equal("lost access cannot commit", committed, false)
		return
	}
	data := s.expect(r, 409)
	s.match(s.object(s.object(data, "error"), "details"), obj{"ticket_state": "rejected"})
	s.checkTicketState(op, "rejected")
}

func (s *scenario) compete(name, order string) string {
	s.t.Helper()
	s.trio()
	first := s.submit(1, false)
	s.decline(first)
	var second delivery
	var before obj
	switch name {
	case "cancel_submit", "remove_submit", "handoff_submit":
		s.checkFacts("working", "changes_requested")
	default:
		second = s.submit(2, true)
	}
	left, right := s.competingOps(name, second)
	if second.q == "" {
		before = s.checkFacts("working", "changes_requested")
	} else {
		before = s.checkFacts("review", "changes_requested", "pending")
	}
	requestL, requestR := left.request, right.request
	s.report["race_stage"] = "execute"
	if name == "accept_revise" {
		requestL, requestR = left.issuance, right.issuance
		s.report["race_stage"] = "issue"
	}
	l, r := s.race(order, requestL, requestR)
	winner := "left"
	state, q2 := "accepted", "accepted"
	bumps := 1
	switch name {
	case "accept_revise":
		winner = s.decisionReservation(left, right, l, r)
		if winner == "right" {
			state, q2 = "working", "changes_requested"
		}
	case "execute_replay":
		if l.data["replayed"] == true {
			winner = "right"
			l, r = r, l
		}
		result := s.raceCommit(left, l)
		s.equal("one commit and one replay", s.success(right, r, 200, true), result)
	case "execute_settle":
		sealed := s.expect(r, 200)
		s.match(sealed, obj{"op_ref": left.ref})
		if l.status == 200 {
			result := s.raceCommit(left, l)
			s.match(sealed, obj{"state": "committed", "result": result})
			state, q2 = "canceled", "void:item_canceled"
		} else {
			s.reason(s.expect(l, 409), "ticket_closed")
			s.match(sealed, obj{"state": "closed_unused"})
			s.checkTicketState(left, "closed_unused")
			winner, state, q2, bumps = "right", "review", "pending", 0
		}
		s.equal("single settlement is idempotent", s.ticket(left)["state"], sealed["state"])
	case "retire_accept", "remove_submit":
		s.raceCommit(left, l)
		if name == "retire_accept" {
			if r.status == 200 {
				s.raceCommit(right, r)
				winner, bumps = "right", 2
			} else {
				s.raceReject(right, r, true)
				state, q2 = "working", "void:reviewer_ended"
			}
			s.denyHistory(s.c, second)
			s.unavailable(s.c, s.itemPath(""))
		} else {
			state = "open"
			if r.status == 201 {
				s.raceCommit(right, r)
				winner, q2, bumps = "right", "void:lead_ended", 2
			} else {
				s.raceReject(right, r, true)
				q2 = ""
			}
			s.denyHistory(s.b, first)
			s.unavailable(s.b, s.itemPath(""))
		}
	default:
		if l.status == left.status {
			s.raceCommit(left, l)
			s.raceReject(right, r, name == "handoff_submit")
			switch name {
			case "revise_withdraw":
				state, q2 = "working", "changes_requested"
			case "cancel_accept":
				state, q2 = "canceled", "void:item_canceled"
			case "cancel_submit":
				state, q2 = "canceled", ""
			case "handoff_submit":
				state, q2 = "working", ""
				s.unavailable(s.b, s.itemPath(""))
				s.denyHistory(s.d, first)
				s.match(s.read(s.d, s.itemPath("/work")), obj{"handover": privateHandover, "last_change": nil})
			}
		} else {
			winner = "right"
			s.raceCommit(right, r)
			s.raceReject(left, l, name == "handoff_submit")
			switch name {
			case "accept_withdraw", "revise_withdraw":
				state, q2 = "working", "void:withdrawn"
			case "cancel_submit", "handoff_submit":
				state, q2 = "review", "pending"
				if name == "handoff_submit" {
					s.unavailable(s.d, s.itemPath(""))
					s.match(s.item(s.b), obj{"state": "review"})
				}
			}
		}
	}
	statuses := []string{"changes_requested"}
	if q2 != "" {
		statuses = append(statuses, q2)
	}
	after := s.checkFacts(state, statuses...)
	s.equal("revision delta", after["revision"], before["revision"].(float64)+float64(bumps))
	s.match(s.item(s.a), obj{"state": state})
	if name != "remove_submit" && !(name == "handoff_submit" && winner == "left") {
		s.match(s.item(s.b), obj{"state": state})
	}
	if name != "retire_accept" {
		s.match(s.item(s.c), obj{"state": state})
	}
	if state == "working" && q2 != "changes_requested" && q2 != "" {
		s.match(s.work(), obj{"last_change": nil})
	}
	s.report["postcondition"] = obj{"item": state, "requests": statuses, "revision_delta": bumps}
	return winner
}
