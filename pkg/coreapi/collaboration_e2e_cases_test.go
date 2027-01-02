package coreapi_test

import (
	"net/url"
	"testing"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/google/uuid"
)

func TestCollaborationE2E(t *testing.T) {
	h := newHarness(t)
	checkSQL(t, collaboration.ChangeMode(t.Context(), h.pools[0], &h.config))
	h.start(t)
	for _, test := range []struct {
		name string
		run  func(*scenario)
	}{
		{"three_people", threePeople},
		{"invalid_decisions", invalidDecisions},
		{"closing_set", closingSet},
		{"ticket_binding", ticketBinding},
		{"login_switch", loginSwitch},
		{"owner_reviews", ownerReviews},
		{"owner_leads", ownerLeads},
		{"lead_handoff", leadHandoff},
		{"offer_replacement", offerReplacement},
		{"reviewer_replaced", reviewerReplaced},
		{"reviewer_disabled", reviewerDisabled},
		{"owner_frozen", ownerFrozen},
		{"proof_after_close", proofAfterClose},
		{"proof_after_cancel", proofAfterCancel},
		{"independent_access", independentAccess},
	} {
		if !t.Run(test.name, func(t *testing.T) {
			s := h.scenario(t, test.name, "sequential", 1)
			test.run(s)
		}) {
			t.FailNow()
		}
	}
	t.Run("competition", h.competition)
}

func threePeople(s *scenario) {
	s.trio()
	s.unavailable(s.c, "/notices")
	s.unavailable(s.c, "/eligible-runs")
	s.equal("initial list", s.firstItem(s.b)["item_id"], s.id)
	s.action(s.b, "prepare")
	question := s.ask()
	s.action(s.a, "answer")
	s.unavailable(s.c, s.itemPath("/blockers/"+question))
	s.answer(question)
	s.action(s.b, "check_answer")
	answer := s.read(s.b, s.itemPath("/blockers/"+question))
	s.match(answer, obj{"state": "answered", "answer": privateAnswer, "text": privateQuestion, "version": 2})
	s.act(s.b, "blocker.resolve", s.target("blocker_id", question), s.revision(), s.blockerInput(2))
	s.match(s.read(s.a, s.itemPath("/blockers/"+question)), obj{"state": "closed", "version": 3})
	first := s.submit(1, false)
	s.checkFacts("review", "pending")
	s.action(s.c, "review")
	s.decline(first)
	s.checkFacts("working", "changes_requested")
	s.noActions(s.c)
	s.b = s.login(s.b)
	s.equal("resume item from new login", s.firstItem(s.b)["item_id"], s.id)
	s.action(s.b, "revise")
	s.match(s.object(s.work(), "last_change"), obj{"review_id": first.q, "delivery_id": first.d, "version": 1, "criterion_ids": []any{s.ids[1]}, "reason": revisionReason})
	second := s.submit(2, true)
	s.checkFacts("review", "changes_requested", "pending")
	s.equal("independent reviewer discovery", s.firstItem(s.c)["item_id"], s.id)
	s.equal("review action points to Q2", s.object(s.action(s.c, "review"), "subject_ref")["review_id"], second.q)
	s.match(s.review(s.c, first), obj{"review_id": first.q, "status": "changes_requested", "allowed_actions": []any{}})
	comparison := s.read(s.c, s.itemPath("/deliveries/"+second.d+"?compare_to="+url.QueryEscape(first.d)))
	s.match(comparison, obj{"review_id": second.q, "summary": completeSummary})
	s.match(s.object(comparison, "compare_to"), obj{"review_id": first.q, "summary": firstSummary})
	decision := s.decision(second, "accepted")
	result := s.execute(decision)
	s.match(result, obj{"outcome": "accepted", "delivery_id": second.d, "review_id": second.q})
	s.equal("duplicate decision result", s.replay(decision), result)
	s.equal("recovered decision", s.object(s.ticket(decision), "result"), result)
	s.checkFacts("accepted", "changes_requested", "accepted")
	for _, actor := range []person{s.a, s.b, s.c} {
		s.noActions(actor)
		view := s.review(actor, second)
		s.match(view, obj{"status": "accepted", "allowed_actions": []any{}})
		s.match(s.object(view, "decision"), obj{"outcome": "accepted", "actor_term": s.terms["R1"], "criterion_ids": s.ids, "reason": nil})
		s.match(s.item(actor), obj{"state": "accepted", "item_code": s.code})
	}
	leave := s.end(s.c, "R1", false)
	s.equal("self exit", s.execute(leave), obj{"outcome": "ended"})
	s.equal("self exit replay", s.replay(leave), obj{"outcome": "ended"})
	s.unavailable(s.c, s.itemPath(""))
	s.unavailable(s.c, second.path(s))
	s.unavailable(s.c, decision.lookup())
	s.expect(s.send(decision.request), 404)
	s.match(s.review(s.a, second), obj{"status": "accepted"})
	s.checkFacts("accepted", "changes_requested", "accepted")
}

func invalidDecisions(s *scenario) {
	s.trio()
	s.d = s.register("D", 1)
	first := s.submit(1, false)
	s.unavailable(s.d, first.path(s))
	s.unavailable(s.d, s.itemPath("/activity"))
	s.unavailable(s.d, s.itemPath("/deliveries/"+first.d+"/body"))
	s.unavailable(s.c, s.itemPath("/work"))
	invalid := []obj{
		{"outcome": "accepted", "criterion_ids": s.ids, "reason": nil},
		{"outcome": "changes_requested", "criterion_ids": s.ids[:1], "reason": revisionReason},
		{"outcome": "changes_requested", "criterion_ids": []any{s.ids[1], s.ids[1]}, "reason": revisionReason},
		{"outcome": "changes_requested", "criterion_ids": s.ids[1:], "reason": " \t "},
	}
	for _, decision := range invalid {
		s.badDecision(s.c, first, s.base(s.c, first), decision, 422)
	}
	s.badDecision(s.b, first, s.base(s.b, first), invalid[1], 403, 404)
	s.decline(first)
	second := s.submit(2, true)
	accept := s.choice("accepted")
	for _, ids := range [][]string{s.ids[:1], {s.ids[1], s.ids[0]}, {s.ids[0], s.ids[0]}, {s.ids[0], uuid.NewString()}} {
		s.badDecision(s.c, second, s.base(s.c, second), obj{"outcome": "accepted", "criterion_ids": ids, "reason": nil}, 422)
	}
	wrong := s.base(s.c, second)
	wrong["reviewer_term"] = s.terms["L"]
	s.badDecision(s.c, second, wrong, accept, 409, 422)
	s.badDecision(s.c, second, s.base(s.c, first), accept, 409, 422)
	s.badDecision(s.c, first, s.base(s.c, first), accept, 409)
	s.badDecision(s.a, second, s.base(s.a, second), accept, 403, 404)
	s.checkFacts("review", "changes_requested", "pending")
	s.execute(s.decision(second, "accepted"))
	s.checkFacts("accepted", "changes_requested", "accepted")
}

func closingSet(s *scenario) {
	s.trio()
	s.d = s.register("D", 0)
	question := s.ask()
	s.answer(question)
	replacement := s.verify(s.d, "L", s.terms["L"], privateHandover)
	preview := s.preview(1, false)
	confirmation := s.object(preview.input, "confirmation")
	s.equal("answered blocker", confirmation["close_blocker"], obj{"id": question, "state": "answered", "version": 2})
	offers := s.rows(confirmation, "close_offers")
	s.equal("single handoff", len(offers), 1)
	s.match(offers[0], obj{"slot": "L", "version": 3})
	s.string(offers[0], "closure_ref")
	for _, change := range []func(obj){
		func(c obj) { c["close_offers"] = []any{} },
		func(c obj) { c["close_offers"] = []any{offers[0], offers[0]} },
		func(c obj) { s.rows(c, "close_offers")[0]["closure_ref"] = uuid.NewString() },
		func(c obj) { s.object(c, "close_blocker")["state"] = "open" },
		func(c obj) { c["close_blocker"] = nil },
		func(c obj) { s.rows(c, "audience")[2]["term_id"] = s.terms["L"] },
	} {
		altered := s.clone(preview.input)
		change(s.object(altered, "confirmation"))
		s.reject(s.b, "delivery.submit", s.target(), preview.revision, altered, 409, 422)
		s.checkFacts("working")
	}
	submitted := s.deliver(preview)
	s.match(s.read(s.b, s.itemPath("/blockers/"+question)), obj{"state": "closed"})
	s.match(s.read(s.d, "/offers/"+replacement.id), obj{"stage": "item_closed"})
	s.unavailable(s.d, submitted.path(s))
	s.checkFacts("review", "pending")
}

func ticketBinding(s *scenario) {
	s.a = s.register("A", 0)
	s.b = s.register("B", 1)
	create := s.createTicket()
	one := s.expect(s.send(create.issuance.other()), 200)
	s.match(one, obj{"op_ref": create.ref, "create_id": create.request.body["create_id"], "state": "open"})
	s.absent(one, "key", "draft", "token")
	wrong := create.issuance
	wrong.body = s.clone(wrong.body)
	s.object(s.object(wrong.body, "input"), "draft")["title"] = "another title"
	s.reason(s.expect(s.send(wrong), 409), "intent_conflict")
	s.unavailable(s.b, create.lookup())
	s.expect(s.send(create.request.as(s.b)), 404)
	s.match(s.ticket(create), obj{"state": "open"})
	created := s.execute(create)
	s.useCreated(created)
	s.equal("create replay", s.replay(create), created)
	s.equal("initial item count", len(s.rows(s.read(s.a, "/items?view=mine"), "items")), 1)
	draft := s.clone(s.object(create.request.body, "draft"))
	draft["title"] = "修订巡检"
	edit := s.issue(s.a, "item.edit", s.target(), s.revision(), obj{"draft": draft})
	for _, change := range []func(*request){
		func(r *request) { r.path = "/items/" + uuid.NewString() },
		func(r *request) { r.condition = "J88" },
		func(r *request) { s.object(r.body, "draft")["title"] = "修订巡检 " },
	} {
		other := edit.request
		other.body = s.clone(other.body)
		change(&other)
		s.reason(s.expect(s.send(other), 409), "key_conflict")
		s.match(s.ticket(edit), obj{"state": "open"})
		s.checkFacts("draft")
	}
	missing := edit.request
	missing.condition = ""
	s.expect(s.send(missing), 428)
	s.match(s.ticket(edit), obj{"state": "open"})
	s.execute(edit)
	s.match(s.item(s.a), obj{"revision": "J2", "title": draft["title"]})
	locate := s.issue(s.a, "item.create", obj{}, "", create.request.body)
	located := s.success(locate, s.send(locate.request), 200, false)
	s.equal("creation keeps original revision history", located, obj{"item_id": s.id, "revision": "J2", "outcome": "located"})
	changed := s.clone(create.request.body)
	changed["draft"] = draft
	s.reject(s.a, "item.create", obj{}, "", changed, 409)
	s.equal("no duplicate creation", len(s.rows(s.read(s.a, "/items?view=mine"), "items")), 1)
	s.checkFacts("draft")
}

func loginSwitch(s *scenario) {
	s.trio()
	before := s.a
	cancel := s.cancel()
	s.unavailable(s.b, cancel.lookup())
	s.expect(s.send(cancel.settle().as(s.b)), 404)
	s.match(s.ticket(cancel), obj{"state": "open"})
	s.changePassword(&s.a)
	s.expect(s.send(before.get("/capabilities")), 401)
	s.expect(s.send(before.get(cancel.lookup())), 401)
	s.expect(s.send(cancel.request), 401)
	s.a = s.login(s.a)
	cancel.request = cancel.request.as(s.a)
	s.match(s.ticket(cancel), obj{"state": "open"})
	recent := s.read(s.a, "/operations?recent=1&intent_id="+url.QueryEscape(cancel.intent))
	rows := s.rows(recent, "items")
	s.equal("exactly one matching intent", len(rows), 1)
	s.match(rows[0], obj{"kind": "item.cancel", "op_ref": cancel.ref, "state": "open"})
	s.absent(rows[0], "key", "input", "token")
	sealed := s.expect(s.send(cancel.settle()), 200)
	s.match(sealed, obj{"state": "closed_unused"})
	s.reason(s.expect(s.send(cancel.request.other()), 409), "ticket_closed")
	s.match(s.ticket(cancel), obj{"state": "closed_unused"})
	s.checkFacts("working")
	s.execute(s.cancel())
	s.checkFacts("canceled")
}

func ownerReviews(s *scenario) {
	s.a = s.register("A", 0)
	s.b = s.register("B", 1)
	s.c = s.a
	s.publish("request", "assignable", "owner")
	s.assign(s.b, "L", "", "")
	s.inspectRoster()
	s.ask()
	x := s.submit(1, true)
	s.execute(s.decision(x, "accepted"))
	s.checkFacts("accepted", "accepted")
	s.execute(s.end(s.a, "R1", false))
	s.match(s.review(s.a, x), obj{"my_term": s.terms["O"], "status": "accepted"})
	s.checkFacts("accepted", "accepted")
}

func ownerLeads(s *scenario) {
	s.a = s.register("A", 0)
	s.b = s.a
	s.c = s.register("C", 1)
	s.publish("self", "independent", "pending")
	s.assign(s.c, "R1", "", "")
	s.inspectRoster()
	s.reject(s.a, "blocker.open", s.target(), s.revision(), obj{"lead_term": s.terms["L"], "kind": "other", "mode": "ask_owner", "text": privateQuestion}, 409, 422)
	x := s.submit(1, true)
	s.badDecision(s.a, x, s.base(s.a, x), s.choice("accepted"), 403, 404)
	s.execute(s.decision(x, "accepted"))
	s.execute(s.end(s.a, "L", false))
	s.match(s.review(s.a, x), obj{"my_term": s.terms["O"], "status": "accepted"})
	s.checkFacts("accepted", "accepted")
}

func leadHandoff(s *scenario) {
	s.trio()
	s.d = s.register("D", 0)
	first := s.submit(1, false)
	s.decline(first)
	question := s.ask()
	before := s.terms["L"]
	old := s.b
	s.reject(s.a, "offer.issue", s.target(), s.revision(), obj{
		"owner_term": s.terms["O"], "slot": "L", "incumbent": before, "reason_code": "handoff", "replace": nil,
	}, 422)
	s.assign(s.d, "L", before, privateHandover)
	s.b = s.d
	s.inspectRoster()
	s.denyHistory(old, first)
	s.denyHistory(s.d, first)
	s.unavailable(s.d, s.itemPath("/blockers/"+question))
	work := s.work()
	s.match(work, obj{"last_change": nil, "blocker": nil, "handover": privateHandover})
	s.noText(work, revisionReason, privateQuestion, firstSummary)
	s.noText(s.read(s.d, s.itemPath("/activity")), revisionReason, privateQuestion, firstSummary, first.d, first.q)
	s.execute(s.end(s.d, "L", false))
	s.b = old
	s.assign(old, "L", "", "")
	s.inspectRoster()
	s.distinct("returning lead term", before, s.terms["L"])
	s.denyHistory(old, first)
	s.match(s.work(), obj{"last_change": nil, "blocker": nil, "handover": nil})
	second := s.submit(2, true)
	s.unavailable(old, s.itemPath("/deliveries/"+second.d+"?compare_to="+url.QueryEscape(first.d)))
	s.execute(s.decision(second, "accepted"))
	s.checkFacts("accepted", "changes_requested", "accepted")
}

func offerReplacement(s *scenario) {
	s.a = s.register("A", 0)
	s.b = s.register("B", 1)
	outsider := s.register("C", 1)
	s.c = s.a
	s.publish("request", "assignable", "pending")
	s.assign(s.b, "L", "", "")
	input := obj{"owner_term": s.terms["O"], "slot": "R1", "incumbent": nil, "reason_code": "initial", "replace": nil}
	first := s.act(s.a, "offer.issue", s.target(), s.revision(), input)
	replace := obj{"offer_id": s.string(first, "offer_id"), "version": 2}
	input["reason_code"] = "availability"
	input["replace"] = replace
	s.reject(s.a, "offer.issue", s.target(), s.revision(), input, 409)
	replace["version"] = 1
	next := s.act(s.a, "offer.issue", s.target(), s.revision(), input)
	s.distinct("reissued offer", s.string(first, "offer_id"), s.string(next, "offer_id"))
	s.reject(outsider, "offer.apply", obj{}, "", obj{"token": s.string(first, "fragment")}, 404, 410)
	take := obj{"owner_term": s.terms["O"], "slot": "R1", "reason_code": "owner_take", "close_offer": replace}
	s.reject(s.a, "seat.take", s.target(), s.revision(), take, 409)
	take["close_offer"] = obj{"offer_id": next["offer_id"], "version": 1}
	accepted := s.act(s.a, "seat.take", s.target(), s.revision(), take)
	s.terms["R1"] = s.string(accepted, "term_id")
	s.reject(outsider, "offer.apply", obj{}, "", obj{"token": s.string(next, "fragment")}, 404, 410)
	s.unavailable(outsider, s.itemPath(""))
	s.inspectRoster()
	s.execute(s.decision(s.submit(1, true), "accepted"))
	s.checkFacts("accepted", "accepted")
}

func reviewerReplaced(s *scenario) {
	s.trio()
	s.d = s.register("D", 0)
	first := s.submit(1, false)
	s.decline(first)
	question := s.ask()
	s.answer(question)
	old := s.c
	s.execute(s.end(old, "R1", false))
	s.match(s.work(), obj{"roles_ready": false, "may_prepare": true})
	s.reject(s.b, "delivery.preview", s.target(), s.revision(), obj{"lead_term": s.terms["L"], "draft": s.deliveryDraft(true)}, 409, 422)
	s.assign(s.d, "R1", "", "")
	s.c = s.d
	s.inspectRoster()
	s.denyHistory(old, first)
	s.denyHistory(s.d, first)
	second := s.submit(2, true)
	s.unavailable(s.d, s.itemPath("/deliveries/"+second.d+"?compare_to="+url.QueryEscape(first.d)))
	s.execute(s.decision(second, "accepted"))
	s.checkFacts("accepted", "changes_requested", "accepted")
}

func reviewerDisabled(s *scenario) {
	s.trio()
	q := s.pendingSecond()
	approve := s.decision(q, "accepted")
	s.disable(s.c)
	s.expect(s.send(approve.request), 401)
	s.expect(s.send(s.c.get(approve.lookup()).other()), 401)
	s.voidReview(s.a, q, "reviewer_ended")
	s.match(s.work(), obj{"roles_ready": false, "may_prepare": true, "last_change": nil})
	s.accessEnd(s.b, "L", "self")
	s.voidReview(s.a, q, "reviewer_ended")
	s.match(s.checkFacts("open", "changes_requested", "void:reviewer_ended"), obj{"active_terms": []string{"O"}, "frozen": false})
}

func ownerFrozen(s *scenario) {
	s.trio()
	q := s.pendingSecond()
	approve := s.decision(q, "accepted")
	s.disable(s.a)
	s.expect(s.send(s.a.get("/capabilities")), 401)
	frozen := s.item(s.b)
	s.match(frozen, obj{"frozen": true})
	s.absent(frozen, "title", "brief", "brief_ref", "review_id")
	s.expect(s.send(approve.request), 409)
	s.voidReview(s.c, q, "owner_lost")
	s.accessEnd(s.b, "L", "self")
	s.unavailable(s.b, q.path(s))
	s.voidReview(s.c, q, "owner_lost")
	s.match(s.checkFacts("open", "changes_requested", "void:owner_lost"), obj{"active_terms": []string{"R1"}, "frozen": true})
}

func independentAccess(s *scenario) {
	s.trio()
	first := s.id
	code := s.code
	firstTerm := s.terms["L"]
	s.publish("request", "independent", "pending")
	s.assign(s.b, "L", "", "")
	s.assign(s.c, "R1", "", "")
	s.inspectRoster()
	second := s.id
	secondTerm := s.terms["L"]
	s.distinct("two independent lead terms", firstTerm, secondTerm)
	previous := s.cancel()
	control := s.controlTicket(s.a, "L", "owner")
	s.expect(s.send(control.request.as(s.c)), 404)
	s.unavailable(s.a, "/operations/"+control.ref)
	s.unavailable(s.a, "/access/operations/"+previous.ref)
	s.switchMode("blocked")
	s.unavailable(s.a, "/items/"+first)
	s.unavailable(s.a, previous.lookup())
	s.unavailable(s.a, "/capabilities")
	s.expect(s.send(previous.request), 404)
	s.equal("owner precise end", s.execute(control), obj{"outcome": "ended"})
	s.match(s.ticket(control), obj{"state": "committed", "result": obj{"outcome": "ended"}})
	s.equal("control replay", s.replay(control), obj{"outcome": "ended"})
	s.equal("only first lead remains", s.activeCount(s.b, "L"), 1)
	s.id = first
	s.code = code
	s.terms["L"] = firstTerm
	s.accessEnd(s.b, "L", "self")
	s.equal("no lead after exit", s.activeCount(s.b, "L"), 0)
	s.switchMode("drain")
	s.switchMode("on")
	s.unavailable(s.b, "/items/"+first)
	s.unavailable(s.b, "/items/"+second)
	s.expect(s.send(previous.request), 409)
	s.match(s.ticket(previous), obj{"state": "closed_unused"})
	s.checkFacts("open")
	s.id = second
	s.checkFacts("open")
}

func proofAfterClose(s *scenario) {
	s.trio()
	q := s.pendingSecond()
	s.execute(s.decision(q, "accepted"))
	s.checkFacts("accepted", "changes_requested", "accepted")
	s.expireBody()
	s.c = s.login(s.c)
	s.proof(s.c, "accepted", "changes_requested", "accepted")
	s.proof(s.a, "accepted", "changes_requested", "accepted")
	s.bodyGone(s.c, q)
	s.accessEnd(s.c, "R1", "self")
	s.denyHistory(s.c, q)
	s.equal("no proof after losing last term", len(s.rows(s.read(s.c, "/items?view=mine"), "items")), 0)
	proofPath := s.proof(s.a, "accepted", "changes_requested", "accepted")
	s.expireProof()
	s.unavailable(s.a, proofPath)
	s.unavailable(s.a, q.path(s))
	s.equal("expired proof list", len(s.rows(s.read(s.a, "/items?view=mine"), "items")), 0)
}

func proofAfterCancel(s *scenario) {
	s.trio()
	q := s.pendingSecond()
	s.execute(s.withdraw(q))
	s.equal("withdrawal supersedes old request for changes", s.work()["last_change"], nil)
	s.execute(s.cancel())
	s.checkFacts("canceled", "changes_requested", "void:withdrawn")
	s.expireBody()
	s.proof(s.b, "canceled", "changes_requested", "void:withdrawn")
	s.bodyGone(s.b, q)
	s.a = s.register("E", 1)
	s.publish("request", "independent", "pending")
	s.execute(s.cancel())
	s.checkFacts("canceled")
	s.expireBody()
	s.proof(s.a, "canceled")
}
