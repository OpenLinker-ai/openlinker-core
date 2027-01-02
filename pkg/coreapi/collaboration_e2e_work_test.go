package coreapi_test

import (
	"net/url"
	"strings"
	"time"
)

const (
	privateQuestion = "仓 C 在哪里复测，问题专用标签"
	privateAnswer   = "预发布环境，答复专用标签"
	privateHandover = "交由新承办人核对仓 C，交接专用标签"
	revisionReason  = "补仓 C 复测，退修专用标签"
	firstSummary    = "仓 C 缺复测"
	completeSummary = "仓 C 完成复测"
)

type offer struct {
	id           string
	confirmation operation
}

type preview struct {
	revision string
	input    obj
	version  int
}

type delivery struct {
	q, d    string
	version int
}

func (s *scenario) itemPath(suffix string) string {
	return "/items/" + url.PathEscape(s.id) + suffix
}

func (s *scenario) target(pair ...string) obj {
	target := obj{"item_id": s.id}
	if len(pair) > 0 {
		target[pair[0]] = pair[1]
	}
	return target
}

func (s *scenario) item(p person) obj {
	s.t.Helper()
	return s.read(p, s.itemPath(""))
}

func (s *scenario) firstItem(p person) obj {
	s.t.Helper()
	items := s.rows(s.read(p, "/items?view=mine"), "items")
	s.equal("one current item", len(items), 1)
	return items[0]
}

func (s *scenario) revision() string {
	s.t.Helper()
	return s.string(s.item(s.a), "revision")
}

func (s *scenario) work() obj {
	s.t.Helper()
	return s.read(s.b, s.itemPath("/work"))
}

func (s *scenario) action(p person, kind string) obj {
	s.t.Helper()
	result := s.read(p, "/actions")
	s.absent(result, "notice_unread")
	for _, group := range s.rows(result, "items") {
		if group["item_id"] != s.id {
			continue
		}
		for _, row := range s.rows(group, "actions") {
			if row["kind"] == kind {
				s.match(s.object(row, "subject_ref"), obj{"item_id": s.id})
				s.string(row, "action_id")
				s.calls[len(s.calls)-1]["next_action"] = kind
				return row
			}
		}
	}
	s.t.Fatalf("no %s action for %s with notices off", kind, p.alias)
	return nil
}

func (s *scenario) noActions(p person) {
	s.t.Helper()
	data := s.read(p, "/actions")
	s.match(data, obj{"items": []any{}, "visible_groups": 0, "visible_actions": 0, "unresolved_groups": 0})
	s.absent(data, "notice_unread")
	s.calls[len(s.calls)-1]["next_action"] = "none"
}

func (s *scenario) createTicket() operation {
	s.t.Helper()
	due := time.Now().In(time.FixedZone("SGT", 8*3600)).AddDate(0, 0, 7).Format("2006-01-02") + "T17:00:00+08:00"
	return s.issue(s.a, "item.create", obj{}, "", obj{
		"create_id": nil,
		"draft": obj{"title": "三仓巡检", "criteria": []obj{{"text": "覆盖三个仓"}, {"text": "失败项附复测结论"}},
			"due_at": due, "due_zone": "Asia/Singapore", "external_ref": "OPS-184"},
	})
}

func (s *scenario) useCreated(result obj) {
	s.t.Helper()
	s.match(result, obj{"outcome": "created", "revision": "J1"})
	s.id = s.string(result, "item_id")
	item := s.item(s.a)
	s.match(item, obj{"state": "draft", "revision": "J1", "item_id": s.id})
	s.code = s.string(item, "item_code")
	s.briefRef = s.string(item, "brief_ref")
	terms := s.rows(item, "terms")
	s.equal("only owner on draft", len(terms), 1)
	s.match(terms[0], obj{"slot": "O", "mine": true, "term_version": 1})
	s.terms = map[string]string{"O": s.string(terms[0], "term_id")}
	s.aliases = map[string]string{"O": s.string(terms[0], "person_ref")}
}

func (s *scenario) publish(mode, policy, initial string) {
	s.t.Helper()
	s.useCreated(s.execute(s.createTicket()))
	result := s.act(s.a, "item.publish", s.target(), "J1", obj{
		"owner_term": s.terms["O"], "mode": mode, "policy": policy, "initial_reviewer": initial, "brief_ref": s.briefRef, "extensions": obj{},
	})
	state := "open"
	if mode == "self" {
		state = "working"
	}
	s.match(result, obj{"revision": "J2", "state": state, "brief_ref": s.briefRef})
	item := s.item(s.a)
	s.match(item, obj{"mode": mode, "policy": policy, "state": state})
	criteria := s.rows(s.object(item, "brief"), "criteria")
	s.equal("frozen criteria count", len(criteria), 2)
	s.equal("K1", criteria[0]["text"], "覆盖三个仓")
	s.equal("K2", criteria[1]["text"], "失败项附复测结论")
	s.ids = []string{s.string(criteria[0], "id"), s.string(criteria[1], "id")}
	s.distinct("two frozen criteria", s.ids[0], s.ids[1])
	for _, term := range s.rows(item, "terms") {
		slot := s.string(term, "slot")
		s.terms[slot] = s.string(term, "term_id")
	}
}

func (s *scenario) inspectRoster() {
	s.t.Helper()
	detail := s.item(s.a)
	s.match(detail, obj{"state": "working", "brief_ref": s.briefRef})
	terms := s.rows(detail, "terms")
	s.equal("three occupied seats", len(terms), 3)
	for _, term := range terms {
		slot := s.string(term, "slot")
		s.match(term, obj{"term_id": s.terms[slot], "term_version": 1})
		s.aliases[slot] = s.string(term, "person_ref")
	}
	for _, pair := range [][2]string{{"O", "L"}, {"O", "R1"}, {"L", "R1"}} {
		s.distinct("slot terms", s.terms[pair[0]], s.terms[pair[1]])
	}
	s.distinct("lead and reviewer", s.aliases["L"], s.aliases["R1"])
	s.equal("owner as lead", s.aliases["O"] == s.aliases["L"], s.a.id == s.b.id)
	s.equal("owner as reviewer", s.aliases["O"] == s.aliases["R1"], s.a.id == s.c.id)
	s.match(s.work(), obj{"item_id": s.id, "lead_term": s.terms["L"], "roles_ready": true, "may_prepare": true})
}

func (s *scenario) trio() {
	s.t.Helper()
	s.a = s.register("A", 0)
	s.b = s.register("B", 1)
	s.c = s.register("C", 0)
	s.publish("request", "independent", "pending")
	s.assign(s.b, "L", "", "")
	s.assign(s.c, "R1", "", "")
	s.inspectRoster()
}

func (s *scenario) verify(actor person, slot, incumbent, handover string) offer {
	s.t.Helper()
	reason := "initial"
	var original any
	if incumbent != "" {
		reason = "handoff"
		original = obj{"term_id": incumbent, "term_version": 1}
	} else if s.terms[slot] != "" {
		reason = "vacancy"
	}
	body := obj{"owner_term": s.terms["O"], "slot": slot, "incumbent": original, "reason_code": reason, "replace": nil}
	if handover != "" {
		body["handover"] = handover
	}
	issue := s.issue(s.a, "offer.issue", s.target(), s.revision(), body)
	issued := s.execute(issue)
	id := s.string(issued, "offer_id")
	fragment := s.string(issued, "fragment")
	s.match(issued, obj{"item_id": s.id, "version": 1})
	replayed := s.replay(issue)
	s.match(replayed, obj{"offer_id": id, "version": 1})
	s.noText(replayed, fragment)
	s.unavailable(actor, s.itemPath(""))
	applied := s.act(actor, "offer.apply", obj{}, "", obj{"token": fragment})
	s.match(applied, obj{"offer_id": id, "version": 2, "stage": "applied"})
	path := "/offers/" + url.PathEscape(id)
	waiting := s.read(actor, path)
	s.match(waiting, obj{"offer_id": id, "slot": slot, "version": 2, "stage": "applied"})
	s.absent(waiting, "brief", "item_id", "terms", "handover", "fragment", "token", "effects")
	code, ref := s.string(waiting, "check_code"), s.string(waiting, "applicant_ref")
	staffing := s.read(s.a, s.itemPath("/staffing"))
	s.match(staffing, obj{"owner_term": s.terms["O"], "item_id": s.id})
	var pending obj
	for _, o := range s.rows(staffing, "offers") {
		if o["offer_id"] == id {
			pending = o
		}
	}
	s.match(pending, obj{"check_code": code, "applicant_ref": ref, "slot": slot, "version": 2, "stage": "applied"})
	target := obj{"offer_id": id}
	verified := s.act(s.a, "offer.verify", target, "F2", obj{"owner_term": s.terms["O"], "applicant_ref": ref, "slot": slot, "check_code": code})
	s.match(verified, obj{"offer_id": id, "version": 3, "stage": "verified"})
	ready := s.read(actor, path)
	s.match(ready, obj{"offer_id": id, "slot": slot, "stage": "verified", "version": 3, "brief_ref": s.briefRef})
	s.match(s.object(ready, "brief"), obj{"title": "三仓巡检"})
	s.match(s.object(ready, "effects"), obj{"slot": slot, "replacing": incumbent != ""})
	s.absent(ready, "check_code", "applicant_ref", "terms", "handover", "item_id", "fragment", "token")
	s.noText(ready, privateHandover, privateAnswer, privateQuestion, revisionReason)
	s.unavailable(actor, s.itemPath(""))
	return offer{id: id, confirmation: s.issue(actor, "offer.accept", target, "F3", obj{
		"slot": slot, "brief_ref": ready["brief_ref"], "effects_ref": s.string(ready, "effects_ref"),
	})}
}

func (s *scenario) assign(actor person, slot, incumbent, handover string) {
	s.t.Helper()
	o := s.verify(actor, slot, incumbent, handover)
	result := s.execute(o.confirmation)
	s.match(result, obj{"offer_id": o.id, "item_id": s.id, "term_version": 1})
	s.terms[slot] = s.string(result, "term_id")
}

func (s *scenario) end(actor person, slot string, byOwner bool) operation {
	s.t.Helper()
	term, reason := s.terms[slot], "leave"
	if byOwner {
		term, reason = s.terms["O"], "remove"
	}
	return s.issue(actor, "term.end", s.target("term_id", s.terms[slot]), "T1", obj{"actor_term": term, "reason_code": reason})
}

func (s *scenario) cancel() operation {
	s.t.Helper()
	return s.issue(s.a, "item.cancel", s.target(), s.revision(), obj{"owner_term": s.terms["O"], "reason_code": "no_longer_needed"})
}

func (s *scenario) blockerInput(version int) obj {
	return obj{"owner_term": s.terms["O"], "lead_term": s.terms["L"], "blocker_version": version}
}

func (s *scenario) ask() string {
	s.t.Helper()
	result := s.act(s.b, "blocker.open", s.target(), s.string(s.work(), "revision"), obj{
		"lead_term": s.terms["L"], "kind": "material", "mode": "ask_owner", "text": privateQuestion,
	})
	s.match(result, obj{"state": "open", "version": 1})
	return s.string(result, "blocker_id")
}

func (s *scenario) answer(question string) {
	s.t.Helper()
	body := s.blockerInput(1)
	body["text"] = privateAnswer
	op := s.issue(s.a, "blocker.answer", s.target("blocker_id", question), s.revision(), body)
	answer := s.execute(op)
	s.match(answer, obj{"state": "answered", "version": 2, "blocker_id": question})
	s.equal("answer receipt replay", s.replay(op), answer)
}

func (s *scenario) deliveryDraft(complete bool) obj {
	result, summary, evidence, ref := "unchecked", firstSummary, "仓 C 待复测", "TEST-1"
	if complete {
		result, summary, evidence, ref = "met", completeSummary, "仓 C 复测 18 项通过", "TEST-2"
	}
	return obj{"summary": summary, "findings": []obj{
		{"criterion_id": s.ids[0], "result": "met", "evidence": "已覆盖 A、B、C", "evidence_ref": nil},
		{"criterion_id": s.ids[1], "result": result, "evidence": evidence, "evidence_ref": ref},
	}, "source_ref": nil, "extensions": obj{}}
}

func (s *scenario) audience() []obj {
	result := []obj{}
	for _, slot := range []string{"O", "L", "R1"} {
		result = append(result, obj{"slot": slot, "term_id": s.terms[slot], "person_ref": s.aliases[slot]})
	}
	return result
}

func (s *scenario) preview(n int, complete bool) preview {
	s.t.Helper()
	work := s.work()
	draft := s.deliveryDraft(complete)
	condition := s.string(work, "revision")
	op := s.issue(s.b, "delivery.preview", s.target(), condition, obj{"lead_term": s.terms["L"], "draft": draft})
	result := s.execute(op)
	s.exact(result, "preview_id", "version", "expires_at", "confirmation", "disclosure")
	s.equal("preview number", result["version"], n)
	proof := s.object(result, "confirmation")
	s.exact(proof, "version", "brief_ref", "manifest_ref", "audience", "display_revision", "close_offers", "close_blocker", "dependencies_ref")
	s.match(proof, obj{"version": n, "brief_ref": s.briefRef, "audience": s.audience()})
	for _, key := range []string{"manifest_ref", "display_revision", "dependencies_ref"} {
		s.string(proof, key)
	}
	contents := s.object(result, "disclosure")
	s.exact(contents, "brief", "policy", "display", "summary", "findings", "source_fact", "files", "contributions")
	item := s.item(s.b)
	s.match(item, obj{"revision": condition})
	display := obj{s.aliases["O"]: "巡检" + s.a.alias, s.aliases["L"]: "巡检" + s.b.alias, s.aliases["R1"]: "巡检" + s.c.alias}
	s.match(contents, obj{
		"brief": item["brief"], "policy": item["policy"], "display": display, "summary": draft["summary"],
		"findings": draft["findings"], "source_fact": nil, "files": []any{}, "contributions": []any{},
	})
	s.noText(contents, privateHandover, privateQuestion, privateAnswer, revisionReason)
	hidden := obj{"preview_id": s.string(result, "preview_id"), "version": n, "expires_at": s.string(result, "expires_at")}
	s.equal("no disclosure in preview replay", s.replay(op), hidden)
	s.equal("no disclosure in preview receipt", s.object(s.ticket(op), "result"), hidden)
	return preview{version: n, revision: condition, input: obj{
		"lead_term": s.terms["L"], "draft": draft, "preview_id": result["preview_id"], "confirmation": proof,
	}}
}

func (s *scenario) submitOp(p preview) operation {
	s.t.Helper()
	return s.issue(s.b, "delivery.submit", s.target(), p.revision, p.input)
}

func (s *scenario) deliver(p preview) delivery {
	s.t.Helper()
	op := s.submitOp(p)
	result := s.execute(op)
	s.exact(result, "item_id", "revision", "delivery_id", "version", "review_id")
	s.match(result, obj{"item_id": s.id, "version": p.version})
	s.equal("single preview consumption", s.replay(op), result)
	x := delivery{q: s.string(result, "review_id"), d: s.string(result, "delivery_id"), version: p.version}
	s.equal("reviewer item links current request", s.item(s.c)["review_id"], x.q)
	row := s.review(s.c, x)
	draft := s.object(p.input, "draft")
	s.match(row, obj{"status": "pending", "my_term": s.terms["R1"], "audience": s.audience(),
		"summary": draft["summary"], "findings": draft["findings"], "files": []any{}, "source_fact": nil})
	s.equal("exact decision base", row["base"], obj{
		"delivery_id": x.d, "version": p.version, "brief_ref": s.briefRef,
		"manifest_ref": s.object(p.input, "confirmation")["manifest_ref"],
		"lead_term":    s.terms["L"], "reviewer_term": s.terms["R1"],
	})
	s.noText(row, privateAnswer, privateHandover, privateQuestion, revisionReason)
	return x
}

func (s *scenario) submit(n int, complete bool) delivery {
	s.t.Helper()
	return s.deliver(s.preview(n, complete))
}

func (d delivery) path(s *scenario) string {
	return s.itemPath("/reviews/" + url.PathEscape(d.q))
}

func (s *scenario) review(actor person, x delivery) obj {
	s.t.Helper()
	row := s.read(actor, x.path(s))
	s.match(row, obj{"item_id": s.id, "review_id": x.q})
	s.match(s.object(row, "base"), obj{"delivery_id": x.d, "version": x.version})
	return row
}

func (s *scenario) base(actor person, x delivery) obj {
	s.t.Helper()
	return s.object(s.review(actor, x), "base")
}

func (s *scenario) voidReview(actor person, x delivery, reason string) {
	s.t.Helper()
	row := s.review(actor, x)
	s.match(row, obj{"status": "void", "void_reason": reason, "allowed_actions": []any{}})
	s.equal("no decision for void request", row["decision"], nil)
}

func (s *scenario) choice(outcome string) obj {
	if outcome == "accepted" {
		return obj{"outcome": outcome, "criterion_ids": s.ids, "reason": nil}
	}
	return obj{"outcome": outcome, "criterion_ids": s.ids[1:], "reason": revisionReason}
}

func (s *scenario) decision(x delivery, outcome string) operation {
	s.t.Helper()
	op := s.prepareDecision(x, outcome)
	return s.sign(op, s.send(op.issuance))
}

func (s *scenario) prepareDecision(x delivery, outcome string) operation {
	s.t.Helper()
	row := s.review(s.c, x)
	s.match(row, obj{"status": "pending", "my_term": s.terms["R1"]})
	criteria := s.rows(s.object(row, "brief"), "criteria")
	s.equal("decision criteria count", len(criteria), 2)
	ids := []string{s.string(criteria[0], "id"), s.string(criteria[1], "id")}
	s.equal("reviewer obtains full criteria", ids, s.ids)
	choice := s.choice(outcome)
	if outcome == "accepted" {
		choice["criterion_ids"] = ids
	} else {
		choice["criterion_ids"] = ids[1:]
	}
	return s.prepare(s.c, "review.decide", s.target("review_id", s.string(row, "review_id")), s.string(row, "revision"), obj{
		"base": s.object(row, "base"), "decision": choice,
	})
}

func (s *scenario) badDecision(actor person, x delivery, base, decision obj, expected ...int) {
	s.t.Helper()
	s.reject(actor, "review.decide", s.target("review_id", x.q), s.string(s.review(actor, x), "revision"), obj{"base": base, "decision": decision}, expected...)
}

func (s *scenario) decline(x delivery) {
	s.t.Helper()
	op := s.decision(x, "changes_requested")
	result := s.execute(op)
	s.match(result, obj{"item_id": s.id, "review_id": x.q, "delivery_id": x.d, "outcome": "changes_requested"})
	s.string(result, "decision_id")
	s.equal("changes receipt", s.replay(op), result)
	s.match(s.object(s.review(s.b, x), "decision"), obj{
		"outcome": "changes_requested", "actor_term": s.terms["R1"], "criterion_ids": s.ids[1:], "reason": revisionReason,
	})
}

func (s *scenario) withdraw(x delivery) operation {
	s.t.Helper()
	row := s.review(s.b, x)
	return s.issue(s.b, "review.withdraw", s.target("review_id", x.q), s.string(row, "revision"), obj{"base": s.object(row, "base")})
}

func (s *scenario) pendingSecond() delivery {
	s.t.Helper()
	s.decline(s.submit(1, false))
	second := s.submit(2, true)
	s.checkFacts("review", "changes_requested", "pending")
	return second
}

func (s *scenario) denyHistory(actor person, x delivery) {
	s.t.Helper()
	s.unavailable(actor, x.path(s))
	s.unavailable(actor, s.itemPath("/deliveries/"+x.d))
	s.unavailable(actor, s.itemPath("/deliveries/"+x.d+"/body"))
}

func (s *scenario) bodyGone(actor person, x delivery) {
	s.t.Helper()
	for _, path := range []string{x.path(s), s.itemPath("/deliveries/" + x.d + "/body")} {
		data := s.expect(s.send(actor.get(path)), 410)
		s.reason(data, "body_removed")
		s.noText(data, firstSummary, completeSummary, revisionReason)
	}
}

func (s *scenario) proof(actor person, state string, statuses ...string) string {
	s.t.Helper()
	summary := s.firstItem(actor)
	s.exact(summary, "item_code", "state", "body_removed", "proof_ref", "archived")
	s.match(summary, obj{"body_removed": true, "item_code": s.code, "state": state, "archived": false})
	path := "/proofs/" + url.PathEscape(s.string(summary, "proof_ref"))
	data := s.read(actor, path)
	s.exact(data, "item_code", "state", "closure", "closed_at", "versions", "next_cursor")
	s.match(data, obj{"item_code": s.code, "state": state, "closure": state, "next_cursor": nil})
	s.noText(data, firstSummary, completeSummary, revisionReason, "巡检", s.id, s.a.id, s.b.id, s.c.id)
	versions := s.rows(data, "versions")
	s.equal("proof version count", len(versions), len(statuses))
	for i, kind := range statuses {
		v := versions[i]
		outcome, reason, _ := strings.Cut(kind, ":")
		s.exact(v, "version", "receipt_ref", "outcome", "decision_ref", "decided_at", "void_reason", "closed_at")
		s.match(v, obj{"version": i + 1, "outcome": outcome})
		s.string(v, "receipt_ref")
		s.string(v, "closed_at")
		if outcome == "void" {
			s.match(v, obj{"void_reason": reason, "decision_ref": nil, "decided_at": nil})
		} else {
			s.match(v, obj{"void_reason": nil})
			s.string(v, "decision_ref")
			s.string(v, "decided_at")
		}
	}
	return path
}
