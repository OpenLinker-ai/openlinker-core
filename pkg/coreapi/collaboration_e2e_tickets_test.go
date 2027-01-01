package coreapi_test

import (
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"
)

type operation struct {
	request, issuance   request
	intent, ref, domain string
	status              int
}

type actionRule struct {
	method, path string
	status       int
}

var actions = map[string]actionRule{
	"seat.take":        {"POST", "/items/{item_id}/take-review", 200},
	"item.create":      {"POST", "/items", 201},
	"item.edit":        {"PATCH", "/items/{item_id}", 200},
	"item.publish":     {"POST", "/items/{item_id}/publish", 200},
	"item.cancel":      {"POST", "/items/{item_id}/cancel", 200},
	"offer.issue":      {"POST", "/items/{item_id}/offers", 201},
	"offer.apply":      {"POST", "/offers/apply", 200},
	"offer.verify":     {"POST", "/offers/{offer_id}/verify", 200},
	"offer.accept":     {"POST", "/offers/{offer_id}/accept", 200},
	"term.end":         {"POST", "/items/{item_id}/terms/{term_id}/end", 200},
	"blocker.open":     {"POST", "/items/{item_id}/blockers", 201},
	"blocker.answer":   {"POST", "/items/{item_id}/blockers/{blocker_id}/answer", 200},
	"blocker.resolve":  {"POST", "/items/{item_id}/blockers/{blocker_id}/resolve", 200},
	"delivery.preview": {"POST", "/items/{item_id}/previews", 201},
	"delivery.submit":  {"POST", "/items/{item_id}/deliveries", 201},
	"review.decide":    {"POST", "/items/{item_id}/reviews/{review_id}/decision", 200},
	"review.withdraw":  {"POST", "/items/{item_id}/reviews/{review_id}/withdraw", 200},
	"access.end":       {"POST", "/access/terms/{term_ref}/end", 200},
}

func (s *scenario) prepare(actor person, kind string, target obj, condition string, input obj) operation {
	s.t.Helper()
	rule, ok := actions[kind]
	if !ok {
		s.t.Fatalf("missing public contract for %s", kind)
	}
	path := rule.path
	for key := range target {
		path = strings.ReplaceAll(path, "{"+key+"}", url.PathEscape(s.string(target, key)))
	}
	if strings.Contains(path, "{") {
		s.t.Fatalf("incomplete target for %s", kind)
	}
	var guard any
	if condition != "" {
		guard = condition
	}
	domain := ""
	if kind == "access.end" {
		domain = "/access"
	}
	s.opNumber++
	label := fmt.Sprintf("op-%02d", s.opNumber)
	intent := actor.window + "." + uuid.NewString()
	return operation{
		intent: intent, domain: domain, status: rule.status,
		issuance: request{actor: actor, method: "POST", path: domain + "/operations", action: kind, alias: label, body: obj{
			"schema": 1, "intent_id": intent, "kind": kind, "target": target, "condition": guard, "input": input,
		}},
		request: request{actor: actor, method: rule.method, path: path, action: kind, alias: label, condition: condition, body: input},
	}
}

func (s *scenario) sign(op operation, response reply) operation {
	s.t.Helper()
	data := s.expect(response, 201)
	s.match(data, obj{"intent_id": op.intent, "kind": op.request.action, "state": "open"})
	op.ref = s.string(data, "op_ref")
	op.request.key = s.string(data, "key")
	for _, key := range []string{"issued_at", "admit_until", "retain_until"} {
		if _, err := time.Parse(time.RFC3339Nano, s.string(data, key)); err != nil {
			s.t.Fatalf("invalid %s", key)
		}
	}
	if op.request.action == "item.create" {
		if op.request.body["create_id"] == nil {
			op.request.body = s.clone(op.request.body)
			op.request.body["create_id"] = s.string(data, "create_id")
		} else if id, ok := data["create_id"]; ok {
			s.equal("unchanged creation identifier", id, op.request.body["create_id"])
		}
	}
	s.absent(data, "token", "input", "fragment", "draft", "check_code")
	return op
}

func (s *scenario) issue(actor person, kind string, target obj, condition string, input obj) operation {
	s.t.Helper()
	op := s.prepare(actor, kind, target, condition, input)
	return s.sign(op, s.send(op.issuance))
}

func (op operation) lookup() string {
	return op.domain + "/operations/" + url.PathEscape(op.ref)
}

func (op operation) settle() request {
	return request{actor: op.request.actor, method: "POST", path: op.lookup() + "/settle", action: "settle", alias: op.request.alias, body: obj{}}
}

func (s *scenario) ticket(op operation) obj {
	s.t.Helper()
	req := op.request.actor.get(op.lookup()).other()
	req.alias = op.request.alias
	data := s.expect(s.send(req), 200)
	s.match(data, obj{"op_ref": op.ref, "intent_id": op.intent, "kind": op.request.action})
	s.absent(data, "input", "key", "token", "fragment", "check_code", "confirmation", "disclosure")
	s.noText(data, op.request.key, privateQuestion, privateAnswer, privateHandover, revisionReason, firstSummary, completeSummary)
	return data
}

func (s *scenario) success(op operation, r reply, status int, replayed bool) obj {
	s.t.Helper()
	response := s.expect(r, status)
	s.exact(response, "schema", "op_ref", "kind", "state", "replayed", "result")
	s.match(response, obj{"schema": 1, "op_ref": op.ref, "kind": op.request.action, "state": "committed", "replayed": replayed})
	result := s.object(response, "result")
	for key, value := range s.object(op.issuance.body, "target") {
		if returned, ok := result[key]; ok {
			s.equal("business "+key, returned, value)
		}
	}
	s.absent(result, "input", "key", "check_code", "token", "reason")
	if replayed {
		s.absent(result, "fragment", "confirmation", "disclosure")
	}
	return result
}

func (s *scenario) execute(op operation) obj {
	s.t.Helper()
	return s.success(op, s.send(op.request), op.status, false)
}

func (s *scenario) replay(op operation) obj {
	s.t.Helper()
	return s.success(op, s.send(op.request.other()), 200, true)
}

func (s *scenario) act(actor person, kind string, target obj, condition string, input obj) obj {
	s.t.Helper()
	return s.execute(s.issue(actor, kind, target, condition, input))
}

func (s *scenario) reject(actor person, kind string, target obj, condition string, input obj, status ...int) {
	s.t.Helper()
	op := s.prepare(actor, kind, target, condition, input)
	issued := s.send(op.issuance)
	if issued.status != 201 {
		s.expect(issued, status...)
		return
	}
	op = s.sign(op, issued)
	reply := s.send(op.request)
	data := s.expect(reply, status...)
	if reply.status == 409 || reply.status == 422 || reply.status == 410 {
		s.match(s.object(s.object(data, "error"), "details"), obj{"ticket_state": "rejected"})
		s.match(s.ticket(op), obj{"state": "rejected"})
		repeat := s.expect(s.send(op.request.other()), reply.status)
		s.equal("rejection replay", s.object(repeat, "error")["details"], s.object(data, "error")["details"])
	}
}

func (s *scenario) controlTicket(actor person, slot, authority string) operation {
	s.t.Helper()
	rows := s.read(actor, "/access/terms")
	actor.window = s.string(rows, "intent_window")
	var selected obj
	for _, term := range s.rows(rows, "items") {
		s.exact(term, "item_code", "term_code", "slot", "started_at", "term_ref", "term_version", "authority")
		if term["item_code"] == s.code && term["slot"] == slot {
			if selected != nil {
				s.t.Fatal("ambiguous control target")
			}
			selected = term
		}
	}
	s.match(selected, obj{"authority": authority, "term_version": 1})
	reason := "leave"
	if authority == "owner" {
		reason = "remove"
	}
	return s.issue(actor, "access.end", obj{"term_ref": s.string(selected, "term_ref")}, "T1", obj{"authority": authority, "reason_code": reason})
}

func (s *scenario) accessEnd(actor person, slot, authority string) {
	s.t.Helper()
	control := s.controlTicket(actor, slot, authority)
	s.equal("restricted exit", s.execute(control), obj{"outcome": "ended"})
	s.match(s.ticket(control), obj{"state": "committed", "result": obj{"outcome": "ended"}})
}
