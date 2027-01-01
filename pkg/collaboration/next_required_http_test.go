package collaboration_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func requiredAccounts(t *testing.T) *reviewProbe {
	t.Helper()
	dsn := os.Getenv("REQUIRED_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires a dedicated migrated PostgreSQL test database in REQUIRED_TEST_DATABASE_URL")
	}
	t.Setenv("REVIEWS_TEST_DATABASE_URL", dsn)
	t.Setenv("WORK_NEXT_PILOT_USERS", "*")
	t.Setenv("WORK_NEXT_FEATURES", "desk:on,tracking:on,regression:on,required_checks:on")
	return newReviewAccountsMode(t, []string{"O", "L", "R1", "R2", "R3", "R4", "R5", "D", "H", "E", "L2"}, true)
}

func (p *reviewProbe) requiredExchange(n int, who, method, path, key, condition string, input reviewJSON) reviewResponse {
	var data []byte
	var err error
	if input != nil {
		data, err = json.Marshal(input)
		if err != nil {
			panic(err)
		}
	}
	server := p.api[n]
	req, err := http.NewRequestWithContext(p.t.Context(), method, server.URL+"/api/v1/collaboration/next"+path, bytes.NewReader(data))
	if err != nil {
		panic(err)
	}
	req.Header.Set("Authorization", "Bearer "+p.token[who])
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", "https://reviews.example.test")
	req.Header.Set("X-Collaboration-Schema", "2")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	if condition != "" {
		req.Header.Set("If-Match", fmt.Sprintf("%q", condition))
	}
	res, err := server.Client().Do(req)
	if err != nil {
		return reviewResponse{body: reviewJSON{"error": "HTTP transport failed"}}
	}
	defer res.Body.Close()
	var out reviewJSON
	if json.NewDecoder(res.Body).Decode(&out) != nil {
		out = nil
	}
	return reviewResponse{status: res.StatusCode, body: out}
}

func (p *reviewProbe) requiredGet(who, path string, want int) reviewJSON {
	p.t.Helper()
	return p.check("GET next"+path, p.requiredExchange(0, who, http.MethodGet, path, "", "", nil), want)
}

func (p *reviewProbe) requiredTicket(w reviewWrite) reviewResponse {
	p.t.Helper()
	caps := p.requiredGet(w.who, "/capabilities?schema=2", 200)
	window, ok := caps["intent_window"].(string)
	if !ok {
		window = caps["intent_window"].(reviewJSON)["ref"].(string)
	}
	in := reviewJSON{"schema": 2, "intent_id": window + "." + uuid.NewString(), "kind": w.kind, "target": w.target, "condition": w.condition, "input": w.input}
	return p.requiredExchange(0, w.who, http.MethodPost, "/operations", "", "", in)
}

func (p *reviewProbe) requiredSend(n int, w reviewWrite, ticket reviewJSON) reviewResponse {
	method := http.MethodPost
	if w.kind == "required.edit" {
		method = http.MethodPatch
	}
	return p.requiredExchange(n, w.who, method, w.path, ticket["key"].(string), w.condition, w.input)
}

func (p *reviewProbe) requiredWrite(w reviewWrite, want int) reviewJSON {
	p.t.Helper()
	ticket := p.requiredTicket(w)
	if ticket.status != 201 && want >= 400 {
		return p.check(w.kind+" ticket", ticket, want)
	}
	key := p.check(w.kind+" ticket", ticket, 201)
	body := p.check(w.kind, p.requiredSend(1, w, key), want)
	if want >= 400 {
		return body
	}
	require.Equal(p.t, "committed", body["state"])
	require.Equal(p.t, key["op_ref"], body["op_ref"])
	return body["result"].(reviewJSON)
}

func (p *reviewProbe) requiredOffer(who, slot string, protected bool) reviewWrite {
	p.t.Helper()
	item := p.get("O", p.path, 200)
	var incumbent any
	reason := "initial"
	if before := b1Seat(item, slot); before != "" {
		incumbent = reviewJSON{"term_id": before, "term_version": 1}
		reason = "handoff"
	}
	issued := p.write(reviewWrite{"O", "offer.issue", p.path + "/offers", item["revision"].(string), reviewJSON{"item_id": p.item},
		reviewJSON{"owner_term": p.term["O"], "slot": slot, "incumbent": incumbent, "reason_code": reason, "replace": nil}}, 201)
	applied := p.write(reviewWrite{who, "offer.apply", "/offers/apply", "", reviewJSON{}, reviewJSON{"token": issued["fragment"]}}, 200)
	target := reviewJSON{"offer_id": applied["offer_id"]}
	path := "/offers/" + applied["offer_id"].(string)
	candidate := p.get(who, path, 200)
	p.requiredGet(who, path+"/requirements", 404)
	p.write(reviewWrite{"O", "offer.verify", path + "/verify", fmt.Sprint("F", candidate["version"]), target,
		reviewJSON{"owner_term": p.term["O"], "slot": slot, "applicant_ref": candidate["applicant_ref"], "check_code": candidate["check_code"]}}, 200)
	verified := p.get(who, path, 200)
	p.requiredGet("outside", path+"/requirements", 404)
	p.requiredGet("O", path+"/requirements", 404)
	checked := p.requiredGet(who, path+"/requirements", 200)
	require.Equal(p.t, fmt.Sprint("F", verified["version"]), checked["F"])
	require.Equal(p.t, protected, checked["required"])
	for _, secret := range []string{p.item, p.user["O"], "connection_ref", "run_ref", "token", "group_id", "cost"} {
		require.NotContains(p.t, strings.ToLower(reviewsWire(p.t, checked)), secret)
	}
	require.NotContains(p.t, verified, "required")
	return reviewWrite{who, "offer.accept", path + "/accept", checked["F"].(string), target, reviewJSON{"slot": slot, "brief_ref": verified["brief_ref"], "effects_ref": verified["effects_ref"]}}
}

func TestNextRequiredOrdinaryCompatibilityHTTP(t *testing.T) {
	p := requiredAccounts(t)
	i := p.create("ordinary control")
	pub := reviewJSON{"owner_term": p.term["O"], "brief_ref": i["brief_ref"], "policy": "independent", "mode": "request", "initial_reviewer": "pending", "extensions": reviewJSON{}}
	p.write(reviewWrite{"O", "item.publish", p.path + "/publish", i["revision"].(string), reviewJSON{"item_id": p.item}, pub}, 200)
	w := p.requiredOffer("L", "L", false)
	p.write(w, 200)
	p.invite("R1")
	plain := p.requiredGet("L", p.path+"/checks", 200)
	require.Equal(t, false, plain["protected"])
	require.Equal(t, p.get("L", p.path, 200)["revision"], plain["item_revision"])
	sent := p.deliver("ordinary review", nil)
	p.write(p.answer("R1", sent, ""), 200)
	p.count(1, "SELECT count(*) FROM work_reviews WHERE item_id=$1 AND status='accepted'", p.item)
	p.count(0, "SELECT count(*) FROM work_delivery_attestations WHERE item_id=$1", p.item)
}

func TestNextRequiredDurableProtectionPG(t *testing.T) {
	p := requiredAccounts(t)
	for _, table := range []string{"work_required_items", "work_required_previews", "work_required_eligibilities", "work_protected_assemblies", "work_delivery_attestations", "work_proof_guards", "work_proof_sources", "work_proof_losses", "work_proof_dependencies"} {
		p.count(1, "SELECT count(*) WHERE to_regclass('public.'||$1) IS NOT NULL", table)
	}
}
