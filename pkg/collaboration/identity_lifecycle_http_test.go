package collaboration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/authutil"
	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/coreapi"
)

func identityPassword(p *reviewProbe, who string) string {
	p.t.Helper()
	password := uuid.NewString()
	hash, err := authutil.HashPassword(password)
	require.NoError(p.t, err)
	p.exec("UPDATE users SET password_hash=$1 WHERE id=$2", hash, p.user[who])
	return password
}

func identityLogin(p *reviewProbe, who, password string, replica int) {
	p.t.Helper()
	server := p.api[replica]
	raw := reviewsWire(p.t, reviewJSON{"email": p.user[who] + "@example.invalid", "password": password})
	req, err := http.NewRequestWithContext(p.t.Context(), http.MethodPost, server.URL+"/api/v1/auth/login", strings.NewReader(raw))
	require.NoError(p.t, err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := server.Client().Do(req)
	require.NoError(p.t, err)
	defer resp.Body.Close()
	require.Equal(p.t, 200, resp.StatusCode)
	require.Empty(p.t, resp.Header.Get("Location"))
	require.Empty(p.t, resp.Request.URL.Fragment)
	require.Empty(p.t, resp.Request.URL.RawQuery)
	var result reviewJSON
	require.NoError(p.t, json.NewDecoder(resp.Body).Decode(&result))
	require.Equal(p.t, p.user[who], result["user_id"])
	token, ok := result["jwt"].(string)
	require.True(p.t, ok && token != "")
	p.token[who] = token
}

func identityEntry(t *testing.T, page reviewJSON, list, key string, value any) reviewJSON {
	t.Helper()
	var found reviewJSON
	for _, row := range page[list].([]any) {
		m := row.(reviewJSON)
		if m[key] == value {
			require.Nil(t, found)
			found = m
		}
	}
	require.NotNil(t, found, list)
	return found
}

func TestWorkIdentityHTTPNamesAndVerification(t *testing.T) {
	s := newStaffingScenario(t, "independent")
	p := s.reviewProbe
	p.exec("UPDATE users SET display_name='同名申请人' WHERE id IN ($1,$2)", p.user["L"], p.user["R1"])
	deployment := p.get("O", "/capabilities", 200)["deployment"]
	require.NotEmpty(t, deployment)
	offered := map[string]reviewJSON{}
	pending := map[string]reviewJSON{}
	for n, who := range []string{"L", "R1"} {
		password := identityPassword(p, who)
		stable := p.get(who, "/capabilities", 200)["account_ref"]
		offered[who] = p.write(s.offer(who, "", ""), 201)
		identityLogin(p, who, password, n)
		caps := p.check("identify applicant", p.exchange(n, who, "/collaboration/capabilities", "", "", nil), 200)
		require.Equal(t, deployment, caps["deployment"])
		require.Equal(t, stable, caps["account_ref"])
		p.window[who] = caps["intent_window"].(string)
		apply := reviewWrite{who, "offer.apply", "/offers/apply", "", reviewJSON{}, reviewJSON{"token": offered[who]["fragment"]}}
		ticket := p.check("apply ticket", p.ticket(apply), 201)
		receipt := p.result(apply, ticket, p.send(n, apply, ticket), 200, false)
		require.NotContains(t, receipt, "check_code")
		require.NotContains(t, receipt, "fragment")
		id := offered[who]["offer_id"].(string)
		mine := p.check("applicant on second replica", p.exchange(1-n, who, "/collaboration/offers?view=mine", "", "", nil), 200)
		app := identityEntry(t, mine, "items", "offer_id", id)
		pending[who] = app
		require.Equal(t, "applied", app["stage"])
		require.Equal(t, who, app["slot"])
		require.Equal(t, caps["account_ref"], app["applicant_ref"])
		require.NotEqual(t, p.user[who], app["applicant_ref"])
		require.NotEmpty(t, app["check_code"])
		require.NotContains(t, app, "brief")
		owner := identityEntry(t, p.get("O", p.path+"/staffing", 200), "offers", "offer_id", id)
		for _, field := range []string{"slot", "applicant_ref", "check_code", "version", "expires_at"} {
			require.Equal(t, app[field], owner[field], field)
		}
		p.get(who, p.path, 404)
	}
	require.NotEqual(t, pending["L"]["applicant_ref"], pending["R1"]["applicant_ref"])
	for _, who := range []string{"L", "R1"} {
		other := "R1"
		if who == "R1" {
			other = "L"
		}
		app := pending[who]
		id := app["offer_id"].(string)
		path := "/offers/" + id
		p.get(other, path, 404)
		valid := reviewWrite{"O", "offer.verify", path + "/verify", fmt.Sprint("F", app["version"]), reviewJSON{"offer_id": id}, reviewJSON{
			"owner_term": p.term["O"], "slot": who, "applicant_ref": app["applicant_ref"], "check_code": app["check_code"]}}
		badCode := "00000000"
		if badCode == app["check_code"] {
			badCode = "00000001"
		}
		for _, tc := range []struct {
			field string
			bad   any
		}{
			{"applicant_ref", pending[other]["applicant_ref"]}, {"check_code", badCode}, {"slot", other},
		} {
			wrong := reviewsCopy(t, valid)
			wrong.input[tc.field] = tc.bad
			rejected := p.write(wrong, 409)
			require.Equal(t, "verification_failed", rejected["error"].(reviewJSON)["details"].(reviewJSON)["reason"])
			require.Equal(t, app, p.get(who, path, 200))
			p.count(0, "SELECT count(*) FROM work_terms WHERE item_id=$1 AND slot=$2", p.item, who)
		}
		ticket := p.check("verification ticket", p.ticket(valid), 201)
		confirmed := p.result(valid, ticket, p.send(1, valid, ticket), 200, false)
		require.Equal(t, "verified", confirmed["stage"])
		shown := p.get(who, path, 200)
		require.NotEmpty(t, shown["brief"])
		for _, v := range []reviewJSON{confirmed, shown,
			identityEntry(t, p.get(who, "/offers?view=mine", 200), "items", "offer_id", id),
			identityEntry(t, p.get("O", p.path+"/staffing", 200), "offers", "offer_id", id),
			p.get("O", "/operations/"+ticket["op_ref"].(string), 200)} {
			require.NotContains(t, v, "check_code")
			require.NotContains(t, v, "applicant_ref")
			require.NotContains(t, v, "fragment")
		}
		p.count(1, "SELECT count(*) FROM work_offers WHERE id=$1 AND stage='verified' AND check_code IS NULL AND token_digest IS NULL", id)
	}
	for _, who := range []string{"L", "R1"} {
		path := "/offers/" + offered[who]["offer_id"].(string)
		p.write(s.acceptAction(who, p.get(who, path, 200)), 200)
		p.count(1, "SELECT count(*) FROM work_terms WHERE item_id=$1 AND user_id=$2 AND slot=$3 AND ended_at IS NULL", p.item, p.user[who], who)
	}
	t.Log("Y09-a same_name=2 cross_replica=2 wrong_person=409 wrong_code=409 wrong_slot=409 verified=2 codes_remaining=0 login_redirects=0")
}

func identityControl(p *reviewProbe, who string, page, term reviewJSON) (reviewWrite, reviewJSON) {
	p.t.Helper()
	ref := term["term_ref"].(string)
	w := reviewWrite{who, "access.end", "/access/terms/" + ref + "/end", fmt.Sprint("T", term["term_version"]),
		reviewJSON{"term_ref": ref}, reviewJSON{"authority": "self", "reason_code": "leave"}}
	request := reviewJSON{"schema": 1, "intent_id": page["intent_window"].(string) + "." + uuid.NewString(), "kind": w.kind,
		"target": w.target, "condition": w.condition, "input": w.input}
	ticket := p.check("restricted ticket", p.exchange(1, who, "/collaboration/access/operations", "", "", request), 201)
	return w, ticket
}

func TestWorkIdentityHTTPExactBlockedExit(t *testing.T) {
	s := newStaffingScenario(t, "independent")
	p := s.reviewProbe
	password := identityPassword(p, "L")
	first, term1 := p.item, s.fill("L", "L", "", "")
	draft := p.create("交接验收")
	p.write(reviewWrite{"O", "item.publish", p.path + "/publish", "J1", reviewJSON{"item_id": p.item},
		reviewJSON{"owner_term": p.term["O"], "mode": "request", "policy": "independent", "initial_reviewer": "pending", "brief_ref": draft["brief_ref"], "extensions": reviewJSON{}}}, 200)
	second, term2 := p.item, s.fill("L", "L", "", "")
	p.exec("UPDATE work_terms SET started_at=statement_timestamp() WHERE id IN ($1,$2)", term1, term2)
	original := []reviewJSON{}
	for _, item := range []string{first, second} {
		detail := p.get("L", "/items/"+item, 200)
		lead := identityEntry(t, detail, "terms", "slot", "L")
		original = append(original, reviewJSON{"item_code": detail["item_code"], "term_code": lead["term_code"], "slot": "L", "started_at": lead["started_at"]})
	}
	require.Equal(t, original[0]["started_at"], original[1]["started_at"])
	require.NotEqual(t, original[0]["item_code"], original[1]["item_code"])
	require.NotEqual(t, original[0]["term_code"], original[1]["term_code"])
	cfg := *p.cfg
	cfg.WorkItemsMode = "blocked"
	require.NoError(t, collaboration.ChangeMode(t.Context(), p.pool, &cfg))
	defer func() {
		for _, mode := range []string{"drain", "on"} {
			cfg.WorkItemsMode = mode
			require.NoError(t, collaboration.ChangeMode(t.Context(), p.pool, &cfg))
		}
	}()
	identityLogin(p, "L", password, 1)
	p.get("L", "/capabilities", 404)
	p.get("L", "/items/"+first, 404)
	page := p.get("L", "/access/terms", 200)
	require.Len(t, page["items"], 2)
	for _, before := range original {
		row := identityEntry(t, page, "items", "item_code", before["item_code"])
		require.Len(t, row, 7)
		for k, v := range before {
			require.Equal(t, v, row[k], k)
		}
		require.Equal(t, "self", row["authority"])
		require.NotEmpty(t, row["term_ref"])
		require.EqualValues(t, 1, row["term_version"])
	}
	selected := identityEntry(t, page, "items", "term_code", original[1]["term_code"])
	filter := url.Values{"item_code": {selected["item_code"].(string)}, "term_code": {selected["term_code"].(string)}}
	require.Equal(t, []any{selected}, p.get("L", "/access/terms?"+filter.Encode(), 200)["items"])
	w, ticket := identityControl(p, "L", page, selected)
	receiptPath := "/access/operations/" + ticket["op_ref"].(string)
	open := p.get("L", receiptPath, 200)
	require.Equal(t, selected["term_code"], open["term_code"])
	require.Equal(t, selected["item_code"], open["item_code"])
	lost := *p
	committed := make(chan int, 1)
	lost.api[0] = httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		recorder := httptest.NewRecorder()
		p.api[0].Config.Handler.ServeHTTP(recorder, r)
		committed <- recorder.Code
		panic(http.ErrAbortHandler)
	}))
	defer lost.api[0].Close()
	lost.api[0].Client().Timeout = 10 * time.Second
	require.Zero(t, lost.send(0, w, ticket).status)
	select {
	case status := <-committed:
		require.Equal(t, 200, status)
	case <-time.After(2 * time.Second):
		t.Fatal("missing server response")
	}
	receipt := p.check("cross replica receipt", p.exchange(1, "L", "/collaboration"+receiptPath, "", "", nil), 200)
	require.Equal(t, "committed", receipt["state"])
	require.Equal(t, reviewJSON{"outcome": "ended"}, receipt["result"])
	for _, field := range []string{"target", "term_ref", "term_code", "item_id", "item_code", "condition", "title", "display_name", "key"} {
		require.NotContains(t, receipt, field)
	}
	recent := p.get("L", "/access/operations?recent=1&op_ref="+ticket["op_ref"].(string), 200)
	require.Equal(t, []any{receipt}, recent["items"])
	p.get("O", receiptPath, 404)
	replay := p.result(w, ticket, p.send(1, w, ticket), 200, true)
	require.Equal(t, receipt["result"], replay)
	left := p.get("L", "/access/terms", 200)
	require.Equal(t, []any{identityEntry(t, page, "items", "term_code", original[0]["term_code"])}, left["items"])
	p.count(1, "SELECT count(*) FROM work_terms WHERE item_id=$1 AND id=$2 AND ended_at IS NULL AND version=1", first, term1)
	p.count(1, "SELECT count(*) FROM work_terms WHERE item_id=$1 AND id=$2 AND ended_at IS NOT NULL AND version=2 AND reason='leave'", second, term2)
	t.Log("Y09-b mode=blocked same_slot_and_time=2 disconnected=true cross_replica_receipt=committed replayed=true ended=1 remaining=1")
}

func TestWorkIdentityHTTPAccountTransitions(t *testing.T) {
	for _, reason := range []string{"withdrawn", "disabled"} {
		t.Run(reason, func(t *testing.T) {
			s := newStaffingScenario(t, "independent")
			p := s.reviewProbe
			password := identityPassword(p, "L")
			first := s.fill("L", "L", "", "")
			page := p.get("L", "/access/terms", 200)
			original := identityEntry(t, page, "items", "slot", "L")
			w, ticket := identityControl(p, "L", page, original)
			path := "/access/operations/" + ticket["op_ref"].(string)
			unavailable := 404
			if reason == "withdrawn" {
				p.exec("UPDATE work_accounts SET pilot=false,eligible=false WHERE user_id=$1", p.user["L"])
				require.Empty(t, p.get("L", "/access/terms", 200)["items"])
			} else {
				unavailable = 401
				p.exec("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", p.user["L"])
				p.get("L", "/access/terms", 401)
			}
			p.get("L", path, unavailable)
			p.get("L", p.path, unavailable)
			p.check("no action from invalid session", p.send(1, w, ticket), unavailable)
			p.count(1, "SELECT count(*) FROM work_invalidations WHERE user_id=$1 AND epoch=1 AND reason=$2", p.user["L"], reason)
			p.count(0, "SELECT count(*) FROM work_operations WHERE op_ref=$1 AND state='committed'", ticket["op_ref"])
			if reason == "withdrawn" {
				p.exec("UPDATE work_accounts SET pilot=true,eligible=true WHERE user_id=$1", p.user["L"])
			} else {
				p.exec("UPDATE users SET disabled_at=NULL WHERE id=$1", p.user["L"])
			}
			identityLogin(p, "L", password, 1)
			caps := p.get("L", "/capabilities", 200)
			p.window["L"] = caps["intent_window"].(string)
			require.NotEqual(t, page["account_ref"], caps["account_ref"])
			require.Empty(t, p.get("L", "/access/terms", 200)["items"])
			p.get("L", path, 404)
			p.get("L", p.path, 404)
			p.get("O", p.path+"/staffing", 200)
			p.count(1, "SELECT count(*) FROM work_terms WHERE id=$1 AND epoch=1 AND ended_at IS NOT NULL", first)
			next := s.fill("L", "L", "", "")
			require.NotEqual(t, first, next)
			newPage := p.get("L", "/access/terms", 200)
			require.Len(t, newPage["items"], 1)
			row := identityEntry(t, newPage, "items", "slot", "L")
			require.NotEqual(t, original["term_code"], row["term_code"])
			require.NotEqual(t, original["term_ref"], row["term_ref"])
			p.check("old ticket does not affect successor", p.send(1, w, ticket), 404)
			p.get("L", path, 404)
			p.count(1, "SELECT count(*) FROM work_terms WHERE id=$1 AND epoch=2 AND ended_at IS NULL", next)
			t.Logf("Y09-c reason=%s invalid_session_status=%d restored_old_ticket=404 old_active=0 new_active=1", reason, unavailable)
		})
	}
}

func TestWorkIdentityHTTPUnverifiedAuthority(t *testing.T) {
	p := newReviewProbe(t, 1)
	page := p.get("L", "/access/terms", 200)
	w, ticket := identityControl(p, "L", page, identityEntry(t, page, "items", "slot", "L"))
	p.get("", "/access/terms", 401)
	unknown := w
	unknown.who = ""
	p.check("unknown user", p.send(1, unknown, ticket), 401)
	p.exec("UPDATE work_mode SET verified=false WHERE singleton")
	defer p.exec("UPDATE work_mode SET verified=true WHERE singleton")
	p.get("L", "/access/terms", 503)
	p.get("L", "/access/operations/"+ticket["op_ref"].(string), 503)
	p.check("unverified database", p.send(1, w, ticket), 503)
	p.count(1, "SELECT count(*) FROM work_operations WHERE op_ref=$1 AND state='closed_unused' AND result IS NULL", ticket["op_ref"])
	p.count(1, "SELECT count(*) FROM work_terms WHERE id=$1 AND ended_at IS NULL", p.term["L"])
	t.Log("Y09-c unknown_session=401 unverified=503 committed=0 ended=0")
}

func TestWorkIdentityHTTPRestrictedStartup(t *testing.T) {
	p := newReviewProbe(t, 1)
	page := p.get("L", "/access/terms", 200)
	w, ticket := identityControl(p, "L", page, identityEntry(t, page, "items", "slot", "L"))
	p.create("受限实例不得清除")
	p.exec("UPDATE work_items SET draft_until=clock_timestamp()-interval '1 hour' WHERE id=$1", p.item)
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	api := echo.New()
	coreapi.RegisterRuntimeAttachOnly(ctx, api, p.pool, p.cfg, coreapi.Options{CoreInstanceID: uuid.New()})
	narrow := *p
	narrow.api[0] = httptest.NewServer(api)
	defer narrow.api[0].Close()
	narrow.api[0].Client().Timeout = 10 * time.Second
	for _, path := range []string{"/capabilities", "/access/terms", "/access/operations?recent=1", "/access/operations/" + ticket["op_ref"].(string)} {
		narrow.get("L", path, 404)
	}
	for _, path := range []string{"/access/operations", "/access/operations/" + ticket["op_ref"].(string) + "/settle"} {
		p.check("restricted control route", narrow.exchange(0, "L", "/collaboration"+path, "", "", reviewJSON{}), 404)
	}
	p.check("restricted exit", narrow.send(0, w, ticket), 404)
	select {
	case <-time.After(6 * time.Second):
	case <-ctx.Done():
		t.Fatal("restricted observation interrupted")
	}
	p.count(1, "SELECT count(*) FROM work_items WHERE id=$1 AND state='draft' AND draft_until<=clock_timestamp() AND cleared_at IS NULL", p.item)
	p.count(1, "SELECT count(*) FROM work_operations WHERE op_ref=$1 AND state='open' AND result IS NULL", ticket["op_ref"])
	p.count(1, "SELECT count(*) FROM work_terms WHERE id=$1 AND ended_at IS NULL", p.term["L"])
	stop()
	require.NoError(t, collaboration.NewHandler(p.pool, p.cfg, nil).Tick(t.Context()))
	p.count(1, "SELECT count(*) FROM work_items WHERE id=$1 AND state='canceled' AND cleared_at IS NOT NULL", p.item)
	t.Log("Y09-c runtime_attach_only=404 observation_seconds=6 unchanged_ticket=true restricted_cleanup=0 full_core_cleanup=1")
}
