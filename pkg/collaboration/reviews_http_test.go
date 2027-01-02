package collaboration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/coreapi"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
)

type reviewJSON = map[string]any

type reviewProbe struct {
	t                         *testing.T
	pool                      *pgxpool.Pool
	api                       [2]*httptest.Server
	cfg                       *config.Config
	user, term, token, window map[string]string
	item, path                string
}

type reviewWrite struct {
	who, kind, path, condition string
	target, input              reviewJSON
}

type reviewResponse struct {
	status int
	body   reviewJSON
}

func newReviewAccounts(t *testing.T, roles []string) *reviewProbe {
	t.Helper()
	return newReviewAccountsMode(t, roles, false)
}

func newReviewAccountsMode(t *testing.T, roles []string, live bool) *reviewProbe {
	t.Helper()
	dsn := os.Getenv("REVIEWS_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires dedicated migrated PostgreSQL via REVIEWS_TEST_DATABASE_URL")
	}
	for key, value := range map[string]string{
		"DATABASE_URL": dsn, "JWT_SECRET": uuid.NewString(), "WORK_BINDING_SECRET": uuid.NewString(),
		"WORK_ITEMS_MODE": "on", "WORK_PILOT_USERS": "*", "WORK_EXTENSIONS": "consensus:on,files:on,parts:on",
		"WORK_SOURCES_ENABLED": "true", "AGENT_SHARING_MODE": "on", "WORK_P1_SOURCES_ENABLED": "true",
		"AVAILABILITY_MONITOR_ENABLED": "false", "WORKFLOW_RUN_WORKER_ENABLED": "false",
		"REGISTRY_PROXY_RUN_WORKER_ENABLED": "false", "ALLOW_LOCAL_HTTP_ENDPOINTS": "true",
		"FRONTEND_URL": "https://reviews.example.test",
	} {
		t.Setenv(key, value)
	}
	cfg, err := config.Load()
	require.NoError(t, err)
	p := &reviewProbe{t: t, item: uuid.NewString(), user: map[string]string{}, term: map[string]string{}, token: map[string]string{}, window: map[string]string{}}
	p.cfg = cfg
	p.path = "/items/" + p.item
	for n := range p.api {
		pool, err := pgxpool.New(t.Context(), dsn)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		if n == 0 {
			p.pool = pool
			var database string
			require.NoError(t, pool.QueryRow(t.Context(), "SELECT current_database()").Scan(&database))
			require.True(t, strings.HasSuffix(database, "_reviews") || strings.HasSuffix(database, "_test"), "use a dedicated reviews test database")
			p.exec("UPDATE work_mode SET ready=true,mode='on',sources_enabled=true,p1_sources_enabled=true,extensions='{\"consensus\":\"on\"}' WHERE singleton")
			if live {
				p.exec("UPDATE work_mode SET extensions=$1 WHERE singleton", cfg.WorkFeatureModes())
			}
		}
		api := echo.New()
		api.HTTPErrorHandler = func(err error, c echo.Context) { _ = httpx.SendError(c, err) }
		ctx, stop := context.WithCancel(t.Context())
		instance := uuid.New()
		if live {
			t.Cleanup(func() {
				stop()
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_, err := pool.Exec(ctx, "UPDATE work_next_instances SET retired_at=clock_timestamp() WHERE instance_id=$1 AND retired_at IS NULL", instance)
				require.NoError(t, err)
			})
		} else {
			stop()
		}
		coreapi.Register(ctx, api, pool, cfg, coreapi.Options{CoreInstanceID: instance})
		server := httptest.NewServer(api)
		t.Cleanup(server.Close)
		server.Client().Timeout = 20 * time.Second
		server.Client().CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		p.api[n] = server
	}
	for _, who := range append(roles[:len(roles):len(roles)], "outside") {
		p.user[who] = uuid.NewString()
		p.term[who] = uuid.NewString()
		var epoch int64
		err = p.pool.QueryRow(t.Context(), "INSERT INTO users(id,email,display_name,password_hash,is_creator,creator_verified) VALUES ($1,$2,$3,'synthetic',true,true) RETURNING token_version", p.user[who], p.user[who]+"@example.invalid", "Reviewer-"+who).Scan(&epoch)
		require.NoError(t, err)
		p.token[who], err = auth.GenerateTokenWithVersion(p.user[who], cfg.JWTSecret, time.Hour, epoch)
		require.NoError(t, err)
		p.window[who] = p.get(who, "/capabilities", 200)["intent_window"].(string)
	}
	return p
}

func newReviewProbe(t *testing.T, seats int) *reviewProbe {
	t.Helper()
	return newReviewProbeMode(t, seats, false)
}

func newReviewProbeMode(t *testing.T, seats int, live bool) *reviewProbe {
	t.Helper()
	roles := []string{"O", "L", "R1", "R2", "R3", "R4", "R5"}[:seats+2]
	p := newReviewAccountsMode(t, roles, live)
	mode, settings := "single", reviewJSON{}
	if seats > 1 {
		mode = "unanimous"
		settings = reviewJSON{"review_mode": mode, "reviewer_count": seats, "owner_slot": nil}
	}
	tx, err := p.pool.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	brief := reviewJSON{"title": "三仓巡检", "criteria": []any{reviewJSON{"id": "K7", "text": "范围"}, reviewJSON{"id": "K1", "text": "复测"}}, "due_at": nil, "due_zone": nil, "external_ref": nil}
	_, err = tx.Exec(t.Context(), `INSERT INTO work_items
		(id,item_code,owner_id,state,mode,policy,review_mode,reviewer_count,brief_ref,brief,extensions,published_at,draft_until)
		VALUES($1,$2,$3,'working','request','independent',$4,$5,$6,$7,$8,clock_timestamp(),NULL)`, p.item, uuid.NewString(), p.user["O"], mode, seats, uuid.NewString(), brief, settings)
	require.NoError(t, err)
	for _, who := range roles {
		_, err = tx.Exec(t.Context(), `INSERT INTO work_terms (id,item_id,slot,user_id,epoch,term_code,person_ref,from_seq)
			VALUES($1,$2,$3,$4,1,$5,$6,1)`, p.term[who], p.item, who, p.user[who], uuid.NewString(), uuid.NewString())
		require.NoError(t, err)
	}
	require.NoError(t, tx.Commit(t.Context()))
	return p
}

func (p *reviewProbe) exec(sql string, args ...any) {
	p.t.Helper()
	_, err := p.pool.Exec(p.t.Context(), sql, args...)
	require.NoError(p.t, err)
}

func (p *reviewProbe) count(want int, sql string, args ...any) {
	p.t.Helper()
	var n int
	require.NoError(p.t, p.pool.QueryRow(p.t.Context(), sql, args...).Scan(&n))
	require.Equal(p.t, want, n, sql)
}

func (p *reviewProbe) exchange(n int, who, path, key, condition string, body reviewJSON) reviewResponse {
	method := http.MethodGet
	var data []byte
	if body != nil {
		method = http.MethodPost
		raw, err := json.Marshal(body)
		if err != nil {
			panic(err)
		}
		data = raw
	}
	return p.request(n, who, method, path, key, condition, "application/json", data)
}

func (p *reviewProbe) request(n int, who, method, path, key, condition, media string, data []byte) reviewResponse {
	server := p.api[n]
	req, err := http.NewRequestWithContext(p.t.Context(), method, server.URL+"/api/v1"+path, bytes.NewReader(data))
	if err != nil {
		return reviewResponse{body: reviewJSON{"error": "invalid request"}}
	}
	req.Header.Set("Authorization", "Bearer "+p.token[who])
	req.Header.Set("Content-Type", media)
	req.Header.Set("Origin", "https://reviews.example.test")
	req.Header.Set("X-Collaboration-Schema", "1")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	if condition != "" {
		req.Header.Set("If-Match", fmt.Sprintf("%q", condition))
	}
	resp, err := server.Client().Do(req)
	if err != nil {
		return reviewResponse{body: reviewJSON{"error": "HTTP transport failed"}}
	}
	defer resp.Body.Close()
	var result reviewJSON
	if json.NewDecoder(resp.Body).Decode(&result) != nil {
		result = nil
	}
	return reviewResponse{resp.StatusCode, result}
}

func (p *reviewProbe) check(stage string, res reviewResponse, want int) reviewJSON {
	p.t.Helper()
	if res.status != want || res.body == nil {
		p.t.Fatalf("%s returned %d, expected %d, error=%v", stage, res.status, want, res.body["error"])
	}
	return res.body
}

func (p *reviewProbe) get(who, path string, want int) reviewJSON {
	p.t.Helper()
	return p.check("GET "+path, p.exchange(0, who, "/collaboration"+path, "", "", nil), want)
}

func (p *reviewProbe) ticket(w reviewWrite) reviewResponse {
	var condition any
	if w.condition != "" {
		condition = w.condition
	}
	body := reviewJSON{"schema": 1, "intent_id": p.window[w.who] + "." + uuid.NewString(), "kind": w.kind, "target": w.target, "condition": condition, "input": w.input}
	return p.exchange(0, w.who, "/collaboration/operations", "", "", body)
}

func (p *reviewProbe) send(n int, w reviewWrite, ticket reviewJSON) reviewResponse {
	if w.kind == "item.create" {
		w.input["create_id"] = ticket["create_id"]
	}
	return p.exchange(n, w.who, "/collaboration"+w.path, ticket["key"].(string), w.condition, w.input)
}

func (p *reviewProbe) result(w reviewWrite, ticket reviewJSON, response reviewResponse, want int, replay bool) reviewJSON {
	p.t.Helper()
	body := p.check(w.kind, response, want)
	require.Equal(p.t, "committed", body["state"])
	require.Equal(p.t, w.kind, body["kind"])
	require.Equal(p.t, ticket["op_ref"], body["op_ref"])
	require.Equal(p.t, replay, body["replayed"])
	return body["result"].(reviewJSON)
}

func (p *reviewProbe) write(w reviewWrite, want int) reviewJSON {
	p.t.Helper()
	r := p.ticket(w)
	if r.status != 201 && want >= 400 {
		return p.check(w.kind+" ticket", r, want)
	}
	ticket := p.check(w.kind+" ticket", r, 201)
	first := p.send(1, w, ticket)
	if want >= 400 {
		return p.check(w.kind, first, want)
	}
	return p.result(w, ticket, first, want, false)
}

func (p *reviewProbe) preview(summary string, source any) reviewWrite {
	p.t.Helper()
	work := p.get("L", p.path+"/work", 200)
	criteria := work["criteria"].([]any)
	draft := reviewJSON{"summary": summary, "source_ref": source, "extensions": reviewJSON{}, "findings": []any{
		reviewJSON{"criterion_id": criteria[0].(reviewJSON)["id"], "result": "met", "evidence": "覆盖 A、B、C", "evidence_ref": nil},
		reviewJSON{"criterion_id": criteria[1].(reviewJSON)["id"], "result": "met", "evidence": "仓 C 通过 18 项", "evidence_ref": "TEST-2"},
	}}
	return reviewWrite{"L", "delivery.preview", p.path + "/previews", work["revision"].(string), reviewJSON{"item_id": p.item}, reviewJSON{"lead_term": work["lead_term"], "draft": draft}}
}

func (p *reviewProbe) submit(preview reviewWrite, shown reviewJSON) reviewWrite {
	return reviewWrite{"L", "delivery.submit", p.path + "/deliveries", preview.condition, preview.target, reviewJSON{
		"lead_term": preview.input["lead_term"], "draft": preview.input["draft"],
		"preview_id": shown["preview_id"], "confirmation": shown["confirmation"],
	}}
}

func (p *reviewProbe) deliver(summary string, source any) reviewJSON {
	p.t.Helper()
	w := p.preview(summary, source)
	return p.write(p.submit(w, p.write(w, 201)), 201)
}

func (p *reviewProbe) reviewPath(sent reviewJSON) string {
	if id, ok := sent["round_id"].(string); ok {
		return p.path + "/rounds/" + id
	}
	return p.path + "/reviews/" + sent["review_id"].(string)
}

func (p *reviewProbe) answer(who string, sent reviewJSON, reason string) reviewWrite {
	p.t.Helper()
	path := p.reviewPath(sent)
	data := p.get(who, path, 200)
	findings := data["findings"].([]any)
	ids := []any{findings[0].(reviewJSON)["criterion_id"], findings[1].(reviewJSON)["criterion_id"]}
	decision := reviewJSON{"outcome": "accepted", "criterion_ids": ids, "reason": nil}
	if reason != "" {
		decision = reviewJSON{"outcome": "changes_requested", "criterion_ids": ids[1:], "reason": reason}
	}
	w := reviewWrite{who, "review.decide", path + "/decision", data["revision"].(string), reviewJSON{"item_id": p.item}, reviewJSON{"base": data["base"], "decision": decision}}
	if round, ok := sent["round_id"]; ok {
		w.kind, w.path, w.condition = "round.vote", path+"/votes", fmt.Sprint("V", data["seat_version"])
		w.target["round_id"] = round
	} else {
		w.target["review_id"] = sent["review_id"]
	}
	return w
}

func (p *reviewProbe) withdraw(sent reviewJSON) reviewWrite {
	p.t.Helper()
	path := p.reviewPath(sent)
	data := p.get("L", path, 200)
	w := reviewWrite{"L", "review.withdraw", path + "/withdraw", data["revision"].(string), reviewJSON{"item_id": p.item}, reviewJSON{"base": data["base"]}}
	if round, ok := sent["round_id"]; ok {
		w.kind = "round.withdraw"
		w.target["round_id"] = round
	} else {
		w.target["review_id"] = sent["review_id"]
	}
	return w
}

func reviewsWire(t *testing.T, value any) string {
	t.Helper()
	raw, err := json.Marshal(value)
	require.NoError(t, err)
	return string(raw)
}

func reviewsCopy(t *testing.T, w reviewWrite) reviewWrite {
	t.Helper()
	var input reviewJSON
	require.NoError(t, json.Unmarshal([]byte(reviewsWire(t, w.input)), &input))
	w.input = input
	return w
}

func (p *reviewProbe) race(a, b reviewWrite) [2]reviewResponse {
	p.t.Helper()
	tickets := [2]reviewJSON{p.check(a.kind, p.ticket(a), 201), p.check(b.kind, p.ticket(b), 201)}
	start := make(chan struct{})
	done := make(chan int, 2)
	var responses [2]reviewResponse
	for i, w := range []reviewWrite{a, b} {
		ticket := tickets[i]
		go func() {
			<-start
			responses[i] = p.send(i, w, ticket)
			done <- i
		}()
	}
	close(start)
	<-done
	<-done
	return responses
}

func (p *reviewProbe) waiter(blocker int32) int32 {
	p.t.Helper()
	var waiting int32
	require.Eventually(p.t, func() bool {
		return p.pool.QueryRow(p.t.Context(), `SELECT pid FROM pg_stat_activity
			WHERE datname=current_database() AND $1=ANY(pg_blocking_pids(pid))`, blocker).Scan(&waiting) == nil
	}, 5*time.Second, 10*time.Millisecond)
	return waiting
}

func (p *reviewProbe) invite(who string) {
	p.t.Helper()
	p.inviteFor(who, "initial")
}

func (p *reviewProbe) inviteFor(who, reason string) {
	p.t.Helper()
	roster := p.get("O", p.path+"/staffing", 200)
	issued := p.write(reviewWrite{"O", "offer.issue", p.path + "/offers", roster["revision"].(string), reviewJSON{"item_id": p.item},
		reviewJSON{"owner_term": p.term["O"], "slot": who, "incumbent": nil, "reason_code": reason, "replace": nil}}, 201)
	application := p.write(reviewWrite{who, "offer.apply", "/offers/apply", "", reviewJSON{}, reviewJSON{"token": issued["fragment"]}}, 200)
	require.Equal(p.t, issued["offer_id"], application["offer_id"])
	target := reviewJSON{"offer_id": issued["offer_id"]}
	path := "/offers/" + issued["offer_id"].(string)
	candidate := p.get(who, path, 200)
	p.write(reviewWrite{"O", "offer.verify", path + "/verify", fmt.Sprint("F", candidate["version"]), target,
		reviewJSON{"owner_term": p.term["O"], "applicant_ref": candidate["applicant_ref"], "slot": who, "check_code": candidate["check_code"]}}, 200)
	verified := p.get(who, path, 200)
	joined := p.write(reviewWrite{who, "offer.accept", path + "/accept", fmt.Sprint("F", verified["version"]), target,
		reviewJSON{"slot": who, "brief_ref": verified["brief_ref"], "effects_ref": verified["effects_ref"]}}, 200)
	require.Equal(p.t, p.item, joined["item_id"])
	p.term[who] = joined["term_id"].(string)
}

func reviewBrief(title string) reviewJSON {
	return reviewJSON{"title": title, "criteria": []any{reviewJSON{"text": "覆盖范围"}, reviewJSON{"text": "复测结果"}},
		"due_at": nil, "due_zone": nil, "external_ref": nil}
}

func (p *reviewProbe) create(title string) reviewJSON {
	p.t.Helper()
	created := p.write(reviewWrite{"O", "item.create", "/items", "", reviewJSON{}, reviewJSON{"create_id": nil, "draft": reviewBrief(title)}}, 201)
	p.item = created["item_id"].(string)
	p.path = "/items/" + p.item
	draft := p.get("O", p.path, 200)
	p.term["O"] = draft["terms"].([]any)[0].(reviewJSON)["term_id"].(string)
	return draft
}

func TestReviewsHTTPPreviewBindingsAndExpiry(t *testing.T) {
	p := newReviewProbe(t, 1)
	for _, slot := range []string{"R1", "L"} {
		p.exec(`INSERT INTO work_offers(item_id,slot,owner_term,incumbent,stage,invite_epoch,token_digest,reason,created_at,expires_at)
			SELECT $1,$2,$3,$4,'issued',invite_epoch,$5,'handoff',now(),now()+interval '1 hour' FROM work_mode`, p.item, slot, p.term["O"], p.term[slot], uuid.NewString())
	}
	p.exec(`INSERT INTO work_blockers(item_id,owner_term,lead_term,version,kind,mode,state,text,answer,created_at,updated_at)
		VALUES($1,$2,$3,2,'material','ask_owner','answered','private-question','private-answer',now(),now())`, p.item, p.term["O"], p.term["L"])
	w := p.preview("e\u0301\r\n复测 ", nil)
	ticket := p.check(w.kind, p.ticket(w), 201)
	shown := p.result(w, ticket, p.send(1, w, ticket), 201, false)
	require.Equal(t, "é\n复测 ", shown["disclosure"].(reviewJSON)["summary"])
	confirmation := shown["confirmation"].(reviewJSON)
	require.Equal(t, "answered", confirmation["close_blocker"].(reviewJSON)["state"])
	offers := confirmation["close_offers"].([]any)
	require.Len(t, offers, 2)
	require.Equal(t, "L", offers[0].(reviewJSON)["slot"])
	require.Equal(t, "R1", offers[1].(reviewJSON)["slot"])
	require.NotContains(t, reviewsWire(t, shown), "private-")
	require.Equal(t, reviewJSON{"preview_id": shown["preview_id"], "version": float64(1), "expires_at": shown["expires_at"]}, p.result(w, ticket, p.send(0, w, ticket), 200, true))
	p.count(1, "SELECT count(*) FROM work_previews WHERE item_id=$1 AND expires_at-created_at=interval '10 minutes' AND bindings NOT LIKE '%复测%'", p.item)
	p.count(1, "SELECT count(*) FROM work_items WHERE id=$1 AND revision=1 AND next_version=1", p.item)
	exact := p.submit(w, shown)
	for _, change := range []func(reviewJSON){
		func(c reviewJSON) { delete(c, "close_blocker") },
		func(c reviewJSON) { c["close_blocker"].(reviewJSON)["state"] = "open" },
		func(c reviewJSON) { c["close_offers"] = []any{} },
		func(c reviewJSON) { c["close_offers"] = []any{offers[0], offers[0]} },
		func(c reviewJSON) { c["close_offers"] = []any{offers[1], offers[0]} },
		func(c reviewJSON) { c["close_offers"].([]any)[1].(reviewJSON)["closure_ref"] = uuid.NewString() },
		func(c reviewJSON) { c["audience"].([]any)[2].(reviewJSON)["term_id"] = p.term["L"] },
		func(c reviewJSON) { c["manifest_ref"] = "wrong" },
		func(c reviewJSON) { c["dependencies_ref"] = "wrong" },
		func(c reviewJSON) { c["version"] = 2 },
	} {
		bad := reviewsCopy(t, exact)
		change(bad.input["confirmation"].(reviewJSON))
		p.write(bad, 409)
	}
	wrong := reviewsCopy(t, exact)
	wrong.input["draft"].(reviewJSON)["summary"] = "é\n复测"
	p.write(wrong, 409)
	p.count(0, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", p.item)
	p.count(2, "SELECT count(*) FROM work_offers WHERE item_id=$1 AND closed_at IS NULL", p.item)
	p.exec("UPDATE users SET display_name='renamed' WHERE id=$1", p.user["R1"])
	p.exec("UPDATE users SET display_name='Reviewer-R1' WHERE id=$1", p.user["R1"])
	p.write(exact, 409)
	for i := 0; i < 4; i++ {
		p.write(w, 201)
	}
	p.write(w, 429)
	p.exec("UPDATE work_previews SET expires_at=clock_timestamp() WHERE item_id=$1", p.item)
	p.write(exact, 410)
	latest := p.submit(w, p.write(w, 201))
	latest.input["draft"].(reviewJSON)["summary"] = "é\n复测 "
	apply := p.check(latest.kind, p.ticket(latest), 201)
	sent := p.result(latest, apply, p.send(1, latest, apply), 201, false)
	p.exec("UPDATE work_previews SET expires_at=clock_timestamp() WHERE item_id=$1", p.item)
	require.Equal(t, sent, p.result(latest, apply, p.send(0, latest, apply), 200, true))
	p.count(1, "SELECT count(*) FROM work_deliveries WHERE item_id=$1 AND version=1", p.item)
	p.count(2, "SELECT count(*) FROM work_offers WHERE item_id=$1 AND stage='item_closed'", p.item)
	p.count(1, "SELECT count(*) FROM work_blockers WHERE item_id=$1 AND state='closed' AND reason='submitted'", p.item)
	p.count(3, "SELECT count(*) FROM work_recipients WHERE item_id=$1", p.item)
	q := p.get("R1", p.reviewPath(sent), 200)
	for _, private := range []string{"private-", "close_blocker", "close_offers", "source_ref", "dependencies_ref", "preview_id"} {
		require.NotContains(t, reviewsWire(t, q), private)
	}
}

func TestReviewsHTTPReworkWithdrawCompareAndAccess(t *testing.T) {
	p := newReviewProbe(t, 1)
	start := p.preview("未完成", nil)
	start.input["draft"].(reviewJSON)["findings"].([]any)[1].(reviewJSON)["result"] = "unmet"
	first := p.write(p.submit(start, p.write(start, 201)), 201)
	path := p.reviewPath(first)
	p.get("outside", path, 404)
	p.get("outside", p.path+"/deliveries", 404)
	require.Equal(t, []any{"request_changes"}, p.get("R1", path, 200)["allowed_actions"])
	p.write(p.answer("R1", first, ""), 422)
	changes := p.answer("R1", first, "补仓 C")
	bad := reviewsCopy(t, changes)
	bad.input["decision"].(reviewJSON)["criterion_ids"] = []any{"K7"}
	p.write(bad, 422)
	for _, key := range []string{"brief_ref", "manifest_ref", "lead_term", "reviewer_term", "delivery_id", "version"} {
		bad = reviewsCopy(t, changes)
		var value any = uuid.NewString()
		if key == "version" {
			value = 2
		}
		bad.input["base"].(reviewJSON)[key] = value
		p.write(bad, 409)
	}
	p.count(0, "SELECT count(*) FROM work_decisions WHERE item_id=$1", p.item)
	reply := p.write(changes, 200)
	require.Equal(t, "changes_requested", reply["outcome"])
	require.NotContains(t, reviewsWire(t, reply), "补仓 C")
	work := p.get("L", p.path+"/work", 200)
	require.Equal(t, reviewJSON{"review_id": first["review_id"], "delivery_id": first["delivery_id"], "version": float64(1), "criterion_ids": []any{"K1"}, "reason": "补仓 C"}, work["last_change"])
	second := p.deliver("复测", nil)
	require.Equal(t, float64(2), second["version"])
	p.write(changes, 409)
	p.write(p.withdraw(first), 409)
	deep := p.path + "/deliveries/" + second["delivery_id"].(string)
	view := p.get("R1", deep+"/body?compare_to="+first["delivery_id"].(string), 200)
	require.Equal(t, "复测", view["summary"])
	require.Equal(t, "未完成", view["compare_to"].(reviewJSON)["summary"])
	require.Equal(t, "补仓 C", view["compare_to"].(reviewJSON)["decision"].(reviewJSON)["reason"])
	p.get("L", deep+"?compare_to="+uuid.NewString(), 404)
	p.get("L", deep+"?compare_to="+first["delivery_id"].(string)+"&compare_to="+first["delivery_id"].(string), 400)
	require.Equal(t, "void", p.write(p.withdraw(second), 200)["outcome"])
	require.Nil(t, p.get("L", p.path+"/work", 200)["last_change"])
	require.Equal(t, "withdrawn", p.get("R1", deep, 200)["void_reason"])
	third := p.deliver("再次复测", nil)
	require.Equal(t, float64(3), third["version"])
	decision := p.answer("R1", third, "")
	ticket := p.check(decision.kind, p.ticket(decision), 201)
	done := p.result(decision, ticket, p.send(0, decision, ticket), 200, false)
	require.Equal(t, done, p.result(decision, ticket, p.send(1, decision, ticket), 200, true))
	p.count(1, `SELECT count(*) FROM work_items WHERE id=$1 AND accepted_delivery_id=$2
		AND closure='accepted' AND body_until-closed_at=interval '2160 hours' AND hold_until-closed_at=interval '8760 hours'`, p.item, third["delivery_id"])
	p.count(2, "SELECT count(*) FROM work_decisions WHERE item_id=$1", p.item)
	p.count(0, "SELECT count(*) FROM review_rounds WHERE item_id=$1", p.item)
	rows := p.get("O", p.path+"/deliveries", 200)["items"].([]any)
	require.Len(t, rows, 3)
	for k, v := range rows {
		require.Equal(t, float64(3-k), v.(reviewJSON)["version"])
	}
	p.exec("UPDATE users SET display_name='reviewer-now' WHERE id=$1", p.user["R1"])
	read := p.get("L", p.reviewPath(third), 200)
	require.Contains(t, reviewsWire(t, read), "reviewer-now")
	require.Equal(t, p.term["R1"], read["decision"].(reviewJSON)["actor_term"])
	require.Equal(t, decision.input["base"], read["base"])
	p.write(reviewWrite{"R1", "term.end", p.path + "/terms/" + p.term["R1"] + "/end", "T1", reviewJSON{"item_id": p.item, "term_id": p.term["R1"]}, reviewJSON{"actor_term": p.term["R1"], "reason_code": "leave"}}, 200)
	p.get("R1", deep, 404)
	p.check("decision after leaving", p.send(0, decision, ticket), 404)
	require.Equal(t, "accepted", p.get("O", p.reviewPath(third), 200)["status"])
	p.exec("DELETE FROM users WHERE id=$1", p.user["R1"])
	removed := p.get("L", p.reviewPath(third), 200)
	require.False(t, strings.Contains(reviewsWire(t, removed), "reviewer-now"))
	require.Equal(t, p.term["R1"], removed["decision"].(reviewJSON)["actor_term"])
	p.exec("UPDATE work_items SET body_until=clock_timestamp() WHERE id=$1", p.item)
	p.get("L", deep+"/body", 410)
	p.get("L", deep+"?compare_to="+first["delivery_id"].(string), 410)
	p.get("L", deep+"?compare_to="+uuid.NewString(), 404)
	p.get("outside", deep, 404)
	p.get("R1", deep, 401)
	p.get("O", path, 410)
	p.exec("UPDATE work_items SET hold_until=clock_timestamp() WHERE id=$1", p.item)
	p.get("L", deep, 404)
}

func TestReviewsHTTPAtomicSubmissionAndReassignment(t *testing.T) {
	p := newReviewProbe(t, 1)
	preview := p.preview("不能部分写入", nil)
	exact := p.submit(preview, p.write(preview, 201))
	ticket := p.check(exact.kind, p.ticket(exact), 201)
	name := "review_fault_" + strings.ReplaceAll(p.item, "-", "")
	p.exec(fmt.Sprintf(`CREATE FUNCTION %s() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'synthetic failure'; END; $$`, name))
	t.Cleanup(func() {
		_, _ = p.pool.Exec(context.Background(), fmt.Sprintf("DROP FUNCTION IF EXISTS %s() CASCADE", name))
	})
	p.exec(fmt.Sprintf(`CREATE TRIGGER %s AFTER INSERT ON work_reviews FOR EACH ROW WHEN (NEW.item_id='%s'::uuid) EXECUTE FUNCTION %s()`, name, p.item, name))
	interrupted := p.send(0, exact, ticket)
	require.Contains(t, []int{500, 503}, interrupted.status)
	p.count(1, "SELECT count(*) FROM work_items WHERE id=$1 AND revision=1 AND next_version=1 AND state='working'", p.item)
	p.count(0, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", p.item)
	p.count(0, "SELECT count(*) FROM work_recipients WHERE item_id=$1", p.item)
	p.count(1, "SELECT count(*) FROM work_previews WHERE id=$1 AND used_at IS NULL", exact.input["preview_id"])
	p.exec(fmt.Sprintf("DROP TRIGGER %s ON work_reviews", name))
	first := p.result(exact, ticket, p.send(1, exact, ticket), 201, false)
	a := p.answer("R1", first, "补证据")
	accepted := p.check(a.kind, p.ticket(a), 201)
	p.result(a, accepted, p.send(0, a, accepted), 200, false)
	p.write(reviewWrite{"R1", "term.end", p.path + "/terms/" + p.term["R1"] + "/end", "T1", reviewJSON{"item_id": p.item, "term_id": p.term["R1"]}, reviewJSON{"actor_term": p.term["R1"], "reason_code": "leave"}}, 200)
	p.write(p.preview("缺人", nil), 409)
	p.exec(`INSERT INTO work_terms (item_id,slot,user_id,epoch,term_code,person_ref,from_seq)
		SELECT t.item_id,t.slot,t.user_id,t.epoch,$2,t.person_ref,i.revision FROM work_terms t JOIN work_items i ON i.id=t.item_id WHERE t.id=$1`, p.term["R1"], uuid.NewString())
	p.get("R1", p.reviewPath(first), 404)
	p.check("reassigned old ticket", p.send(1, a, accepted), 404)
	second := p.deliver("新任收到", nil)
	compare := p.path + "/deliveries/" + second["delivery_id"].(string) + "?compare_to=" + first["delivery_id"].(string)
	p.get("R1", compare, 404)
	p.get("L", compare, 200)
	require.Len(t, p.get("R1", p.path+"/deliveries", 200)["items"], 1)
	require.Len(t, p.get("O", p.path+"/deliveries", 200)["items"], 2)
	p.write(p.answer("R1", second, ""), 200)
	require.Equal(t, "accepted", p.get("R1", p.reviewPath(second), 200)["status"])
}

func TestReviewsHTTPDecisionKeepsOwnerAndRoleSeparate(t *testing.T) {
	for _, slot := range []string{"L", "R1"} {
		t.Run(slot, func(t *testing.T) {
			p := newReviewProbe(t, 2)
			if slot == "L" {
				p.exec("UPDATE work_items SET mode='self' WHERE id=$1", p.item)
			} else {
				p.exec("UPDATE work_items SET policy='assignable',extensions=jsonb_set(extensions,'{owner_slot}','\"R1\"') WHERE id=$1", p.item)
			}
			p.exec(`UPDATE work_terms SET user_id=$2,person_ref=(SELECT person_ref FROM work_terms WHERE id=$3)
				WHERE id=$1`, p.term[slot], p.user["O"], p.term["O"])
			p.token[slot], p.window[slot] = p.token["O"], p.window["O"]
			sent := p.deliver("同人两个职责", nil)
			view := p.get("O", p.reviewPath(sent), 200)
			require.Equal(t, p.term[slot], view["my_term"])
			require.Len(t, view["display"], 3)
			require.Len(t, view["audience"], 4)
			if slot == "L" {
				require.Equal(t, []any{"withdraw"}, view["allowed_actions"])
				require.Nil(t, view["seat_version"])
				wrong := p.answer("R2", sent, "")
				wrong.who = "O"
				p.write(wrong, 404)
				p.write(p.withdraw(sent), 200)
				return
			}
			wrong := p.withdraw(sent)
			wrong.who = "O"
			p.write(wrong, 404)
			decision := p.answer("O", sent, "")
			ticket := p.check(decision.kind, p.ticket(decision), 201)
			p.result(decision, ticket, p.send(1, decision, ticket), 200, false)
			p.write(p.answer("R2", sent, ""), 200)
			p.write(reviewWrite{"O", "term.end", p.path + "/terms/" + p.term[slot] + "/end", "T1", reviewJSON{"item_id": p.item, "term_id": p.term[slot]}, reviewJSON{"actor_term": p.term[slot], "reason_code": "leave"}}, 200)
			after := p.get("O", p.reviewPath(sent), 200)
			require.Equal(t, p.term["O"], after["my_term"])
			require.Nil(t, after["seat_version"])
			require.Empty(t, after["allowed_actions"])
			p.check("former vote", p.send(0, decision, ticket), 404)
		})
	}
}

func TestReviewsHTTPPreviewLockExpiryAndConcurrentUse(t *testing.T) {
	p := newReviewProbe(t, 1)
	w := p.preview("等锁期间过期", nil)
	first := p.write(w, 201)
	submit := p.submit(w, first)
	ticket := p.check(submit.kind, p.ticket(submit), 201)
	tx, err := p.pool.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	var pid int32
	require.NoError(t, tx.QueryRow(t.Context(), "SELECT pg_backend_pid() FROM work_previews WHERE id=$1 FOR UPDATE", first["preview_id"]).Scan(&pid))
	waiting := make(chan reviewResponse, 1)
	go func() { waiting <- p.send(1, submit, ticket) }()
	p.waiter(pid)
	_, err = tx.Exec(t.Context(), `UPDATE work_previews SET expires_at=clock_timestamp() WHERE id=$1`, first["preview_id"])
	require.NoError(t, err)
	require.NoError(t, tx.Commit(t.Context()))
	late := p.check("expiry during lock wait", <-waiting, 410)
	require.Equal(t, "preview_expired", late["error"].(reviewJSON)["details"].(reviewJSON)["reason"])
	p.count(0, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", p.item)
	p.count(1, "SELECT count(*) FROM work_previews WHERE id=$1 AND used_at IS NULL", first["preview_id"])
	a := p.submit(w, p.write(w, 201))
	alternate := p.preview("另一份正文", nil)
	b := p.submit(alternate, p.write(alternate, 201))
	forged := reviewsCopy(t, b)
	forged.input["preview_id"] = a.input["preview_id"]
	p.write(forged, 409)
	responses := p.race(a, a)
	require.ElementsMatch(t, []int{201, 409}, []int{responses[0].status, responses[1].status})
	p.write(b, 409)
	p.count(1, "SELECT count(*) FROM work_previews WHERE item_id=$1 AND used_at IS NOT NULL", p.item)
	p.count(1, "SELECT count(*) FROM work_deliveries WHERE item_id=$1 AND version=1", p.item)
	p.count(1, "SELECT count(*) FROM work_reviews WHERE item_id=$1 AND status='pending'", p.item)
}

func TestReviewsHTTPShapesAndTicketDisclosures(t *testing.T) {
	p := newReviewProbe(t, 1)
	w := p.preview("不能出现在查票结果中", nil)
	for _, contents := range []reviewJSON{{}, {"lead_term": p.term["L"]}, {"lead_term": p.term["L"], "draft": w.input["draft"], "other": "x"}} {
		bad := w
		bad.input = contents
		p.check("invalid delivery shape", p.ticket(bad), 422)
	}
	ticket := p.check(w.kind, p.ticket(w), 201)
	shown := p.result(w, ticket, p.send(0, w, ticket), 201, false)
	ref := "/operations/" + ticket["op_ref"].(string)
	receipt := p.get("L", ref, 200)
	require.Equal(t, reviewJSON{"preview_id": shown["preview_id"], "version": shown["version"], "expires_at": shown["expires_at"]}, receipt["result"])
	require.NotContains(t, reviewsWire(t, receipt), "不能出现在查票结果中")
	p.get("R1", ref, 404)
	submit := p.submit(w, shown)
	signed := p.check(submit.kind, p.ticket(submit), 201)
	other := reviewsCopy(t, submit)
	other.input["confirmation"].(reviewJSON)["version"] = 9
	p.check("different first execution", p.send(0, other, signed), 409)
	sent := p.result(submit, signed, p.send(1, submit, signed), 201, false)
	write := p.answer("R1", sent, "退修理由只对原版本披露")
	for _, contents := range []reviewJSON{{}, {"base": write.input["base"]}, {"base": write.input["base"], "decision": write.input["decision"], "vote": "extra"}} {
		bad := write
		bad.input = contents
		p.check("invalid review shape", p.ticket(bad), 422)
	}
	decide := p.check(write.kind, p.ticket(write), 201)
	result := p.result(write, decide, p.send(0, write, decide), 200, false)
	info := p.get("R1", "/operations/"+decide["op_ref"].(string), 200)
	require.Equal(t, result, info["result"])
	require.NotContains(t, reviewsWire(t, info), "退修理由只对原版本披露")
	p.count(0, `SELECT count(*) FROM work_operations WHERE item_id=$1 AND
		(result::text LIKE '%退修理由%' OR result::text LIKE '%不能出现在查票结果中%' OR result ? 'disclosure' OR result ? 'confirmation')`, p.item)
}

func TestReviewsHTTPDeliveryPaginationRechecksAccess(t *testing.T) {
	p := newReviewProbe(t, 1)
	first := p.deliver("一", nil)
	p.write(p.withdraw(first), 200)
	second := p.deliver("二", nil)
	p.write(p.withdraw(second), 200)
	listPath := p.path + "/deliveries?limit=1"
	batch := p.get("R1", listPath, 200)
	require.Len(t, batch["items"], 1)
	require.Equal(t, second["delivery_id"], batch["items"].([]any)[0].(reviewJSON)["delivery_id"])
	tail := listPath + "&cursor=" + batch["next_cursor"].(string)
	p.get("L", tail, 404)
	third := p.deliver("三", nil)
	page := p.get("R1", tail, 200)
	require.Len(t, page["items"], 1)
	require.Equal(t, first["delivery_id"], page["items"].([]any)[0].(reviewJSON)["delivery_id"])
	require.Nil(t, page["next_cursor"])
	p.get("R1", p.path+"/deliveries?compare_to="+third["delivery_id"].(string), 400)
	p.get("R1", "/eligible-runs?user_id="+p.user["L"], 400)
	p.write(p.withdraw(third), 200)
	p.write(reviewWrite{"R1", "term.end", p.path + "/terms/" + p.term["R1"] + "/end", "T1", reviewJSON{"item_id": p.item, "term_id": p.term["R1"]}, reviewJSON{"actor_term": p.term["R1"], "reason_code": "leave"}}, 200)
	p.get("R1", tail, 404)
}
