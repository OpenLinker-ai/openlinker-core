package collaboration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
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

type b1JSON = map[string]any

type b1Client struct {
	t       *testing.T
	pool    *pgxpool.Pool
	cfg     *config.Config
	servers [2]*echo.Echo
	tokens  map[string]string
	users   map[string]string
	window  map[string]string
	origin  string
}

func b1Start(t *testing.T) *b1Client {
	return b1StartWithMaterials(t, false)
}

func b1StartWithMaterials(t *testing.T, materials bool) *b1Client {
	t.Helper()
	dsn := os.Getenv("PARTS_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires isolated PostgreSQL with the collaboration migrations in PARTS_TEST_DATABASE_URL")
	}
	pool, err := pgxpool.New(t.Context(), dsn)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	var dedicated bool
	require.NoError(t, pool.QueryRow(t.Context(), "SELECT right(current_database(),6)='_parts' OR right(current_database(),5)='_test'").Scan(&dedicated))
	require.True(t, dedicated, "use a dedicated parts test database")
	c := &b1Client{t: t, pool: pool, tokens: map[string]string{}, users: map[string]string{}, window: map[string]string{}}
	t.Setenv("DATABASE_URL", dsn)
	t.Setenv("JWT_SECRET", uuid.NewString())
	t.Setenv("WORK_BINDING_SECRET", uuid.NewString())
	t.Setenv("FRONTEND_URL", "https://parts.example.test")
	t.Setenv("WORK_ITEMS_MODE", "on")
	t.Setenv("WORK_PILOT_USERS", "*")
	t.Setenv("WORK_EXTENSIONS", "parts:on,consensus:on")
	if materials {
		t.Setenv("WORK_EXTENSIONS", "parts:on,consensus:on,files:on")
		t.Setenv("WORK_SOURCES_ENABLED", "true")
		t.Setenv("ALLOW_LOCAL_HTTP_ENDPOINTS", "true")
	}
	t.Setenv("AGENT_PRESENCE_ENABLED", "false")
	t.Setenv("AVAILABILITY_MONITOR_ENABLED", "false")
	t.Setenv("WORKFLOW_RUN_WORKER_ENABLED", "false")
	t.Setenv("REGISTRY_PROXY_RUN_WORKER_ENABLED", "false")
	cfg, err := config.Load()
	require.NoError(t, err)
	c.cfg = cfg
	for _, name := range []string{"A", "B", "C", "D", "H", "E", "N"} {
		u := uuid.NewString()
		c.users[name] = u
		var version int64
		err = pool.QueryRow(t.Context(), "INSERT INTO users(id,email,display_name,password_hash) VALUES ($1,$2,$3,'synthetic') RETURNING token_version", u, u+"@example.invalid", name).Scan(&version)
		require.NoError(t, err)
		c.tokens[name], err = auth.GenerateTokenWithVersion(u, cfg.JWTSecret, time.Hour, version)
		require.NoError(t, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = pool.Exec(t.Context(), `UPDATE work_mode SET ready=true,mode='on',extensions=$1,sources_enabled=$2 WHERE singleton`, cfg.WorkFeatureModes(), materials)
	require.NoError(t, err)
	for n := range c.servers {
		server := echo.New()
		second, err := pgxpool.New(t.Context(), dsn)
		require.NoError(t, err)
		t.Cleanup(second.Close)
		server.HTTPErrorHandler = func(err error, ctx echo.Context) { _ = httpx.SendError(ctx, err) }
		coreapi.Register(ctx, server, second, cfg, coreapi.Options{CoreInstanceID: uuid.New()})
		c.servers[n] = server
	}
	for name := range c.users {
		caps := c.get(name, "/capabilities", 200)
		c.window[name] = caps["intent_window"].(string)
	}
	return c
}

func (c *b1Client) send(server int, actor, method, path string, body b1JSON, key, condition string) (int, b1JSON) {
	var data []byte
	if body != nil {
		var err error
		data, err = json.Marshal(body)
		if err != nil {
			panic(err)
		}
	}
	return c.rawRequest(server, actor, method, "/api/v1/collaboration"+path, "application/json", data, key, condition)
}

func (c *b1Client) rawRequest(server int, actor, method, path, media string, data []byte, key, condition string) (int, b1JSON) {
	req := httptest.NewRequest(method, path, bytes.NewReader(data))
	req.Header.Set("Authorization", "Bearer "+c.tokens[actor])
	req.Header.Set("Content-Type", media)
	origin := c.origin
	if origin == "" {
		origin = "https://parts.example.test"
	}
	req.Header.Set("Origin", origin)
	req.Header.Set("X-Collaboration-Schema", "1")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	if condition != "" {
		req.Header.Set("If-Match", `"`+condition+`"`)
	}
	rec := httptest.NewRecorder()
	c.servers[server].ServeHTTP(rec, req)
	var payload b1JSON
	if json.Unmarshal(rec.Body.Bytes(), &payload) != nil {
		return rec.Code, nil
	}
	return rec.Code, payload
}

func (c *b1Client) check(stage string, got int, body b1JSON, want ...int) {
	c.t.Helper()
	for _, status := range want {
		if status == got && body != nil {
			return
		}
	}
	reason := ""
	if apiErr, ok := body["error"].(b1JSON); ok {
		if details, ok := apiErr["details"].(b1JSON); ok {
			reason, _ = details["reason"].(string)
		}
	}
	c.t.Fatalf("%s returned %d (%s), want %v", stage, got, reason, want)
}

func (c *b1Client) get(actor, path string, status int) b1JSON {
	c.t.Helper()
	code, body := c.send(0, actor, http.MethodGet, path, nil, "", "")
	c.check("GET "+path, code, body, status)
	return body
}

type b1Write struct {
	actor, kind, route, condition string
	input                         b1JSON
}

func (w b1Write) target() b1JSON {
	target := b1JSON{}
	segs := strings.Split(strings.Trim(w.route, "/"), "/")
	names := map[string]string{"items": "item_id", "parts": "part_id", "terms": "term_id", "reviews": "review_id", "rounds": "round_id", "offers": "offer_id", "assemblies": "draft_id", "inclusions": "inclusion_id", "deliveries": "delivery_id", "comments": "comment_id", "blockers": "blocker_id"}
	for n := 0; n+1 < len(segs); n++ {
		if segs[n] == "files" && uuid.Validate(segs[n+1]) == nil {
			target["file_id"] = segs[n+1]
		}
		if segs[n] == "chunks" {
			target["index"] = segs[n+1]
		}
		if key := names[segs[n]]; key != "" && uuid.Validate(segs[n+1]) == nil {
			target[key] = segs[n+1]
		}
	}
	return target
}

func (c *b1Client) issue(w b1Write) (int, b1JSON) {
	var condition any
	if w.condition != "" {
		condition = w.condition
	}
	in := b1JSON{"schema": 1, "kind": w.kind, "intent_id": c.window[w.actor] + "." + uuid.NewString(), "target": w.target(), "condition": condition, "input": w.input}
	return c.send(0, w.actor, http.MethodPost, "/operations", in, "", "")
}

func (c *b1Client) execute(n int, w b1Write, key string) (int, b1JSON) {
	method := http.MethodPost
	if w.kind == "assembly.edit" {
		method = http.MethodPatch
	}
	return c.send(n, w.actor, method, w.route, w.input, key, w.condition)
}

func (c *b1Client) write(w b1Write, want ...int) b1JSON {
	c.t.Helper()
	status, ticket := c.issue(w)
	if status != 201 {
		c.check(w.kind+" ticket", status, ticket, want...)
		if want[0] < 400 {
			c.t.Fatal("expected an executable ticket")
		}
		return ticket
	}
	if w.kind == "item.create" {
		w.input["create_id"] = ticket["create_id"]
	}
	status, body := c.execute(1, w, ticket["key"].(string))
	c.check(w.kind, status, body, want...)
	if status >= 400 {
		return body
	}
	require.Equal(c.t, w.kind, body["kind"])
	require.Equal(c.t, "committed", body["state"])
	require.Equal(c.t, false, body["replayed"])
	require.Equal(c.t, ticket["op_ref"], body["op_ref"])
	return body["result"].(b1JSON)
}

func (c *b1Client) count(query string, args ...any) int {
	c.t.Helper()
	var n int
	require.NoError(c.t, c.pool.QueryRow(c.t.Context(), query, args...).Scan(&n))
	return n
}

func b1Row(m b1JSON, key string, n int) b1JSON { return m[key].([]any)[n].(b1JSON) }

func b1Seat(i b1JSON, slot string) string {
	for _, row := range i["terms"].([]any) {
		if row.(b1JSON)["slot"] == slot {
			return row.(b1JSON)["term_id"].(string)
		}
	}
	return ""
}

func b1Brief(title string, texts ...string) b1JSON {
	criteria := make([]any, 0, len(texts))
	for _, text := range texts {
		criteria = append(criteria, b1JSON{"text": text})
	}
	return b1JSON{"title": title, "criteria": criteria, "due_at": nil, "due_zone": nil, "external_ref": nil}
}

func (c *b1Client) parent(required int) string {
	c.t.Helper()
	d := b1Brief("parent-private", "warehouse A", "warehouse B")
	create := c.write(b1Write{"A", "item.create", "/items", "", b1JSON{"create_id": nil, "draft": d}}, 201)
	parent := "/items/" + create["item_id"].(string)
	i := c.get("A", parent, 200)
	parts := make([]any, required)
	for j := range parts {
		k := b1Row(i["brief"].(b1JSON), "criteria", j)["id"]
		parts[j] = b1JSON{"criterion_ids": []any{k}, "requirement": fmt.Sprintf("check %d", j+1)}
	}
	c.write(b1Write{"A", "item.publish", parent + "/publish", i["revision"].(string), b1JSON{"owner_term": b1Seat(i, "O"), "mode": "request", "policy": "independent", "initial_reviewer": "pending", "brief_ref": i["brief_ref"], "extensions": b1JSON{"parts": parts}}}, 200)
	c.assign(parent, "A", "C", "R1")
	c.assign(parent, "A", "B", "L")
	return parent
}

func (c *b1Client) assign(path, owner, join, slot string) {
	c.t.Helper()
	i := c.get(owner, path, 200)
	var incumbent any
	reason := "initial"
	if before := b1Seat(i, slot); before != "" {
		incumbent = b1JSON{"term_id": before, "term_version": 1}
		reason = "handoff"
	}
	issued := c.write(b1Write{owner, "offer.issue", path + "/offers", i["revision"].(string), b1JSON{"owner_term": b1Seat(i, "O"), "slot": slot, "incumbent": incumbent, "reason_code": reason, "replace": nil}}, 201)
	o := "/offers/" + issued["offer_id"].(string)
	c.write(b1Write{join, "offer.apply", "/offers/apply", "", b1JSON{"token": issued["fragment"]}}, 200)
	applied := c.get(join, o, 200)
	c.write(b1Write{owner, "offer.verify", o + "/verify", fmt.Sprint("F", applied["version"]), b1JSON{"owner_term": b1Seat(i, "O"), "applicant_ref": applied["applicant_ref"], "slot": slot, "check_code": applied["check_code"]}}, 200)
	verified := c.get(join, o, 200)
	c.write(b1Write{join, "offer.accept", o + "/accept", fmt.Sprint("F", verified["version"]), b1JSON{"slot": slot, "brief_ref": verified["brief_ref"], "effects_ref": verified["effects_ref"]}}, 200)
}

func (c *b1Client) child(parent, author string, n int) string {
	c.t.Helper()
	group := c.get("B", parent+"/parts", 200)
	part := b1Row(group, "items", n)
	w := b1Write{"B", "part.child", parent + "/parts/" + part["part_id"].(string) + "/children", group["revision"].(string), b1JSON{"lead_term": group["lead_term"], "generation": part["generation"], "draft": b1Brief("child-private-"+author, "scope"), "purpose": "deliver to coordinator", "accept_dual_role": true}}
	result := c.write(w, 201)
	p := "/items/" + result["child_id"].(string)
	i := c.get("B", p, 200)
	require.Equal(c.t, "request", i["mode"])
	require.Equal(c.t, "assignable", i["policy"])
	require.NotEqual(c.t, b1Seat(i, "O"), b1Seat(i, "R1"))
	require.NotEmpty(c.t, b1Seat(i, "R1"))
	c.get("A", p, 404)
	c.get("E", p, 404)
	c.assign(p, "B", author, "L")
	return p
}

func b1Span(start, end int) b1JSON {
	return b1JSON{"field": "summary", "criterion_id": nil, "start": start, "end": end}
}

func (c *b1Client) draft(path, author, summary string, ext b1JSON) b1JSON {
	c.t.Helper()
	work := c.get(author, path+"/work", 200)
	findings := []any{}
	for _, criterion := range work["criteria"].([]any) {
		findings = append(findings, b1JSON{"criterion_id": criterion.(b1JSON)["id"], "result": "met", "evidence": "evidence-private-" + author, "evidence_ref": nil})
	}
	return b1JSON{"summary": summary, "findings": findings, "source_ref": nil, "extensions": ext}
}

func (c *b1Client) childDraft(path, author string, grant bool) b1JSON {
	view := c.get(author, path+"/parts", 200)["child"].(b1JSON)
	ranges := []any{}
	if grant {
		ranges = append(ranges, b1Span(4, 6))
	}
	return c.draft(path, author, "e\u0301\r\n仓"+author+"仓"+author+"-private-"+author, b1JSON{"assembly": b1JSON{"link_ref": view["link_ref"], "ranges": ranges, "sole_author": grant, "can_disclose": grant}})
}

func (c *b1Client) preview(path, author string, draft b1JSON, want ...int) b1Write {
	c.t.Helper()
	i := c.get(author, path, 200)
	input := b1JSON{"lead_term": b1Seat(i, "L"), "draft": draft}
	p := c.write(b1Write{author, "delivery.preview", path + "/previews", i["revision"].(string), input}, want...)
	input["preview_id"] = p["preview_id"]
	input["confirmation"] = p["confirmation"]
	return b1Write{author, "delivery.submit", path + "/deliveries", i["revision"].(string), input}
}

func (c *b1Client) decide(path, reviewer string, d b1JSON, outcome string) {
	c.t.Helper()
	q := path + "/reviews/" + d["review_id"].(string)
	detail := c.get(reviewer, q, 200)
	ids := []any{}
	for _, row := range detail["findings"].([]any) {
		ids = append(ids, row.(b1JSON)["criterion_id"])
	}
	var reason any
	if outcome == "changes_requested" {
		reason = "check again"
		ids = ids[len(ids)-1:]
	}
	c.write(b1Write{reviewer, "review.decide", q + "/decision", detail["revision"].(string), b1JSON{"base": detail["base"], "decision": b1JSON{"outcome": outcome, "criterion_ids": ids, "reason": reason}}}, 200)
}

func (c *b1Client) assembly(parent string, slots ...int) b1Write {
	c.t.Helper()
	view := c.get("B", parent+"/parts", 200)
	selections := []any{}
	for _, idx := range slots {
		row := b1Row(view, "items", idx)
		selections = append(selections, b1JSON{"part_id": row["part_id"], "generation": row["generation"], "delivery_id": row["candidate"].(b1JSON)["delivery_id"], "purpose": "inspection", "ranges": []any{b1Span(4, 6)}})
	}
	return b1Write{"B", "assembly.create", parent + "/assemblies", view["revision"].(string), b1JSON{"lead_term": view["lead_term"], "target_version": view["next_version"], "draft": c.draft(parent, "B", "parent-witness", b1JSON{}), "selections": selections}}
}

func (c *b1Client) current(parent string) b1JSON {
	c.t.Helper()
	assembly, _ := c.get("B", parent+"/assemblies/current", 200)["assembly"].(b1JSON)
	return assembly
}

func (c *b1Client) request(parent string, slots ...int) {
	c.t.Helper()
	d := c.current(parent)
	parts := []any{}
	for _, idx := range slots {
		parts = append(parts, b1Row(d, "selections", idx)["part_id"])
	}
	view := c.get("B", parent+"/parts", 200)
	c.write(b1Write{"B", "assembly.request", "/assemblies/" + d["draft_id"].(string) + "/request-consent", fmt.Sprint("A", d["version"]), b1JSON{"lead_term": view["lead_term"], "content_rev": d["content_rev"], "part_ids": parts}}, 200)
}

func (c *b1Client) consent(actor, kind string) b1Write {
	c.t.Helper()
	rows := c.get(actor, "/inclusions?view=mine", 200)["items"].([]any)
	for _, row := range rows {
		k := row.(b1JSON)
		if k["state"] != "proposed" && k["state"] != "agreed" {
			continue
		}
		p := "/inclusions/" + k["inclusion_id"].(string)
		view := c.get(actor, p, 200)
		disclosure := view["disclosure"].(b1JSON)
		raw, _ := json.Marshal(disclosure)
		other := "仓D"
		if actor == "D" {
			other = "仓H"
		}
		require.Contains(c.t, string(raw), "仓"+actor)
		for _, forbidden := range []string{other, "private-", "parent-witness", "child_id", "delivery_id", "source_ref", "item_id"} {
			require.NotContains(c.t, string(raw), forbidden)
		}
		c.get("E", p, 404)
		return b1Write{actor, "inclusion." + kind, p + "/" + kind, fmt.Sprint("K", view["version"]), b1JSON{"draft_id": disclosure["draft_id"], "content_rev": disclosure["content_rev"], "disclosure_ref": disclosure["disclosure_ref"]}}
	}
	c.t.Fatalf("missing active permission for %s", actor)
	return b1Write{}
}

func (c *b1Client) ready(parent string) b1JSON {
	c.t.Helper()
	d := c.current(parent)
	require.Equal(c.t, "ready", d["state"])
	draft := d["draft"].(b1JSON)
	require.NotNil(c.t, d["submission"])
	draft["extensions"].(b1JSON)["assembly"] = d["submission"]
	return draft
}

func (c *b1Client) race(w1, w2 b1Write) []int {
	c.t.Helper()
	jobs := []b1Write{w1, w2}
	barrier := make(chan struct{})
	done := make(chan int, 2)
	for n, w := range jobs {
		code, ticket := c.issue(w)
		c.check(w.kind+" concurrent ticket", code, ticket, 201)
		go func() {
			<-barrier
			status, _ := c.execute(n, w, ticket["key"].(string))
			done <- status
		}()
	}
	close(barrier)
	results := []int{<-done, <-done}
	sort.Ints(results)
	return results
}

func (c *b1Client) submitChild(parent, actor string, index int, accept bool) (string, b1JSON) {
	c.t.Helper()
	child := c.child(parent, actor, index)
	w := c.preview(child, actor, c.childDraft(child, actor, true), 201)
	d := c.write(w, 201)
	if accept {
		c.decide(child, "B", d, "accepted")
	}
	return child, d
}

func TestPartsTwoAuthorsHTTP(t *testing.T) {
	for _, order := range []string{"DH", "HD"} {
		t.Run(order, func(t *testing.T) {
			c := b1Start(t)
			parent := c.parent(2)
			c.submitChild(parent, "D", 0, true)
			child, second := c.submitChild(parent, "H", 1, false)
			masked := c.get("A", parent+"/parts", 200)
			require.Nil(t, b1Row(masked, "items", 0)["candidate"])
			require.Nil(t, b1Row(masked, "items", 0)["child_id"])
			c.get("C", parent+"/parts", 404)
			c.get("D", parent, 404)
			c.get("A", parent+"/assemblies/current", 404)
			c.preview(parent, "B", c.draft(parent, "B", "manual bypass", b1JSON{}), 409, 422)
			c.write(c.assembly(parent, 0), 409, 422)
			duplicate := c.assembly(parent, 0, 0)
			c.write(duplicate, 409, 422)
			wrongPosition := c.assembly(parent, 0, 1)
			b1Row(wrongPosition.input, "selections", 0)["ranges"] = []any{b1Span(2, 4)}
			c.write(wrongPosition, 409, 422)
			assembly := c.assembly(parent, 0, 1)
			require.Equal(t, []int{201, 409}, c.race(assembly, assembly))
			draft := c.current(parent)
			require.Equal(t, "editing", draft["state"])
			c.request(parent, 0, 1)
			for _, name := range order {
				w := c.consent(string(name), "agree")
				bad := w
				bad.input = b1JSON{"draft_id": draft["draft_id"], "content_rev": w.input["content_rev"], "disclosure_ref": "stale"}
				c.write(bad, 409, 422)
				c.write(w, 200)
			}
			require.Nil(t, c.current(parent)["submission"])
			c.decide(child, "B", second, "accepted")
			current := c.ready(parent)
			submit := c.preview(parent, "B", current, 201)
			revoke := c.consent("D", "revoke")
			c.write(revoke, 200)
			c.write(submit, 409, 410)
			require.Zero(t, c.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND state='consumed'", draft["draft_id"]))
			require.Equal(t, 1, c.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND state='agreed'", draft["draft_id"]))
			c.request(parent, 0)
			c.write(c.consent("D", "agree"), 200)
			c.preview(parent, "B", current, 409, 422)
			fresh := c.ready(parent)
			changed := c.ready(parent)
			changed["summary"] = "one more word"
			c.preview(parent, "B", changed, 409, 422)
			submit = c.preview(parent, "B", fresh, 201)
			revoke = c.consent("H", "revoke")
			got, ticket := c.issue(revoke)
			c.check("revoke ticket", got, ticket, 201)
			d := c.write(submit, 201)
			got, result := c.execute(0, revoke, ticket["key"].(string))
			c.check("revoke after consumption", got, result, 409, 410)
			require.Nil(t, c.current(parent))
			require.Equal(t, 2, c.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND state='consumed'", draft["draft_id"]))
			view := c.get("C", parent+"/deliveries/"+d["delivery_id"].(string), 200)
			all, _ := json.Marshal(view["contributions"])
			for _, v := range []string{"仓D", "仓H"} {
				require.Contains(t, string(all), v)
			}
			for _, v := range []string{"private-", "child_id", "delivery_id", "term_id", "run_id", "candidate", "source_ref", "file_id", "draft_id"} {
				require.NotContains(t, string(all), v)
			}
			require.Len(t, view["contributions"], 2)
			c.get("D", parent+"/deliveries/"+d["delivery_id"].(string), 404)
			c.decide(parent, "C", d, "accepted")
			require.Equal(t, "accepted", c.get("A", parent, 200)["state"])
			for _, name := range []string{"D", "H"} {
				for _, v := range c.get(name, "/inclusions?view=mine", 200)["items"].([]any) {
					closed := v.(b1JSON)
					receipt := c.get(name, "/inclusions/"+closed["inclusion_id"].(string), 200)
					require.Nil(t, receipt["disclosure"])
					require.NotContains(t, receipt, "item_id")
				}
			}
		})
	}
}

func TestPartsChildProtectionAndSeparationHTTP(t *testing.T) {
	c := b1Start(t)
	parent := c.parent(1)
	child := c.child(parent, "D", 0)
	item := c.get("B", child, 200)
	owner := b1Seat(item, "O")
	c.write(b1Write{"B", "offer.issue", child + "/offers", item["revision"].(string), b1JSON{"owner_term": owner, "slot": "R1", "incumbent": b1JSON{"term_id": b1Seat(item, "R1"), "term_version": 1}, "reason_code": "handoff", "replace": nil}}, 403, 409, 422)
	c.write(b1Write{"D", "part.create", child + "/parts", item["revision"].(string), b1JSON{"lead_term": b1Seat(item, "L"), "criterion_ids": []any{b1Row(item["brief"].(b1JSON), "criteria", 0)["id"]}, "requirement": "nested"}}, 403, 409, 422)
	bad := c.childDraft(child, "D", true)
	bad["extensions"].(b1JSON)["assembly"].(b1JSON)["sole_author"] = false
	c.preview(child, "D", bad, 422)
	preview := c.preview(child, "D", c.childDraft(child, "D", true), 201)
	c.assign(parent, "A", "E", "L")
	denied := c.write(preview, 409)
	require.Equal(t, "part_detached", denied["error"].(b1JSON)["details"].(b1JSON)["reason"])
	require.Zero(t, c.count("SELECT count(*) FROM work_deliveries WHERE item_id=$1", strings.TrimPrefix(child, "/items/")))
	read := c.get("D", child+"/parts", 200)
	require.Equal(t, "detached", read["child"].(b1JSON)["state"])
	c.get("E", child, 404)
	next := b1Row(c.get("E", parent+"/parts", 200), "items", 0)
	require.Equal(t, "missing", next["status"])
	require.Nil(t, next["child_id"])
	require.Equal(t, float64(2), next["generation"])
	now := c.get("B", child, 200)
	c.write(b1Write{"D", "blocker.open", child + "/blockers", now["revision"].(string), b1JSON{"lead_term": b1Seat(now, "L"), "mode": "ask_owner", "kind": "material", "text": "private-question"}}, 409)
	c.write(b1Write{"B", "part.purpose", child + "/standalone-purpose", now["revision"].(string), b1JSON{"owner_term": owner, "purpose": "independent result"}}, 200)
	unconfirmed := c.get("D", child, 200)
	denied = c.write(b1Write{"D", "delivery.preview", child + "/previews", unconfirmed["revision"].(string), b1JSON{"lead_term": b1Seat(unconfirmed, "L"), "draft": c.childDraft(child, "D", false)}}, 409)
	require.Equal(t, "part_detached", denied["error"].(b1JSON)["details"].(b1JSON)["reason"])
	read = c.get("D", child+"/parts", 200)
	view := read["child"].(b1JSON)
	c.write(b1Write{"D", "part.confirm", child + "/confirm-standalone", read["revision"].(string), b1JSON{"lead_term": read["lead_term"], "purpose_ref": view["purpose_ref"], "link_ref": view["link_ref"]}}, 200)
	c.preview(child, "D", c.childDraft(child, "D", true), 409, 422)
	d := c.write(c.preview(child, "D", c.childDraft(child, "D", false), 201), 201)
	c.decide(child, "B", d, "accepted")
	require.Equal(t, "accepted", c.get("B", child, 200)["state"])
	c.get("E", child, 404)
	c.assign(parent, "A", "B", "L")
	require.Nil(t, b1Row(c.get("B", parent+"/parts", 200), "items", 0)["child_id"])
}

func TestPartsDraftIdentityAndMuteHTTP(t *testing.T) {
	c := b1Start(t)
	parent := c.parent(2)
	c.submitChild(parent, "D", 0, true)
	c.submitChild(parent, "H", 1, true)
	create := c.assembly(parent, 0, 1)
	first := c.write(create, 201)
	c.request(parent, 0, 1)
	c.write(c.consent("D", "agree"), 200)
	stale := c.consent("H", "agree")
	edit := c.assembly(parent, 0, 1)
	edit.kind = "assembly.edit"
	edit.route = "/assemblies/" + first["draft_id"].(string)
	d := c.current(parent)
	edit.condition = fmt.Sprint("A", d["version"])
	same := c.write(edit, 200)
	require.Equal(t, d["content_rev"], same["content_rev"])
	require.Equal(t, d["version"], same["version"])
	edit.input["draft"].(b1JSON)["summary"] = "altered-witness"
	changed := c.write(edit, 200)
	require.Equal(t, d["content_rev"].(float64)+1, changed["content_rev"])
	c.write(stale, 409, 410)
	require.Zero(t, c.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND state IN ('agreed','proposed')", d["draft_id"]))
	c.request(parent, 0, 1)
	decline := c.consent("H", "decline")
	decline.input["mute"] = true
	c.write(decline, 200)
	d = c.current(parent)
	input := b1JSON{"lead_term": create.input["lead_term"], "content_rev": d["content_rev"], "part_ids": []any{b1Row(d, "selections", 1)["part_id"]}}
	c.write(b1Write{"B", "assembly.request", edit.route + "/request-consent", fmt.Sprint("A", d["version"]), input}, 409)
	delete(input, "part_ids")
	c.write(b1Write{"B", "assembly.abandon", edit.route + "/abandon", fmt.Sprint("A", d["version"]), input}, 200)
	require.Nil(t, c.current(parent))
	newDraft := c.write(c.assembly(parent, 0, 1), 201)
	require.NotEqual(t, first["draft_id"], newDraft["draft_id"])
	c.write(stale, 409, 410)
	require.Nil(t, c.current(parent)["submission"])
}

func TestPartsAuthorLossAndRecusalHTTP(t *testing.T) {
	for _, scenario := range []string{"author loss while editing", "pending child rejected", "author as reviewer", "reviewer changed", "source removed"} {
		t.Run(scenario, func(t *testing.T) {
			c := b1Start(t)
			parent := c.parent(1)
			child, delivery := c.submitChild(parent, "D", 0, scenario != "pending child rejected")
			if scenario == "author as reviewer" {
				c.assign(parent, "A", "D", "R1")
				c.write(c.assembly(parent, 0), 409)
				c.assign(parent, "A", "E", "R1")
				c.write(c.assembly(parent, 0), 201)
				c.request(parent, 0)
				return
			}
			draft := c.write(c.assembly(parent, 0), 201)
			switch scenario {
			case "author loss while editing":
				i := c.get("D", child, 200)
				lead := b1Seat(i, "L")
				c.write(b1Write{"D", "term.end", child + "/terms/" + lead + "/end", "T1", b1JSON{"actor_term": lead, "reason_code": "leave"}}, 200)
			case "pending child rejected":
				c.request(parent, 0)
				c.write(c.consent("D", "agree"), 200)
				c.decide(child, "B", delivery, "changes_requested")
			case "reviewer changed":
				c.request(parent, 0)
				c.write(c.consent("D", "agree"), 200)
				prior := c.ready(parent)
				c.assign(parent, "A", "E", "R1")
				c.preview(parent, "B", prior, 409, 422)
				changed := c.current(parent)
				require.Greater(t, changed["content_rev"].(float64), draft["content_rev"].(float64))
				require.Nil(t, changed["submission"])
				c.request(parent, 0)
				c.write(c.consent("D", "agree"), 200)
				c.preview(parent, "B", c.ready(parent), 201)
				return
			case "source removed":
				_, err := c.pool.Exec(t.Context(), "UPDATE work_items SET closed_at=clock_timestamp()-interval '91 days',body_until=clock_timestamp()-interval '1 day' WHERE id=$1", strings.TrimPrefix(child, "/items/"))
				require.NoError(t, err)
			}
			require.Nil(t, c.current(parent))
			require.Zero(t, c.count("SELECT count(*) FROM assembly_selections WHERE draft_id=$1", draft["draft_id"]))
			require.Zero(t, c.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND state IN ('agreed','proposed')", draft["draft_id"]))
		})
	}
}

func TestPartsTimeAfterLockHTTP(t *testing.T) {
	c := b1Start(t)
	parent := c.parent(2)
	c.submitChild(parent, "D", 0, true)
	c.submitChild(parent, "H", 1, true)
	d := c.write(c.assembly(parent, 0, 1), 201)
	c.request(parent, 0, 1)
	c.write(c.consent("D", "agree"), 200)
	c.write(c.consent("H", "agree"), 200)
	submit := c.preview(parent, "B", c.ready(parent), 201)
	code, ticket := c.issue(submit)
	c.check("before expiry", code, ticket, 201)
	tx, err := c.pool.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(t.Context(), "SELECT id FROM work_items WHERE id=$1 FOR UPDATE", strings.TrimPrefix(parent, "/items/"))
	require.NoError(t, err)
	_, err = tx.Exec(t.Context(), "UPDATE inclusions SET expires_at=clock_timestamp()+interval '140 milliseconds' WHERE draft_id=$1 AND author_id=$2", d["draft_id"], c.users["D"])
	require.NoError(t, err)
	done := make(chan int, 1)
	go func() { status, _ := c.execute(1, submit, ticket["key"].(string)); done <- status }()
	_, err = tx.Exec(t.Context(), "SELECT pg_sleep(0.25)")
	require.NoError(t, err)
	require.NoError(t, tx.Commit(t.Context()))
	require.Contains(t, []int{409, 410}, <-done)
	require.Nil(t, c.current(parent)["submission"])
	require.Equal(t, 1, c.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND state='agreed'", d["draft_id"]))
	require.Zero(t, c.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND state='consumed'", d["draft_id"]))
	var before, after time.Time
	read := func(out *time.Time) {
		require.NoError(t, c.pool.QueryRow(t.Context(), "SELECT expires_at FROM inclusions WHERE draft_id=$1 AND author_id=$2 AND state='agreed'", d["draft_id"], c.users["H"]).Scan(out))
	}
	read(&before)
	c.request(parent, 0)
	c.write(c.consent("D", "agree"), 200)
	read(&after)
	require.Equal(t, before, after)
	c.write(c.preview(parent, "B", c.ready(parent), 201), 201)
}

func TestPartsDiscussionHTTP(t *testing.T) {
	c := b1Start(t)
	parent := c.parent(0)
	d := c.write(c.preview(parent, "B", c.draft(parent, "B", "version one", b1JSON{}), 201), 201)
	i := c.get("A", parent, 200)
	k1 := b1Row(i["brief"].(b1JSON), "criteria", 0)["id"]
	k2 := b1Row(i["brief"].(b1JSON), "criteria", 1)["id"]
	path := parent + "/deliveries/" + d["delivery_id"].(string) + "/comments"
	lead, owner, reviewer := b1Seat(i, "L"), b1Seat(i, "O"), b1Seat(i, "R1")
	newComment := b1Write{"A", "comment.create", path, "C0", b1JSON{"actor_term": owner, "criterion_id": k1, "reply_to": nil, "text": "first observation", "mentions": []any{reviewer}}}
	c.get("D", path, 404)
	comment := c.write(newComment, 201)
	root := comment["comment_id"].(string)
	reply := b1Write{"B", "comment.create", path, "C1", b1JSON{"actor_term": lead, "criterion_id": k2, "reply_to": root, "text": "correction", "mentions": []any{}}}
	c.write(reply, 404, 409, 422)
	reply.input["criterion_id"] = k1
	reply.input["mentions"] = []any{uuid.NewString()}
	c.write(reply, 404, 409, 422)
	reply.input["mentions"] = []any{owner, owner}
	c.write(reply, 422)
	reply.input["mentions"] = []any{owner}
	c.write(reply, 201)
	c.write(reply, 409)
	thread := c.get("C", path, 200)["items"].([]any)
	require.Len(t, thread, 2)
	c.write(b1Write{"C", "comment.resolve", path + "/" + root + "/resolve", "C2", b1JSON{"actor_term": reviewer}}, 403, 404)
	resolved := c.write(b1Write{"B", "comment.resolve", path + "/" + root + "/resolve", "C2", b1JSON{"actor_term": lead}}, 200)
	require.Equal(t, true, resolved["resolved"])
	require.Equal(t, i["revision"], c.get("A", parent, 200)["revision"])
	c.decide(parent, "C", d, "changes_requested")
	c.assign(parent, "A", "E", "R1")
	c.get("C", path, 404)
	c.get("E", path, 404)
	for _, value := range c.get("A", path, 200)["items"].([]any) {
		require.NotContains(t, value.(b1JSON)["mentions"], reviewer)
	}
	next := c.write(c.preview(parent, "B", c.draft(parent, "B", "version two", b1JSON{}), 201), 201)
	reply.route = parent + "/deliveries/" + next["delivery_id"].(string) + "/comments"
	c.write(reply, 404, 409, 422)
	c.decide(parent, "E", next, "accepted")
	c.write(newComment, 403, 409)
	require.Len(t, c.get("A", path, 200)["items"], 2)
	_, err := c.pool.Exec(t.Context(), "UPDATE work_items SET body_until=clock_timestamp() WHERE id=$1", strings.TrimPrefix(parent, "/items/"))
	require.NoError(t, err)
	c.get("A", path, 410)
	c.get("C", path, 404)
	require.Zero(t, c.count("SELECT count(*) FROM work_comments WHERE delivery_id=$1", d["delivery_id"]))
}

func TestPartsOptionalSeatAndDetachmentHTTP(t *testing.T) {
	c := b1Start(t)
	parent := c.parent(0)
	i := c.get("B", parent, 200)
	partDraft := b1JSON{"lead_term": b1Seat(i, "L"), "criterion_ids": []any{b1Row(i["brief"].(b1JSON), "criteria", 0)["id"]}, "requirement": "optional"}
	w := b1Write{"B", "part.create", parent + "/parts", i["revision"].(string), partDraft}
	p := c.write(w, 201)
	child, submitted := c.submitChild(parent, "D", 0, false)
	c.write(c.assembly(parent, 0), 201)
	c.preview(parent, "B", c.draft(parent, "B", "bypass optional draft", b1JSON{}), 409)
	view := c.get("B", parent+"/parts", 200)
	c.write(b1Write{"B", "part.detach", parent + "/parts/" + p["part_id"].(string) + "/detach", view["revision"].(string), b1JSON{"lead_term": view["lead_term"], "generation": p["generation"]}}, 200)
	require.Nil(t, c.current(parent))
	require.Equal(t, "detached", c.get("B", child+"/parts", 200)["child"].(b1JSON)["state"])
	c.decide(child, "B", submitted, "accepted")
	require.Equal(t, "accepted", c.get("D", child, 200)["state"])
	parentDelivery := c.write(c.preview(parent, "B", c.draft(parent, "B", "optional has ended", b1JSON{}), 201), 201)
	c.decide(parent, "C", parentDelivery, "accepted")
	_, err := c.pool.Exec(t.Context(), "UPDATE work_items SET closed_at=clock_timestamp()-interval '366 days', body_until=clock_timestamp()-interval '276 days', hold_until=clock_timestamp()-interval '1 day' WHERE id=$1", strings.TrimPrefix(parent, "/items/"))
	require.NoError(t, err)
	c.get("B", parent, 404)
	c.get("D", child+"/deliveries/"+submitted["delivery_id"].(string), 200)
	require.Zero(t, c.count("SELECT count(*) FROM part_links WHERE child_id=$1", strings.TrimPrefix(child, "/items/")))
}

func TestPartsExpirationAndClosingHTTP(t *testing.T) {
	for _, event := range []string{"editing expiry", "collecting expiry", "parent cancel", "parent freeze", "child author disabled", "recipient display"} {
		t.Run(event, func(t *testing.T) {
			c := b1Start(t)
			parent := c.parent(1)
			child, _ := c.submitChild(parent, "D", 0, true)
			d := c.write(c.assembly(parent, 0), 201)
			if event != "editing expiry" {
				c.request(parent, 0)
			}
			var err error
			switch event {
			case "editing expiry", "collecting expiry":
				_, err = c.pool.Exec(t.Context(), "UPDATE assembly_drafts SET created_at=created_at-interval '20 days',edited_at=edited_at-interval '20 days',expires_at=clock_timestamp() WHERE id=$1", d["draft_id"])
			case "parent cancel":
				i := c.get("A", parent, 200)
				c.write(b1Write{"A", "item.cancel", parent + "/cancel", i["revision"].(string), b1JSON{"owner_term": b1Seat(i, "O"), "reason_code": "no_longer_needed"}}, 200)
			case "parent freeze":
				_, err = c.pool.Exec(t.Context(), "UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", c.users["A"])
			case "child author disabled":
				_, err = c.pool.Exec(t.Context(), "UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", c.users["D"])
			case "recipient display":
				_, err = c.pool.Exec(t.Context(), "UPDATE users SET display_name='new display' WHERE id=$1", c.users["C"])
			}
			require.NoError(t, err)
			switch event {
			case "parent freeze", "parent cancel":
				require.Equal(t, "detached", c.get("B", child+"/parts", 200)["child"].(b1JSON)["state"])
			case "recipient display":
				require.Greater(t, c.current(parent)["content_rev"].(float64), d["content_rev"].(float64))
			default:
				require.Nil(t, c.current(parent))
			}
			require.Zero(t, c.count("SELECT count(*) FROM inclusions WHERE draft_id=$1 AND state IN ('proposed','agreed')", d["draft_id"]))
			if event != "recipient display" {
				require.Zero(t, c.count("SELECT count(*) FROM assembly_drafts WHERE id=$1 AND (draft IS NOT NULL OR content_ref IS NOT NULL)", d["draft_id"]))
			}
		})
	}
}
