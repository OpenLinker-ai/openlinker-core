package coreapi_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"mime"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/coreapi"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/migrationinit"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
)

const api = "/api/v1/collaboration"

type obj = map[string]any

type harness struct {
	pools                  [2]*pgxpool.Pool
	server                 [2]*httptest.Server
	gate                   [2]atomic.Pointer[transactionGate]
	client                 *http.Client
	root, build, pgVersion string
	schema                 int64
	config                 config.Config
}

type scenario struct {
	*harness
	clock              evidenceClock
	t                  *testing.T
	a, b, c, d         person
	id, code, briefRef string
	ids                []string
	terms              map[string]string
	aliases            map[string]string
	opNumber           int
	history            map[string]obj
	report             obj
	calls, snapshots   []obj
}

type person struct {
	alias, email, password, id, jwt, window string
	node                                    int
}

type request struct {
	actor                                       person
	method, path, condition, key, action, alias string
	body                                        obj
}

type reply struct {
	req            request
	status         int
	media, cache   string
	data           obj
	err            error
	sent, finished time.Time
}

type evidenceClock struct {
	start   time.Time
	elapsed func() time.Duration
}

func newEvidenceClock() evidenceClock {
	anchor := time.Now()
	return evidenceClock{start: anchor.UTC(), elapsed: func() time.Duration { return time.Since(anchor) }}
}

func (c evidenceClock) stamp() time.Time {
	return c.start.Add(c.elapsed())
}

func TestCollaborationEvidenceClock(t *testing.T) {
	start := time.Date(2026, 12, 26, 20, 24, 27, 52707000, time.UTC)
	elapsed := 688986 * time.Microsecond
	clock := evidenceClock{start: start, elapsed: func() time.Duration { return elapsed }}
	sent := clock.stamp()
	elapsed += 73 * time.Millisecond
	received := clock.stamp()
	if !sent.Equal(start.Add(688986*time.Microsecond)) || received.Sub(sent) != 73*time.Millisecond {
		t.Fatal("timestamps must use only the per-scenario elapsed time after the anchor")
	}
	live := newEvidenceClock()
	if live.start.IsZero() || live.stamp().Before(live.start) || live.stamp().Location() != time.UTC {
		t.Fatal("missing UTC anchor")
	}
}

func TestCollaborationDualCoreAuth(t *testing.T) {
	h := newHarness(t)
	h.start(t)
	s := &scenario{harness: h, t: t, clock: newEvidenceClock()}
	a := s.registerIdentity("A", 0)
	b := s.registerIdentity("B", 1)
	s.distinct("separate accounts", a.id, b.id)
	for _, u := range []person{a, b} {
		s.match(s.expect(s.send(u.get("/me").other()), 200), obj{"user_id": u.id, "email": u.email})
	}
	old := a
	s.changePassword(&a)
	s.expect(s.send(old.get("/me")), 401)
	s.expect(s.send(old.get("/me").other()), 401)
	a = s.loginIdentity(a)
	s.match(s.expect(s.send(a.get("/me").other()), 200), obj{"user_id": a.id})
	s.match(s.read(b, "/me"), obj{"user_id": b.id})
	var eligible int
	checkSQL(t, h.pools[1].QueryRow(t.Context(), "SELECT count(*) FROM work_accounts WHERE eligible AND user_id IN ($1,$2)", a.id, b.id).Scan(&eligible))
	s.equal("active collaboration accounts", eligible, 2)
	t.Logf("Core HTTP instances=2, schema=%d, API requests=%d, registered and eligible=%d, revoked session HTTP 401 on both", h.schema, len(s.calls), eligible)
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	h := &harness{root: os.Getenv("COLLABORATION_E2E_DIR"), client: &http.Client{
		Transport:     &http.Transport{MaxIdleConnsPerHost: 4},
		Timeout:       20 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
	h.pools, h.pgVersion = acceptancePools(t)
	ctx := t.Context()
	t.Cleanup(func() {
		h.client.CloseIdleConnections()
		for _, server := range h.server {
			if server != nil {
				server.Close()
			}
		}
	})
	executable, err := os.Executable()
	checkSQL(t, err)
	file, err := os.Open(executable)
	checkSQL(t, err)
	digest := sha256.New()
	_, err = io.Copy(digest, file)
	checkSQL(t, err)
	checkSQL(t, file.Close())
	h.build = hex.EncodeToString(digest.Sum(nil))
	t.Logf("PostgreSQL %s, independent pools, test binary sha256=%s", h.pgVersion, h.build)
	var installed bool
	checkSQL(t, h.pools[0].QueryRow(ctx, `SELECT to_regclass('public.work_items') IS NOT NULL AND to_regclass('public.work_mode') IS NOT NULL`).Scan(&installed))
	if !installed {
		t.Fatal("missing work_items or work_mode in DB_ACCEPT, apply the complete Core migration chain before acceptance")
	}
	var dirty bool
	checkSQL(t, h.pools[0].QueryRow(ctx, "SELECT version,dirty FROM schema_migrations").Scan(&h.schema, &dirty))
	if dirty || h.schema < 111 || h.schema != migrationinit.CoreVersion {
		t.Fatalf("Core migration mismatch, database=%d dirty=%v target=%d", h.schema, dirty, migrationinit.CoreVersion)
	}
	cfg := config.Config{
		Env: "test", JWTSecret: uuid.NewString(), JWTExpireHours: 2, WorkItemsMode: "on",
		AgentSharingMode: "off", WorkNoticesEnabled: false, WorkPilotUsers: "*", WorkBindingSecret: uuid.NewString(),
		RuntimeInvocationSigningKeyID: "current", RuntimeInvocationSigningSecret: uuid.NewString(),
		FrontendURL: "http://localhost:3001", APIURL: "http://localhost:8080",
	}
	h.config = cfg
	checkSQL(t, workauthority.BackfillAccounts(ctx, h.pools[0]))
	return h
}

func (h *harness) start(t *testing.T) {
	t.Helper()
	for i, pool := range h.pools {
		router := echo.New()
		router.HTTPErrorHandler = func(err error, c echo.Context) {
			if !c.Response().Committed {
				_ = httpx.SendError(c, err)
			}
		}
		nodeCfg := h.config
		coreapi.Register(t.Context(), router, pool, &nodeCfg, coreapi.Options{CoreInstanceID: uuid.New()})
		h.server[i] = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if barrier := h.gate[i].Load(); barrier != nil {
				r = r.WithContext(context.WithValue(r.Context(), gateKey{}, barrier))
			}
			router.ServeHTTP(w, r)
		}))
	}
	if h.server[0].URL == h.server[1].URL {
		t.Fatal("expected distinct HTTP instances")
	}
}

func (h *harness) scenario(t *testing.T, name, order string, run int) *scenario {
	t.Helper()
	s := &scenario{harness: h, t: t, terms: map[string]string{}, aliases: map[string]string{}, history: map[string]obj{}, clock: newEvidenceClock()}
	s.report = obj{
		"case": name, "combination": "M", "build": h.build, "order": order, "run": run,
		"pg_version": h.pgVersion, "schema": h.schema, "started": s.clock.start,
		"http_clock":     "monotonic_since_scenario_start",
		"http_instances": 2, "pg_pools": 2, "feature_set": []string{"work_items"},
		"repeat": "make collaboration-e2e",
	}
	t.Cleanup(func() {
		if h.root == "" {
			return
		}
		dir := filepath.Join(h.root, name, "M", h.build, order, fmt.Sprintf("%03d", run))
		checkSQL(t, os.MkdirAll(dir, 0700))
		s.report["passed"] = !t.Failed() && !t.Skipped() && len(s.snapshots) > 0
		s.report["finished"] = s.clock.stamp()
		s.report["http"] = s.calls
		s.report["database"] = s.snapshots
		f, err := os.OpenFile(filepath.Join(dir, "case.json"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		checkSQL(t, err)
		err = json.NewEncoder(f).Encode(s.report)
		checkSQL(t, f.Close())
		checkSQL(t, err)
	})
	var start obj
	checkSQL(t, h.pools[0].QueryRow(t.Context(), `SELECT jsonb_build_object(
        'db_time',clock_timestamp(),'mode',mode,'mode_epoch',mode_epoch,'notices',notices_enabled,
        'sources',sources_enabled,'p1_sources',p1_sources_enabled) FROM work_mode WHERE singleton`).Scan(&start))
	s.report["precondition"] = start
	s.match(start, obj{"mode": "on", "notices": false, "sources": false, "p1_sources": false})
	return s
}

func (s *scenario) equal(label string, got, want any) {
	s.t.Helper()
	a, err := json.Marshal(got)
	checkSQL(s.t, err)
	b, err := json.Marshal(want)
	checkSQL(s.t, err)
	if !bytes.Equal(a, b) {
		s.t.Fatalf("%s mismatch (%T, expected %T), HTTP step %d", label, got, want, len(s.calls))
	}
}

func (s *scenario) distinct(label string, a, b string) {
	s.t.Helper()
	if a == "" || b == "" || a == b {
		s.t.Fatalf("%s not distinct", label)
	}
}

func (s *scenario) match(actual, expected obj) {
	s.t.Helper()
	for k, v := range expected {
		got, ok := actual[k]
		if !ok {
			s.t.Fatalf("missing %s in response, step %d", k, len(s.calls))
		}
		s.equal(k, got, v)
	}
}

func (s *scenario) exact(row obj, fields ...string) {
	s.t.Helper()
	slices.Sort(fields)
	s.equal("closed object keys", slices.Sorted(maps.Keys(row)), fields)
}

func (s *scenario) absent(row obj, fields ...string) {
	s.t.Helper()
	for _, k := range fields {
		if _, ok := row[k]; ok {
			s.t.Fatalf("forbidden key %s, step %d", k, len(s.calls))
		}
	}
}

func (s *scenario) string(row obj, key string) string {
	s.t.Helper()
	value, ok := row[key].(string)
	if !ok || strings.TrimSpace(value) == "" {
		s.t.Fatalf("expected nonempty %s, step %d", key, len(s.calls))
	}
	return value
}

func (s *scenario) object(row obj, key string) obj {
	s.t.Helper()
	value, ok := row[key].(obj)
	if !ok {
		s.t.Fatalf("expected object %s, step %d", key, len(s.calls))
	}
	return value
}

func (s *scenario) rows(row obj, key string) []obj {
	s.t.Helper()
	list, ok := row[key].([]any)
	if !ok {
		s.t.Fatalf("expected array %s, step %d", key, len(s.calls))
	}
	result := make([]obj, len(list))
	for i, element := range list {
		result[i], ok = element.(obj)
		if !ok {
			s.t.Fatalf("expected object in %s", key)
		}
	}
	return result
}

func (s *scenario) noText(row obj, forbidden ...string) {
	s.t.Helper()
	data, err := json.Marshal(row)
	checkSQL(s.t, err)
	for _, v := range forbidden {
		if v != "" && bytes.Contains(data, []byte(v)) {
			s.t.Fatalf("restricted material visible at HTTP step %d", len(s.calls))
		}
	}
}

func (s *scenario) clone(row obj) obj {
	s.t.Helper()
	raw, err := json.Marshal(row)
	checkSQL(s.t, err)
	var result obj
	checkSQL(s.t, json.Unmarshal(raw, &result))
	return result
}

func (u person) get(path string) request {
	return request{actor: u, method: http.MethodGet, path: path}
}

func (r request) as(u person) request {
	r.actor = u
	return r
}

func (r request) other() request {
	r.actor.node = 1 - r.actor.node
	return r
}

func (s *scenario) send(r request) reply {
	out := reply{req: r, sent: s.clock.stamp()}
	prefix := api
	if strings.HasPrefix(r.path, "/auth/") || r.path == "/me/password" || r.path == "/me" {
		prefix = "/api/v1"
	}
	var body io.Reader
	if r.body != nil {
		raw, err := json.Marshal(r.body)
		if err != nil {
			out.err = err
			return out
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(s.t.Context(), r.method, s.server[r.actor.node].URL+prefix+r.path, body)
	if err != nil {
		out.err = err
		return out
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Origin", "http://localhost:3001")
	if r.body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if r.actor.jwt != "" {
		req.Header.Set("Authorization", "Bearer "+r.actor.jwt)
	}
	if r.key != "" {
		req.Header.Set("Idempotency-Key", r.key)
	}
	if prefix == api && r.method != http.MethodGet {
		req.Header.Set("X-Collaboration-Schema", "1")
	}
	if r.condition != "" {
		req.Header.Set("If-Match", strconv.Quote(r.condition))
	}
	res, err := s.client.Do(req)
	if err != nil {
		out.err = err
		return out
	}
	defer res.Body.Close()
	out.status = res.StatusCode
	out.cache = res.Header.Get("Cache-Control")
	out.media, _, _ = mime.ParseMediaType(res.Header.Get("Content-Type"))
	raw, err := io.ReadAll(io.LimitReader(res.Body, 4<<20))
	out.finished = s.clock.stamp()
	if err == nil && res.StatusCode != 204 {
		err = json.Unmarshal(raw, &out.data)
	}
	out.err = err
	return out
}

func routeLabel(path string) string {
	path, _, _ = strings.Cut(path, "?")
	parts := strings.Split(path, "/")
	for i, name := range parts {
		switch name {
		case "", "auth", "register", "login", "me", "password", "capabilities", "access", "terms", "end", "operations", "settle", "actions", "items", "creations", "publish", "cancel", "staffing", "take-review", "offers", "apply", "verify", "accept", "decline", "revoke", "work", "blockers", "answer", "resolve", "previews", "deliveries", "body", "reviews", "decision", "withdraw", "activity", "proofs", "notices", "eligible-runs":
		default:
			parts[i] = "{ref}"
		}
	}
	return strings.Join(parts, "/")
}

func safeFields(data obj) []string {
	fields := []string{}
	for k := range data {
		if len(k) > 48 || strings.Trim(k, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_0123456789") != "" {
			k = "redacted"
		}
		fields = append(fields, k)
	}
	slices.Sort(fields)
	return fields
}

func recordState(row, data obj, prefix string) {
	for _, field := range []string{"state", "stage", "outcome", "status", "void_reason"} {
		if v, ok := data[field].(string); ok {
			switch v {
			case "draft", "open", "working", "review", "accepted", "canceled", "committed", "rejected", "closed_unused", "issued", "applied", "verified", "item_closed", "changes_requested", "pending", "void", "withdrawn", "lead_ended", "reviewer_ended", "owner_lost", "item_canceled", "answered", "closed", "ended", "created", "located":
				row[prefix+field] = v
			}
		}
	}
	for _, field := range []string{"replayed", "frozen", "body_removed", "roles_ready", "may_prepare"} {
		if v, ok := data[field].(bool); ok {
			row[prefix+field] = v
		}
	}
	if list, ok := data["allowed_actions"].([]any); ok {
		row[prefix+"allowed_count"] = len(list)
	}
	if roles, ok := data["roles"].([]any); ok {
		seats := []string{}
		for _, role := range roles {
			if v, ok := role.(string); ok && (v == "O" || v == "L" || v == "R1") {
				seats = append(seats, v)
			}
		}
		row[prefix+"roles"] = seats
	}
}

func (s *scenario) expect(r reply, status ...int) obj {
	s.t.Helper()
	route := routeLabel(r.req.path)
	condition := r.req.condition
	if condition != "" && (len(condition) < 2 || len(condition) > 20 || !strings.Contains("JTFP", condition[:1]) || strings.Trim(condition[1:], "0123456789") != "") {
		s.t.Fatal("unexpected condition shape")
	}
	row := obj{
		"method": r.req.method, "route": route, "node": r.req.actor.node,
		"actor": r.req.actor.alias, "kind": r.req.action, "intent_alias": r.req.alias,
		"condition": condition, "input_fields": safeFields(r.req.body),
		"expected_http": status, "actual_http": r.status,
		"visible_fields": safeFields(r.data), "sent": r.sent, "received": r.finished,
	}
	recordState(row, r.data, "")
	if result, ok := r.data["result"].(obj); ok {
		row["result_fields"] = safeFields(result)
		recordState(row, result, "result_")
	}
	code := ""
	if problem, ok := r.data["error"].(obj); ok {
		code, _ = problem["code"].(string)
		if details, ok := problem["details"].(obj); ok {
			if v, ok := details["reason"].(string); ok {
				code = v
			}
		}
		if strings.Trim(code, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_0123456789") != "" || len(code) > 48 {
			code = "redacted"
		}
		row["error_class"] = code
	}
	s.calls = append(s.calls, row)
	if r.err != nil || !slices.Contains(status, r.status) {
		s.t.Fatalf("step %d, %s %s (%s) on Core %d: HTTP %d %s, expected %v, transport/decode %T",
			len(s.calls), r.req.method, route, r.req.action, r.req.actor.node, r.status, code, status, r.err)
	}
	if r.status != 204 && (r.media != "application/json" || r.data == nil) {
		s.t.Fatalf("missing JSON response on %s", route)
	}
	if !strings.HasPrefix(route, "/auth/") && route != "/me" && !strings.HasPrefix(route, "/me/") {
		directives := strings.Split(strings.ReplaceAll(strings.ToLower(r.cache), " ", ""), ",")
		if !slices.Contains(directives, "private") || !slices.Contains(directives, "no-store") {
			s.t.Fatalf("missing private, no-store on %s, HTTP %d", route, r.status)
		}
	}
	if r.status >= 400 && code == "" {
		s.t.Fatalf("missing structured error on %s", route)
	}
	return r.data
}

func (s *scenario) read(p person, path string) obj {
	s.t.Helper()
	return s.expect(s.send(p.get(path)), 200)
}

func (s *scenario) unavailable(p person, path string) {
	s.t.Helper()
	result := s.expect(s.send(p.get(path)), 404)
	s.exact(result, "error")
	problem := s.object(result, "error")
	s.equal("unavailable error", problem["code"], "unavailable")
	if _, ok := problem["details"]; ok {
		details := s.object(problem, "details")
		if len(details) != 0 {
			s.equal("no target details", details, obj{"reason": "unavailable"})
		}
	}
}

func (s *scenario) reason(response obj, why string) {
	s.t.Helper()
	s.match(s.object(s.object(response, "error"), "details"), obj{"reason": why})
}

func (s *scenario) register(alias string, node int) person {
	s.t.Helper()
	return s.identify(s.registerIdentity(alias, node))
}

func (s *scenario) registerIdentity(alias string, node int) person {
	s.t.Helper()
	u := person{alias: alias, node: node, email: uuid.NewString() + "@example.invalid", password: uuid.NewString()}
	data := s.expect(s.send(request{actor: u, method: "POST", path: "/auth/register",
		body: obj{"email": u.email, "password": u.password, "display_name": "巡检" + alias}}), 201)
	u.id = s.string(data, "user_id")
	u.jwt = s.string(data, "jwt")
	return u
}

func (s *scenario) identify(u person) person {
	s.t.Helper()
	caps := s.read(u, "/capabilities")
	s.match(caps, obj{"schema": 1, "mode": "on", "features": []string{"items"}})
	s.string(caps, "account_ref")
	s.string(caps, "deployment")
	u.window = s.string(caps, "intent_window")
	return u
}

func (s *scenario) login(u person) person {
	s.t.Helper()
	return s.identify(s.loginIdentity(u))
}

func (s *scenario) loginIdentity(u person) person {
	s.t.Helper()
	u.node = 1 - u.node
	u.jwt = ""
	data := s.expect(s.send(request{actor: u, method: "POST", path: "/auth/login", body: obj{"email": u.email, "password": u.password}}), 200)
	s.equal("stable login identity", data["user_id"], u.id)
	u.jwt = s.string(data, "jwt")
	return u
}

func (s *scenario) changePassword(u *person) {
	s.t.Helper()
	next := uuid.NewString()
	s.expect(s.send(request{actor: *u, method: "POST", path: "/me/password", body: obj{
		"current_password": u.password, "new_password": next, "new_password_confirm": next,
	}}), 204)
	u.password = next
}
