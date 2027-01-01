package collaboration

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"
)

type govProbe struct {
	t             *testing.T
	pool          *pgxpool.Pool
	cfg           *config.Config
	users, tokens [2]string
	api           [2]*echo.Echo
}

func govSite(t *testing.T) *govProbe {
	return govSiteModes(t, "NEXT_GOV_TEST_DATABASE_URL", "*", "desk:on,handover:on")
}

func govSiteModes(t *testing.T, variable, pilot, features string) *govProbe {
	t.Helper()
	dsn := os.Getenv(variable)
	if dsn == "" {
		t.Skip("requires dedicated " + variable)
	}
	for k, v := range map[string]string{"DATABASE_URL": dsn, "JWT_SECRET": id(), "WORK_ITEMS_MODE": "on", "WORK_PILOT_USERS": "*", "WORK_NEXT_PILOT_USERS": pilot, "WORK_NEXT_FEATURES": features, "WORK_BINDING_SECRET": id(), "FRONTEND_URL": "https://team.example.test"} {
		t.Setenv(k, v)
	}
	p := &govProbe{t: t}
	var e error
	p.cfg, e = config.Load()
	require.NoError(t, e)
	p.pool, e = pgxpool.New(t.Context(), dsn)
	require.NoError(t, e)
	t.Cleanup(p.pool.Close)
	var safe bool
	require.NoError(t, p.pool.QueryRow(t.Context(), "SELECT current_database() ~ '(_gov(_[a-z0-9_]+)?|_test)$'").Scan(&safe))
	require.True(t, safe)
	for n := range p.users {
		u := id()
		p.users[n] = u
		var version int64
		require.NoError(t, p.pool.QueryRow(t.Context(), "INSERT INTO users(id,email,display_name,password_hash) VALUES($1,$2,'governance','synthetic') RETURNING token_version", u, u+"@example.invalid").Scan(&version))
		p.tokens[n], e = auth.GenerateTokenWithVersion(u, p.cfg.JWTSecret, time.Hour, version)
		require.NoError(t, e)
	}
	for n := range p.api {
		h := NewHandler(p.pool, p.cfg, nil)
		require.NoError(t, h.Prepare(t.Context()))
		p.api[n] = echo.New()
		h.Register(p.api[n].Group("/api/v1"), auth.JWTMiddlewareWithUserStatus(p.cfg.JWTSecret, auth.NewDBUserStatusChecker(p.pool)))
		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(func() {
			cancel()
			_, err := p.pool.Exec(context.Background(), "DELETE FROM work_next_instances WHERE instance_id=$1", h.NextInstanceID())
			require.NoError(t, err)
		})
		h.Start(ctx)
	}
	return p
}

func TestNextGovBeforeFirstEnrollment(t *testing.T) {
	p := govSiteModes(t, "NEXT_GOV_DORMANT_TEST_DATABASE_URL", "", "")
	var dormant bool
	require.NoError(t, p.pool.QueryRow(t.Context(), "SELECT NOT initialized FROM work_next_control WHERE singleton").Scan(&dormant))
	require.True(t, dormant)
	for n := range p.api {
		p.request(n, "/capabilities?schema=2", nil, 404)
		p.request(n, "/operations", nil, 503)
		p.request(n, "/desk", nil, 503)
		p.check(p.exchange(n, 0, "GET", "/capabilities?schema=2", nil, "", "", func(h http.Header) {
			h.Set("Origin", "https://foreign.example.test")
		}), 403)
	}
	cfg := *p.cfg
	cfg.WorkNextPilotUsers, cfg.WorkNextFeatures = "*", "desk:on"
	server := echo.New()
	handler := NewHandler(p.pool, &cfg, nil)
	handler.Register(server.Group("/api/v1"), auth.JWTMiddlewareWithUserStatus(cfg.JWTSecret, auth.NewDBUserStatusChecker(p.pool)))
	p.api[1] = server
	p.request(1, "/capabilities?schema=2", nil, 503)
	require.NoError(t, handler.Prepare(t.Context()))
	ctx, cancel := context.WithCancel(t.Context())
	defer func() {
		cancel()
		end, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		require.NoError(t, handler.Retire(end))
	}()
	handler.StartManaged(ctx)
	p.request(1, "/capabilities?schema=2", nil, 200)
	p.request(0, "/capabilities?schema=2", nil, 503)
}

func (p *govProbe) exchange(n, actor int, method, path string, input []byte, key, revision string, customize func(http.Header)) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, "/api/v1/collaboration/next"+path, bytes.NewReader(input))
	req.Header.Set("Authorization", "Bearer "+p.tokens[actor])
	req.Header.Set("Origin", p.cfg.FrontendURL)
	req.Header.Set("X-Collaboration-Schema", "2")
	if method != "GET" {
		req.Header.Set("Content-Type", "application/json")
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	if revision != "" {
		req.Header.Set("If-Match", `"`+revision+`"`)
	}
	if customize != nil {
		customize(req.Header)
	}
	rec := httptest.NewRecorder()
	p.api[n].ServeHTTP(rec, req)
	return rec
}

func (p *govProbe) check(rec *httptest.ResponseRecorder, expected int) M {
	p.t.Helper()
	require.Equal(p.t, expected, rec.Code)
	require.Contains(p.t, rec.Header().Get("Cache-Control"), "no-store")
	var m M
	require.NoError(p.t, json.Unmarshal(rec.Body.Bytes(), &m))
	return m
}

func (p *govProbe) request(n int, path string, input M, want int) M {
	p.t.Helper()
	method := "GET"
	var payload []byte
	if input != nil {
		method = "POST"
		payload = canonical(input)
	}
	return p.check(p.exchange(n, 0, method, path, payload, "", "", nil), want)
}

func (p *govProbe) intent() string {
	p.t.Helper()
	window := obj(p.request(0, "/capabilities?schema=2", nil, 200), "intent_window")
	require.NotEmpty(p.t, str(window, "ref"))
	return str(window, "ref") + "." + id()
}

func TestNextGovDiscoveryAndBarrier(t *testing.T) {
	p := govSite(t)
	caps := p.request(0, "/capabilities?schema=2", nil, 200)
	require.Equal(t, int64(2), num(caps, "schema"))
	require.Equal(t, "on", obj(obj(caps, "features"), "desk")["mode"])
	require.Equal(t, "disabled", obj(obj(caps, "features"), "tracking")["mode"])
	other := p.check(p.exchange(1, 1, "GET", "/capabilities?schema=2", nil, "", "", nil), 200)
	require.NotEqual(t, caps["actor_epoch"], other["actor_epoch"])
	require.Equal(t, caps["deployment_ref"], other["deployment_ref"])
	require.False(t, strings.Contains(string(canonical(caps)), p.users[0]))
	p.request(0, "/capabilities?schema=2&schema=2", nil, 400)
	p.request(0, "/capabilities?schema=1", nil, 400)
	p.check(p.exchange(0, 0, "GET", "/capabilities?schema=2", nil, "", "", func(h http.Header) { h.Set("Origin", "https://wrong.example.test") }), 403)
	intent := p.intent()
	p.request(1, "/operations?intent_id="+intent, nil, 404)
	p.request(0, "/operations?intent_id="+intent+"&recent=1", nil, 400)
	blocked := p.request(1, "/operations/settle-intent", M{"intent_id": intent}, 200)
	require.Equal(t, "closed_unused", blocked["state"])
	require.NotContains(t, blocked, "key")
	require.Equal(t, blocked, p.request(0, "/operations/"+str(blocked, "op_ref")+"/settle", M{}, 200))
	require.Equal(t, blocked, p.request(0, "/operations?intent_id="+intent, nil, 200))
	p.check(p.exchange(1, 1, "GET", "/operations/"+str(blocked, "op_ref"), nil, "", "", nil), 404)
	p.check(p.exchange(1, 1, "POST", "/operations/settle-intent", canonical(M{"intent_id": intent}), "", "", nil), 404)
	p.request(0, "/operations", M{"schema": 2, "intent_id": intent, "kind": "desk.resume", "condition": "D1", "input": M{}, "target": M{"action_ref": id()}}, 409)
	var rows int
	require.NoError(t, p.pool.QueryRow(t.Context(), "SELECT count(*) FROM work_next_operations WHERE user_id=$1 AND op_ref=$2 AND key_digest IS NULL AND fingerprint IS NULL AND kind IS NULL", p.users[0], blocked["op_ref"]).Scan(&rows))
	require.Equal(t, 1, rows)
}
