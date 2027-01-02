package main

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
)

const (
	transportHosted = "https://hosted.example.test"
	transportSelf   = "https://core.example.test:8443"
	transportRoot   = "/api/v1/collaboration"
	transportChunk  = transportRoot + "/next/proposal-uploads/11111111-1111-4111-8111-111111111111/chunks/0"
)

func transportConfig(t *testing.T) *config.Config {
	t.Helper()
	t.Setenv("ENV", "production")
	t.Setenv("DATABASE_URL", "postgres://unused@localhost/unused")
	t.Setenv("JWT_SECRET", strings.Repeat("t", 48))
	t.Setenv("FRONTEND_URL", transportHosted)
	t.Setenv("WORK_LOGIN_ALLOWED_ORIGINS", transportSelf)
	t.Setenv("OAUTH_ALLOWED_FRONTEND_ORIGINS", "https://oauth.example.test,https://*.elsewhere.test")
	cfg, err := config.Load()
	require.NoError(t, err)
	return cfg
}

func transportGateway(t *testing.T, cfg *config.Config) *httptest.Server {
	t.Helper()
	e := newEcho(cfg)
	authn := auth.JWTMiddlewareWithUserStatus(cfg.JWTSecret, auth.NewDBUserStatusChecker(nil))
	api := e.Group("/api/v1")
	identity := auth.NewHandler(auth.NewService(nil, cfg.JWTSecret, time.Hour), cfg)
	identity.Register(api)
	identity.RegisterProtected(api, authn)
	collaboration.NewHandler(nil, cfg, nil).Register(api, authn)
	e.GET("/public-control", func(c echo.Context) error { return c.NoContent(http.StatusOK) })
	s := httptest.NewServer(e)
	t.Cleanup(s.Close)
	return s
}

func transportExchange(t *testing.T, s *httptest.Server, method, route, origin, requestMethod, requestHeaders string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, s.URL+route, nil)
	require.NoError(t, err)
	if origin != "" {
		req.Header.Set("Origin", origin)
	}
	if requestMethod != "" {
		req.Header.Set("Access-Control-Request-Method", requestMethod)
		req.Header.Set("Access-Control-Request-Headers", requestHeaders)
	} else {
		req.Header.Set("Authorization", "Bearer ol_user_synthetic")
		req.Header.Set("X-Collaboration-Schema", "2")
	}
	res, err := s.Client().Do(req)
	require.NoError(t, err)
	defer res.Body.Close()
	_, err = io.Copy(io.Discard, res.Body)
	require.NoError(t, err)
	return res
}

func transportTokens(headers http.Header, key string) []string {
	var out []string
	for _, value := range headers.Values(key) {
		for _, part := range strings.Split(value, ",") {
			out = append(out, strings.ToLower(strings.TrimSpace(part)))
		}
	}
	return out
}

func TestTransportProductionPreflight(t *testing.T) {
	s := transportGateway(t, transportConfig(t))
	for _, origin := range []string{transportHosted, transportSelf} {
		for _, tc := range []struct{ method, path, headers string }{
			{"GET", transportRoot + "/capabilities", "authorization"},
			{"GET", transportRoot + "/next/capabilities?schema=2", "authorization,x-collaboration-schema"},
			{"POST", transportRoot + "/next/operations", "authorization,content-type,x-collaboration-schema"},
			{"PATCH", transportRoot + "/next/assemblies/11111111-1111-4111-8111-111111111111", "authorization,content-type,idempotency-key,if-match,x-collaboration-schema"},
			{"PUT", transportChunk, "authorization,content-type,idempotency-key,if-match,x-collaboration-schema,x-collaboration-descriptor"},
		} {
			t.Run(origin+"/"+tc.method+tc.path, func(t *testing.T) {
				res := transportExchange(t, s, "OPTIONS", tc.path, origin, tc.method, tc.headers)
				require.Equal(t, 204, res.StatusCode)
				require.Equal(t, origin, res.Header.Get("Access-Control-Allow-Origin"))
				require.Equal(t, "true", res.Header.Get("Access-Control-Allow-Credentials"))
				require.Contains(t, transportTokens(res.Header, "Access-Control-Allow-Methods"), strings.ToLower(tc.method))
				allowed := transportTokens(res.Header, "Access-Control-Allow-Headers")
				require.Subset(t, allowed, strings.Split(tc.headers, ","))
				for _, h := range []string{"*", "cookie", "x-user-id", "x-login-ref", "x-forwarded-host"} {
					require.NotContains(t, allowed, h)
				}
				require.Subset(t, transportTokens(res.Header, "Vary"), []string{"origin", "access-control-request-method", "access-control-request-headers"})
				require.Equal(t, "private, no-store", res.Header.Get("Cache-Control"))
				require.Equal(t, "no-referrer", res.Header.Get("Referrer-Policy"))
				res = transportExchange(t, s, tc.method, tc.path, origin, "", "")
				require.Equal(t, 401, res.StatusCode)
				require.Equal(t, origin, res.Header.Get("Access-Control-Allow-Origin"))
				require.Equal(t, "true", res.Header.Get("Access-Control-Allow-Credentials"))
				require.Subset(t, transportTokens(res.Header, "Access-Control-Expose-Headers"), []string{"retry-after", "x-collaboration-schema", "content-disposition"})
				require.Equal(t, "private, no-store", res.Header.Get("Cache-Control"))
				require.Equal(t, "no-referrer", res.Header.Get("Referrer-Policy"))
			})
		}
	}
}

func TestTransportProductionOriginsAndMethods(t *testing.T) {
	cfg := transportConfig(t)
	s := transportGateway(t, cfg)
	for _, origin := range []string{"", "null", transportHosted + ".other.test", transportHosted + "/", "https://core.example.test",
		"http://localhost:3000", "https://oauth.example.test", "https://app.elsewhere.test", transportHosted + ", " + transportSelf} {
		res := transportExchange(t, s, "OPTIONS", transportChunk, origin, "PUT", "authorization")
		require.Empty(t, res.Header.Get("Access-Control-Allow-Origin"), origin)
		require.Empty(t, res.Header.Get("Access-Control-Allow-Credentials"), origin)
		res = transportExchange(t, s, "GET", transportRoot+"/next/capabilities?schema=2", origin, "", "")
		require.Empty(t, res.Header.Get("Access-Control-Allow-Origin"), origin)
		require.Empty(t, res.Header.Get("Access-Control-Allow-Credentials"), origin)
	}
	for _, tc := range []struct{ path, method, headers string }{
		{transportRoot + "/capabilities", "POST", "authorization"},
		{transportRoot + "/capabilities", "GET", "x-collaboration-descriptor"},
		{transportRoot, "GET", "authorization"},
		{transportRoot + "/unknown", "GET", "authorization"},
		{transportChunk, "DELETE", "authorization"},
		{transportChunk, "PUT", "authorization,x-login-ref"},
		{transportRoot + "/next/operations", "POST", "x-user-id"},
		{transportRoot + "/next/unknown", "PUT", "authorization"},
	} {
		res := transportExchange(t, s, "OPTIONS", tc.path, transportHosted, tc.method, tc.headers)
		if res.Header.Get("Access-Control-Allow-Origin") != "" && res.StatusCode/100 == 2 {
			methods, headers := transportTokens(res.Header, "Access-Control-Allow-Methods"), transportTokens(res.Header, "Access-Control-Allow-Headers")
			require.False(t, containsTransportTokens(methods, strings.ToLower(tc.method)) && containsTransportTokens(headers, tc.headers), tc.path)
		}
	}
	for _, path := range []string{"/public-control", transportRoot + "-public", "/api/v1/connection-links-public", "/api/v1/agent-runtime/runs/r/delegation-batches"} {
		res := transportExchange(t, s, "OPTIONS", path, transportSelf, "GET", "authorization")
		require.Empty(t, res.Header.Get("Access-Control-Allow-Origin"), path)
	}
	for _, cfg := range []*config.Config{{Env: "production"}, {Env: "production", FrontendURL: "https://*.example.test"}} {
		res := transportExchange(t, transportGateway(t, cfg), "OPTIONS", transportChunk, transportHosted, "PUT", "authorization")
		require.Empty(t, res.Header.Get("Access-Control-Allow-Origin"))
	}
	req, err := http.NewRequestWithContext(t.Context(), "OPTIONS", s.URL+transportChunk, nil)
	require.NoError(t, err)
	req.Header.Add("Origin", transportHosted)
	req.Header.Add("Origin", "https://other.test")
	req.Header.Set("Access-Control-Request-Method", "PUT")
	res, err := s.Client().Do(req)
	require.NoError(t, err)
	res.Body.Close()
	require.Empty(t, res.Header.Get("Access-Control-Allow-Origin"))
}

func TestTransportProductionRegisteredRoutes(t *testing.T) {
	s := transportGateway(t, transportConfig(t))
	e := s.Config.Handler.(*echo.Echo)
	reads, writes := 0, 0
	for _, route := range e.Routes() {
		if !strings.HasPrefix(route.Path, transportRoot+"/next/") || strings.Contains(route.Path, "*") {
			continue
		}
		switch route.Method {
		case "GET":
			reads++
		case "POST", "PATCH", "PUT":
			writes++
		default:
			continue
		}
		parts := strings.Split(route.Path, "/")
		for i, part := range parts {
			if part == ":index" {
				parts[i] = "0"
			} else if strings.HasPrefix(part, ":") {
				parts[i] = "11111111-1111-4111-8111-111111111111"
			}
		}
		headers := "authorization,content-type,x-collaboration-schema,idempotency-key,if-match"
		if route.Method == "PUT" && strings.Contains(route.Path, "/chunks/") {
			headers += ",x-collaboration-descriptor"
		}
		for _, site := range []string{transportHosted, transportSelf} {
			res := transportExchange(t, s, "OPTIONS", strings.Join(parts, "/"), site, route.Method, headers)
			require.Equal(t, 204, res.StatusCode, route.Path)
			require.Equal(t, site, res.Header.Get("Access-Control-Allow-Origin"), route.Path)
			require.Equal(t, route.Method, res.Header.Get("Access-Control-Allow-Methods"), route.Path)
			require.Subset(t, transportTokens(res.Header, "Access-Control-Allow-Headers"), strings.Split(headers, ","), route.Path)
			require.Equal(t, "private, no-store", res.Header.Get("Cache-Control"), route.Path)
		}
	}
	require.GreaterOrEqual(t, reads, 3)
	require.GreaterOrEqual(t, writes, 55)
	t.Logf("per origin %d registered reads and %d writes including operation controls", reads, writes)
	for _, control := range []string{"logout", "logout-all", "login-revocations/prepare", "login-revocations/consume"} {
		path := "/api/v1/auth/" + control
		for _, site := range []string{transportHosted, transportSelf} {
			res := transportExchange(t, s, "OPTIONS", path, site, "POST", "authorization,content-type")
			require.Equal(t, 204, res.StatusCode, path)
			require.Equal(t, site, res.Header.Get("Access-Control-Allow-Origin"), path)
			require.Equal(t, "POST", res.Header.Get("Access-Control-Allow-Methods"), path)
			require.Equal(t, "private, no-store", res.Header.Get("Cache-Control"), path)
		}
	}
}

func containsTransportTokens(values []string, tokens string) bool {
	for _, want := range strings.Split(tokens, ",") {
		found := false
		for _, actual := range values {
			found = found || actual == want
		}
		if !found {
			return false
		}
	}
	return true
}

func TestTransportProductionPrivateLogs(t *testing.T) {
	var logs bytes.Buffer
	original := log.Logger
	log.Logger = zerolog.New(&logs)
	t.Cleanup(func() { log.Logger = original })
	e := newEcho(transportConfig(t))
	e.POST("/api/v1/connection-links/:id/confirm", func(c echo.Context) error { return errors.New("sensitive-problem") })
	e.POST("/api/v1/runtime/delegation-authorizations/:ref/revoke", func(c echo.Context) error { return c.NoContent(204) })
	s := httptest.NewServer(e)
	t.Cleanup(s.Close)
	for _, path := range []string{
		"/api/v1/collaboration/next/operations/sensitive-value",
		"/api/v1/collaboration/device-observations",
		"/api/v1/connection-links/sensitive-id/confirm",
		"/api/v1/connection-links/sensitive-id/other",
		"/api/v1/runtime/delegation-authorizations/sensitive-ref/revoke",
		"/api/v1/runtime/delegation-options", "/api/v1/runtime/delegation-previews", "/api/v1/runtime/authorized-runs",
		"/api/v1/agent-runtime/runs/sensitive-run/delegation-batches",
		"/api/v1/agent-runtime/runs/sensitive-run/session-start",
		"/api/v1/agent-runtime/runs/sensitive-run/readonly-inputs",
		"/api/v1/auth/login-revocations/consume", "/api/v1/auth/login-revocations/sensitive-unknown",
		"/api/v1/auth/logout", "/api/v1/auth/logout-all", "/api/v1/interactions/sensitive-id/receipt",
	} {
		req, err := http.NewRequestWithContext(t.Context(), "POST", s.URL+path+"?intent_id=sensitive-query", strings.NewReader("sensitive-body"))
		require.NoError(t, err)
		req.Header.Set("Cookie", "session=sensitive-cookie")
		req.Header.Set("X-Request-Id", "sensitive-request-id")
		req.Header.Set("Idempotency-Key", "sensitive-key")
		res, err := s.Client().Do(req)
		require.NoError(t, err)
		res.Body.Close()
		require.Equal(t, "private, no-store", res.Header.Get("Cache-Control"), path)
		require.Equal(t, "no-referrer", res.Header.Get("Referrer-Policy"), path)
	}
	s.Close()
	if strings.Contains(logs.String(), "sensitive-") {
		t.Fatal("a private path, request id or error escaped into the gateway log")
	}
	require.Contains(t, logs.String(), "/api/v1/connection-links/:id/confirm")
	require.Contains(t, logs.String(), "/api/v1/runtime/delegation-authorizations/:ref/revoke")
}

func TestTransportProductionEarlyErrors(t *testing.T) {
	var logs bytes.Buffer
	cfg := transportConfig(t)
	cfg.RuntimeMTLSEnabled = true
	e := newEcho(cfg)
	e.Logger.SetOutput(&logs)
	e.POST(transportRoot+"/next/failure", func(c echo.Context) error {
		panic("sensitive-failure")
	})
	e.POST(transportRoot+"/next/answer", func(c echo.Context) error {
		c.Response().Header().Set("Cache-Control", "public")
		c.Response().Header().Set("Referrer-Policy", "unsafe-url")
		c.Response().Header().Set("CDN-Cache-Control", "public")
		return c.NoContent(200)
	})
	s := httptest.NewServer(e)
	t.Cleanup(s.Close)
	for _, tc := range []struct {
		path   string
		body   string
		status int
	}{
		{transportRoot + "/next/answer", "", 200},
		{transportRoot + "/next/answer", strings.Repeat("X", 8<<20+1), 413},
		{transportRoot + "/next/failure", "", 500},
		{"/api/v1/agent-runtime/runs/sensitive-id/session-start", "", 404},
	} {
		req, err := http.NewRequestWithContext(t.Context(), "POST", s.URL+tc.path, strings.NewReader(tc.body))
		require.NoError(t, err)
		req.Header.Set("Origin", transportSelf)
		req.Header.Set("X-Request-ID", "sensitive-id")
		res, err := s.Client().Do(req)
		require.NoError(t, err)
		data, err := io.ReadAll(res.Body)
		res.Body.Close()
		require.NoError(t, err)
		require.Equal(t, tc.status, res.StatusCode)
		require.Equal(t, "private, no-store", res.Header.Get("Cache-Control"))
		require.Equal(t, "no-referrer", res.Header.Get("Referrer-Policy"))
		require.Equal(t, "nosniff", res.Header.Get("X-Content-Type-Options"))
		require.Empty(t, res.Header.Get("CDN-Cache-Control"))
		require.NotContains(t, res.Header.Get("X-Request-ID"), "sensitive-")
		require.NotContains(t, string(data), "sensitive-")
		if strings.HasPrefix(tc.path, transportRoot+"/") {
			require.Equal(t, transportSelf, res.Header.Get("Access-Control-Allow-Origin"))
		}
	}
	s.Close()
	if strings.Contains(logs.String(), "sensitive-") {
		t.Fatal("a failure escaped into the gateway log")
	}
}
