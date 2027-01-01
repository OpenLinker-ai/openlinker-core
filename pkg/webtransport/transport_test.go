package webtransport_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/labstack/echo/v4"
	emw "github.com/labstack/echo/v4/middleware"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/webtransport"
)

func TestPreflightResolvesRegisteredMethodDespiteGroupFallback(t *testing.T) {
	const origin = "https://app.example.test"
	const root = "/api/v1/collaboration"
	e := echo.New()
	e.Use(webtransport.Protect)
	e.Use(webtransport.CORS(emw.CORSConfig{AllowOrigins: []string{origin}, AllowCredentials: true, AllowHeaders: []string{"Authorization"}}, ""))
	group := e.Group(root, func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error { return echo.ErrUnauthorized }
	})
	group.GET("/capabilities", echo.NotFoundHandler)
	group.PATCH("/next/items/:ref", echo.NotFoundHandler)
	group.PUT("/next/proposal-uploads/:ref/chunks/:index", echo.NotFoundHandler)
	s := httptest.NewServer(e)
	t.Cleanup(s.Close)
	for _, tc := range []struct {
		method, route string
		allow         bool
	}{
		{"GET", "/capabilities", true},
		{"PATCH", "/next/items/1", true},
		{"PUT", "/next/proposal-uploads/1/chunks/3", true},
		{"POST", "/capabilities", false},
		{"PUT", "/next/items/1", false},
		{"GET", "/none", false},
		{"GET", "", false},
		{"GET", "/next/items/1/x", false},
		{"OPTIONS", "/capabilities", false},
		{"GET, POST", "/capabilities", false},
		{"", "/capabilities", false},
	} {
		t.Run(tc.method+" "+tc.route, func(t *testing.T) {
			req, err := http.NewRequestWithContext(t.Context(), "OPTIONS", s.URL+root+tc.route, nil)
			require.NoError(t, err)
			req.Header.Set("Origin", origin)
			req.Header.Set("Access-Control-Request-Method", tc.method)
			res, err := s.Client().Do(req)
			require.NoError(t, err)
			res.Body.Close()
			require.Equal(t, 204, res.StatusCode)
			require.Equal(t, "private, no-store", res.Header.Get("Cache-Control"))
			if tc.allow {
				require.Equal(t, origin, res.Header.Get("Access-Control-Allow-Origin"))
				require.Equal(t, tc.method, res.Header.Get("Access-Control-Allow-Methods"))
				require.Equal(t, tc.method == "PUT", strings.Contains(res.Header.Get("Access-Control-Allow-Headers"), "X-Collaboration-Descriptor"))
			} else {
				require.Empty(t, res.Header.Get("Access-Control-Allow-Origin"))
				require.Empty(t, res.Header.Get("Access-Control-Allow-Methods"))
			}
		})
	}
}

func TestBrowserOriginDoesNotGrantAccessToServiceRoutes(t *testing.T) {
	const primary = "https://hosted.example.test"
	const self = "https://self.example.test"
	e := echo.New()
	e.Use(webtransport.Protect)
	e.Use(webtransport.CORS(emw.CORSConfig{AllowOrigins: []string{primary}, AllowCredentials: true, AllowHeaders: []string{"Authorization"}}, self))
	const web = "/api/v1/connection-links/1/confirm"
	const hook = "/api/v1/connection-links/1/events"
	const machine = "/api/v1/agent-runtime/runs/1/delegation-batches"
	for _, route := range []string{web, hook, machine} {
		e.POST(route, echo.NotFoundHandler)
	}
	s := httptest.NewServer(e)
	t.Cleanup(s.Close)
	for _, route := range []string{web, hook, machine} {
		for _, site := range []string{primary, self} {
			req, err := http.NewRequestWithContext(t.Context(), "OPTIONS", s.URL+route, nil)
			require.NoError(t, err)
			req.Header.Set("Origin", site)
			req.Header.Set("Access-Control-Request-Method", "POST")
			res, err := s.Client().Do(req)
			require.NoError(t, err)
			res.Body.Close()
			require.Equal(t, "private, no-store", res.Header.Get("Cache-Control"))
			if route == web {
				require.Equal(t, site, res.Header.Get("Access-Control-Allow-Origin"))
			} else {
				require.Empty(t, res.Header.Get("Access-Control-Allow-Origin"))
				require.Empty(t, res.Header.Get("Access-Control-Allow-Credentials"))
			}
		}
	}
}

func TestOAuthReturnPrivacyDoesNotAddWorkLoginOrigins(t *testing.T) {
	const primary = "https://hosted.example.test"
	const self = "https://self.example.test"
	e := echo.New()
	e.Use(webtransport.Protect)
	e.Use(webtransport.CORS(emw.CORSConfig{AllowOrigins: []string{primary}, AllowCredentials: true, AllowHeaders: []string{"Authorization"}}, self))
	for _, route := range []string{"/api/v1/auth/google", "/api/v1/auth/google/callback", "/api/v1/auth/github", "/api/v1/auth/github/callback"} {
		e.GET(route, func(c echo.Context) error {
			_, rid, private := webtransport.LogRoute(c, c.Request().URL.Path)
			if !private || rid != "" {
				return echo.ErrInternalServerError
			}
			return c.Redirect(302, "https://hosted.example.test/auth/callback")
		})
	}
	s := httptest.NewServer(e)
	t.Cleanup(s.Close)
	client := s.Client()
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	for _, route := range e.Routes() {
		for _, site := range []string{primary, self} {
			req, err := http.NewRequestWithContext(t.Context(), "GET", s.URL+route.Path+"?state=hidden", nil)
			require.NoError(t, err)
			req.Header.Set("Origin", site)
			req.Header.Set("X-Request-ID", "hidden")
			res, err := client.Do(req)
			require.NoError(t, err)
			res.Body.Close()
			require.Equal(t, 302, res.StatusCode)
			require.Equal(t, "https://hosted.example.test/auth/callback", res.Header.Get("Location"))
			require.Equal(t, "private, no-store", res.Header.Get("Cache-Control"))
			require.Equal(t, "no-referrer", res.Header.Get("Referrer-Policy"))
			if site == primary {
				require.Equal(t, site, res.Header.Get("Access-Control-Allow-Origin"))
			} else {
				require.Empty(t, res.Header.Get("Access-Control-Allow-Origin"))
			}
		}
	}
}
