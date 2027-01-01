package main

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/labstack/echo/v4"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
)

func TestCollaborationRequestLogKeepsOnlyRouteNames(t *testing.T) {
	var buf bytes.Buffer
	orig := log.Logger
	log.Logger = zerolog.New(&buf)
	t.Cleanup(func() { log.Logger = orig })
	e := echo.New()
	e.Use(requestLogger())
	for _, path := range []string{
		"/api/v1/collaboration/operations/hidden-ticket",
		"/api/v1/collaboration/access/operations/hidden-ticket/settle",
		"/api/v1/collaboration/items/hidden-item",
		"/api/v1/interactions/hidden-interaction",
		"/api/v1/runs/hidden-run/interactions",
		"/api/v1/agent-runtime/runs/hidden-run/interactions",
		"/api/v1/creator/agents/hidden-agent/collaborators/hidden-grant",
		"/api/v1/creator/agents/hidden-agent/interaction-policy",
		"/api/v1//collaboration/bad/hidden-route",
		"/api/v1/collaboration/unrecognized/hidden-value/../../x",
	} {
		buf.Reset()
		e.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", path+"?cursor=hidden-cursor", nil))
		require.NotContains(t, buf.String(), "hidden-", path)
		require.Contains(t, buf.String(), `"status":404`)
	}
	e.GET("/api/v1/collaboration/operations/:op_ref", func(c echo.Context) error {
		return errors.New("hidden-operation")
	})
	buf.Reset()
	req := httptest.NewRequest("GET", "/api/v1/collaboration/operations/hidden-id", nil)
	req.Header.Set(echo.HeaderXRequestID, "hidden-request")
	e.ServeHTTP(httptest.NewRecorder(), req)
	require.Contains(t, buf.String(), "/api/v1/collaboration/operations/:op_ref")
	require.NotContains(t, buf.String(), "hidden-")
}

func TestCollaborationWebPreflight(t *testing.T) {
	e := newEcho(&config.Config{Env: "development", FrontendURL: "https://app.example"})
	headers := []string{"authorization", "content-type", "idempotency-key", "x-collaboration-schema", "if-match"}
	for _, method := range []string{"POST", "PATCH", "PUT"} {
		e.Add(method, "/api/v1/collaboration/items/:item_id", func(c echo.Context) error { return c.NoContent(204) })
		req := httptest.NewRequest(http.MethodOptions, "/api/v1/collaboration/items/synthetic", nil)
		req.Header.Set(echo.HeaderOrigin, "https://app.example")
		req.Header.Set(echo.HeaderAccessControlRequestMethod, method)
		req.Header.Set(echo.HeaderAccessControlRequestHeaders, strings.Join(headers, ","))
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, req)
		require.Equal(t, 204, rec.Code)
		require.Contains(t, rec.Header().Get(echo.HeaderAccessControlAllowMethods), method)
		for _, k := range headers {
			require.Contains(t, strings.ToLower(rec.Header().Get(echo.HeaderAccessControlAllowHeaders)), k)
		}
	}
}
