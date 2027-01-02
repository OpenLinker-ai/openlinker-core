package runtime_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/interaction"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtimepki"
	"github.com/google/uuid"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"
)

func (f *interactionFixture) changeMode(mode string) {
	f.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	f.t.Cleanup(cancel)
	f.echo = echo.New()
	f.echo.HTTPErrorHandler = func(err error, c echo.Context) { _ = httpx.SendError(c, err) }
	handler := runtime.NewHandler(f.svc, f.cfg)
	handler.SetRuntimeDependencies(runtime.RuntimeHTTPDependencies{TokenValidator: f.svc, PrincipalBinder: runtimepki.NewBindingVerifier(f.pool),
		TokenOnlyTransport: true, Sessions: f.sessions, Leases: f.leases, CoreInstanceID: f.principal.CoreInstanceID})
	api := f.echo.Group("/api/v1")
	jwt := auth.JWTMiddlewareWithUserStatus(presenceJWTSecret, auth.NewDBUserStatusChecker(f.pool))
	handler.RegisterProtected(api, jwt, jwt)
	handler.RegisterInteractions(ctx, api, jwt, mode)
	handler.RegisterAgentRuntime(api)
}

func TestInteractionFinishingAllowsOnlyOutstandingRequests(t *testing.T) {
	f := newInteractionFixture(t, interaction.Feature, interaction.QuestionFeature)
	f.enable(true, "fixed", "fixed", "owner")
	f.start(true)
	msg := f.submit(interactionQuestion())
	reply := f.wire(msg, 200)
	f.changeMode("finishing")
	require.Equal(t, reply["args_binding"], f.wire(msg, 200)["args_binding"])
	f.wire(f.submit(interactionQuestion()), 409)
	pending := f.pending(f.caller)
	require.Len(t, pending, 1)
	answer := map[string]any{"decision": "deny", "args_binding": reply["args_binding"], "policy_version": 1}
	path := "/api/v1/interactions/" + pending[0].(map[string]any)["id"].(string) + "/answer"
	f.web(f.caller, "POST", path, answer, 200)
	require.Equal(t, "deny", f.wire(interactionPoll(msg, reply, "ack"), 200)["decision"])
	next := interactionSettings(true, "fixed", "fixed", "owner")
	next["version"] = 1
	f.web(f.owner, "PUT", f.policyPath, next, 409)
	f.start(true)
	require.Equal(t, false, f.offer.Metadata["_openlinker_interaction"].(map[string]any)["can_wait"])
	f.wire(f.submit(interactionQuestion()), 409)
	next["enabled"] = false
	f.web(f.owner, "PUT", f.policyPath, next, 200)
	f.changeMode("disabled")
	f.start(true)
	require.Equal(t, "fixed", f.offer.Metadata["_openlinker_interaction"].(map[string]any)["mode"])
}

func TestInteractionNilPoolRegistersOnlyActiveRoutes(t *testing.T) {
	for _, mode := range []string{"on", "finishing", "disabled", "unexpected"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			cfg := newTestConfig()
			handler := runtime.NewHandler(runtime.NewService(nil, cfg), cfg)
			server := echo.New()
			server.HTTPErrorHandler = func(err error, c echo.Context) { _ = httpx.SendError(c, err) }
			handler.RegisterInteractions(ctx, server.Group("/api/v1"), auth.JWTMiddlewareWithUserStatus(presenceJWTSecret, auth.NewDBUserStatusChecker(nil)), mode)
			routes := map[string]bool{}
			for _, route := range server.Routes() {
				routes[route.Method+" "+route.Path] = true
			}
			active := mode == "on" || mode == "finishing"
			for _, path := range []string{"GET /api/v1/interactions", "POST /api/v1/agent-runtime/runs/:id/interactions", "GET /api/v1/creator/agents/:id/interaction-policy", "POST /api/v1/interactions/:id/answer"} {
				require.Equal(t, active, routes[path], path)
			}
			if active {
				for _, r := range []*http.Request{httptest.NewRequest("GET", "/api/v1/interactions", nil), httptest.NewRequest("POST", "/api/v1/agent-runtime/runs/"+uuid.NewString()+"/interactions", nil)} {
					r.Header.Set("Authorization", "Bearer "+presenceJWT(t, uuid.New()))
					rec := httptest.NewRecorder()
					server.ServeHTTP(rec, r)
					require.GreaterOrEqual(t, rec.Code, 400)
				}
			}
		})
	}
}

func TestInteractionLocalDisabledRefusesConfiguredRun(t *testing.T) {
	f := newInteractionFixture(t, interaction.Feature, interaction.QuestionFeature)
	f.enable(true, "fixed", "fixed", "owner")
	f.changeMode("disabled")
	rec := f.do(presenceCall{method: "POST", path: "/api/v1/runs", token: presenceJWT(t, f.caller), body: map[string]any{"agent_id": f.agent, "input": map[string]any{"text": "configured"}}, headers: map[string]string{"Idempotency-Key": uuid.NewString()}})
	require.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
	var count int
	require.NoError(t, f.pool.QueryRow(context.Background(), "SELECT count(*) FROM runs WHERE agent_id=$1", f.agent).Scan(&count))
	require.Zero(t, count)
}
