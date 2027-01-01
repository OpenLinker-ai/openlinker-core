package coreapi

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"
)

func TestCollaborationRoutesKeepIndependentAuthentication(t *testing.T) {
	for _, mode := range []string{"off", "on", "drain"} {
		t.Run(mode, func(t *testing.T) {
			cfg, err := loadAgentPresenceConfig(t, "false", true)
			require.NoError(t, err)
			cfg.WorkItemsMode = "on"
			cfg.AgentSharingMode = mode
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			e := echo.New()
			e.HTTPErrorHandler = func(err error, ec echo.Context) {
				if !ec.Response().Committed {
					_ = httpx.SendError(ec, err)
				}
			}
			Register(ctx, e, nil, cfg, Options{})
			check := func(method, path string, want int, private bool) {
				t.Helper()
				rec := httptest.NewRecorder()
				req := httptest.NewRequest(method, "/api/v1/"+path, nil)
				e.ServeHTTP(rec, req)
				require.Equal(t, want, rec.Code, path)
				if private {
					require.Equal(t, "private, no-store", rec.Header().Get("Cache-Control"), path)
					require.Equal(t, "no-referrer", rec.Header().Get("Referrer-Policy"), path)
				}
				if want == 404 {
					require.Contains(t, rec.Body.String(), `"code":"NOT_FOUND"`, path)
				}
			}
			for _, path := range []string{"capabilities", "operations", "items", "access/terms", "offers"} {
				check("GET", "collaboration/"+path, 401, true)
			}
			check("POST", "collaboration/items", 401, true)
			check("POST", "collaboration/access/operations", 401, true)
			want := 401
			if mode == "off" {
				want = 404
			}
			check("GET", "collaboration/shared-agents", want, true)
			check("GET", "collaboration/shared-agents/by-slug/fixture", want, true)
			check("POST", "collaboration/invitations/preview", want, true)
			check("POST", "collaboration/invitations/apply", want, true)
			check("GET", "collaboration/unregistered", 404, true)
			check("GET", "unregistered", 404, false)
		})
	}
}

func TestCollaborationRoutesAndRestrictedInstance(t *testing.T) {
	cfg, e := loadAgentPresenceConfig(t, "false", true)
	require.NoError(t, e)
	cfg.WorkItemsMode = "on"
	cfg.AgentSharingMode = "on"
	cfg.WorkSourcesEnabled = true
	cfg.WorkNoticesEnabled = true
	cfg.WorkExtensions = "parts:on,files:finishing,interactions:on"
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, narrow := range []bool{false, true} {
		server := echo.New()
		if narrow {
			RegisterRuntimeAttachOnly(ctx, server, nil, cfg, Options{})
		} else {
			Register(ctx, server, nil, cfg, Options{})
		}
		routes := routeSet(server)
		for _, path := range []string{"GET /api/v1/collaboration/capabilities", "POST /api/v1/collaboration/items", "POST /api/v1/collaboration/access/operations", "GET /api/v1/collaboration/eligible-runs", "GET /api/v1/interactions", "GET /api/v1/collaboration/shared-agents"} {
			require.Equal(t, !narrow, routes[path], path)
		}
		r := httptest.NewRecorder()
		server.ServeHTTP(r, httptest.NewRequest("GET", "/.well-known/openlinker.json", nil))
		var body struct {
			Features map[string]any `json:"features"`
		}
		require.NoError(t, json.Unmarshal(r.Body.Bytes(), &body))
		require.Equal(t, false, body.Features["agent_presence"])
		if narrow {
			require.NotEqual(t, "on", body.Features["work_items"])
			require.NotEqual(t, "on", body.Features["agent_sharing"])
		} else {
			require.Equal(t, "on", body.Features["work_items"])
			require.Equal(t, true, body.Features["work_sources_v1"])
			require.Equal(t, "on", body.Features["agent_sharing"])
		}
	}
	require.Equal(t, "on", cfg.WorkItemsMode)
}

func TestInteractionRoutesRespectPerFeatureMode(t *testing.T) {
	for _, mode := range []string{"disabled", "finishing", "on"} {
		cfg, err := loadAgentPresenceConfig(t, "false", true)
		require.NoError(t, err)
		cfg.WorkExtensions = "interactions:" + mode
		ctx, stop := context.WithCancel(t.Context())
		stop()
		e := echo.New()
		Register(ctx, e, nil, cfg, Options{})
		routes := routeSet(e)
		for _, p := range []string{"GET /api/v1/interactions", "GET /api/v1/runs/:id/interactions", "POST /api/v1/agent-runtime/runs/:id/interactions"} {
			require.Equal(t, mode != "disabled", routes[p], p)
		}
		require.True(t, routes["GET /api/v1/collaboration/access/terms"])
	}
}
