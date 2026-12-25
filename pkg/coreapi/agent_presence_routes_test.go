package coreapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/labstack/echo/v4"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
)

func loadAgentPresenceConfig(t *testing.T, value string, set bool) (*config.Config, error) {
	t.Helper()
	t.Setenv("DATABASE_URL", "postgres://unused.invalid/openlinker")
	t.Setenv("JWT_SECRET", "agent-presence-route-test-secret")
	t.Setenv("AVAILABILITY_MONITOR_ENABLED", "false")
	t.Setenv("WORKFLOW_RUN_WORKER_ENABLED", "false")
	t.Setenv("REGISTRY_PROXY_RUN_WORKER_ENABLED", "false")
	t.Setenv("AGENT_PRESENCE_ENABLED", "false")
	if set {
		t.Setenv("AGENT_PRESENCE_ENABLED", value)
	} else if err := os.Unsetenv("AGENT_PRESENCE_ENABLED"); err != nil {
		t.Fatal(err)
	}
	return config.Load()
}

func TestRegisterMountsSharedPhaseRoutesOnlyWhenAgentPresenceIsEnabled(t *testing.T) {
	shared := []string{
		"GET /api/v1/notifications",
		"POST /api/v1/notifications/:id/read",
		"PUT /api/v1/creator/agents/:id/owner-settings",
		"GET /api/v1/creator/agents/:id/owner-settings",
	}
	always := []string{
		"GET /api/v1/creator/availability-alerts",
		"POST /api/v1/creator/availability-alerts/:alertID/read",
		"PATCH /api/v1/creator/agents/:id",
		"POST /api/v1/runs",
		"POST /api/v1/run",
	}
	for _, tc := range []struct {
		name  string
		value string
		set   bool
		want  bool
	}{
		{name: "unset", want: false},
		{name: "false", value: "false", set: true, want: false},
		{name: "true", value: "true", set: true, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := loadAgentPresenceConfig(t, tc.value, tc.set)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			e := echo.New()
			Register(ctx, e, nil, cfg, Options{})
			routes := routeSet(e)
			for _, route := range shared {
				if routes[route] != tc.want {
					t.Fatalf("route %s registered = %t, want %t", route, routes[route], tc.want)
				}
			}
			for _, route := range always {
				if !routes[route] {
					t.Fatalf("existing route %s must stay registered; routes=%v", route, sortedRouteKeys(routes))
				}
			}

			response := httptest.NewRecorder()
			e.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/.well-known/openlinker.json", nil))
			if response.Code != http.StatusOK {
				t.Fatalf("manifest status = %d", response.Code)
			}
			var manifest struct {
				Features map[string]any `json:"features"`
			}
			if err := json.Unmarshal(response.Body.Bytes(), &manifest); err != nil {
				t.Fatal(err)
			}
			enabled, present := manifest.Features["agent_presence"]
			if !present || enabled != tc.want {
				t.Fatalf("features.agent_presence = %v (present=%t), want %t", enabled, present, tc.want)
			}
		})
	}
}

func TestAgentPresenceSwitchRejectsInvalidValue(t *testing.T) {
	if _, err := loadAgentPresenceConfig(t, "sometimes", true); err == nil {
		t.Fatal("AGENT_PRESENCE_ENABLED=sometimes must fail configuration loading")
	}
}

func TestRuntimeAttachOnlyDoesNotAdvertiseAgentPresence(t *testing.T) {
	cfg, err := loadAgentPresenceConfig(t, "true", true)
	if err != nil {
		t.Fatal(err)
	}
	e := echo.New()
	RegisterRuntimeAttachOnly(context.Background(), e, nil, cfg, Options{})
	if !cfg.AgentPresenceEnabled {
		t.Fatal("the restricted mode must not change the caller's configuration")
	}
	routes := routeSet(e)
	for _, route := range []string{
		"GET /api/v1/notifications",
		"POST /api/v1/notifications/:id/read",
		"PUT /api/v1/creator/agents/:id/owner-settings",
		"GET /api/v1/creator/agents/:id/owner-settings",
	} {
		if routes[route] {
			t.Fatalf("attach-only mode must not mount %s", route)
		}
	}
	response := httptest.NewRecorder()
	e.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/.well-known/openlinker.json", nil))
	var manifest struct {
		Features map[string]any `json:"features"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &manifest); err != nil {
		t.Fatal(err)
	}
	if enabled, present := manifest.Features["agent_presence"]; !present || enabled != false {
		t.Fatalf("attach-only features.agent_presence = %v (present=%t), want false", enabled, present)
	}
}
