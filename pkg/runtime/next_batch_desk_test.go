package runtime_test

import (
	"context"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
)

func batchDeskFixture(t *testing.T) (*batchFixture, func(uuid.UUID, int64, string, int) batchBody) {
	t.Helper()
	dsn := os.Getenv("BATCH_DESK_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires dedicated local BATCH_DESK_TEST_DATABASE_URL with desk migrations")
	}
	t.Setenv("BATCH_TEST_DATABASE_URL", dsn)
	f := newBatchFixture(t)
	t.Setenv("WORK_ITEMS_MODE", "on")
	t.Setenv("WORK_PILOT_USERS", "*")
	t.Setenv("WORK_NEXT_FEATURES", "desk:on,handover:on")
	t.Setenv("WORK_NEXT_PILOT_USERS", "*")
	t.Setenv("WORK_DEPLOYMENT_ID", f.cfg.WorkDeploymentID)
	t.Setenv("WORK_BINDING_SECRET", "batch-desk-test-binding-secret-32-characters")
	t.Setenv("FRONTEND_URL", "https://platform.example.test")
	cfg, err := config.Load()
	require.NoError(t, err)
	require.NoError(t, collaboration.ChangeMode(t.Context(), f.pool, cfg))
	h := collaboration.NewHandler(f.pool, cfg, f.services.Runtime)
	require.NoError(t, h.Prepare(t.Context()))
	e := echo.New()
	e.HTTPErrorHandler = func(err error, c echo.Context) { _ = httpx.SendError(c, err) }
	h.Register(e.Group("/api/v1"), auth.JWTMiddlewareWithUserStatus(cfg.JWTSecret, auth.NewDBUserStatusChecker(f.pool)))
	ctx, cancel := context.WithCancel(t.Context())
	h.Start(ctx)
	t.Cleanup(func() {
		cancel()
		f.cleanup("UPDATE work_next_instances SET retired_at=clock_timestamp() WHERE instance_id=$1 AND retired_at IS NULL", h.NextInstanceID())
	})
	f.exec("UPDATE work_next_policies SET mode='on' WHERE feature IN ('desk','handover') AND mode<>'on'")
	read := func(actor uuid.UUID, version int64, path string, code int) batchBody {
		t.Helper()
		token, err := auth.GenerateTokenWithVersion(actor.String(), cfg.JWTSecret, time.Hour, version)
		require.NoError(t, err)
		req := httptest.NewRequest("GET", "/api/v1/collaboration/next/"+path, nil)
		req.Header.Set("X-Collaboration-Schema", "2")
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Origin", cfg.FrontendURL)
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, req)
		require.Equal(t, code, rec.Code, rec.Body.String())
		for _, secret := range []string{"batch-parent", "batch-input", "batch-secret", "batch-allowed", "plan_hash", "input_hash", "key_digest"} {
			require.NotContains(t, rec.Body.String(), secret)
		}
		return decodePresenceObject(t, rec.Body.Bytes())
	}
	return f, read
}

func TestNextBatchDeskSource(t *testing.T) {
	f, fetch := batchDeskFixture(t)
	read := func(actor uuid.UUID, path string, code int) batchBody {
		t.Helper()
		return fetch(actor, 0, path, code)
	}
	receipt := f.begin()
	f.delegate()
	for _, w := range f.children {
		w.accept("child")
	}
	find := func(actor uuid.UUID, lane string, want int) batchBody {
		t.Helper()
		page := read(actor, "desk?source=delegation&lane="+lane, 200)
		groups := page["groups"].([]any)
		require.Len(t, groups, want, "%v", page["coverage"])
		if want == 0 {
			return nil
		}
		item := groups[0].(batchBody)["actions"].([]any)[0].(batchBody)
		require.Equal(t, "delegation", item["route_kind"])
		require.Equal(t, f.plan["launch_intent"], item["target"].(batchBody)["intent_id"])
		return item
	}
	waiting := find(f.actor, "waiting", 1)
	require.Equal(t, "delegation_wait", waiting["kind"])
	require.Equal(t, waiting["action_ref"], read(f.actor, "desk/actions/"+waiting["action_ref"].(string), 200)["action_ref"])
	find(f.stranger, "waiting", 0)
	read(f.stranger, "desk/actions/"+waiting["action_ref"].(string), 404)
	f.post("delegation-authorizations/"+receipt["authorization_ref"].(string)+"/revoke", batchBody{}, 200)
	f.reconcile()
	verify := find(f.actor, "verify", 1)
	require.NotEqual(t, waiting["action_ref"], verify["action_ref"])
	read(f.actor, "desk/actions/"+waiting["action_ref"].(string), 404)
	require.Equal(t, "delegation_verify", verify["kind"])
	require.Equal(t, receipt["run_id"], verify["verify"].(batchBody)["run_ref"])
	find(f.stranger, "verify", 0)
	for _, w := range f.children {
		w.stopped()
	}
	f.reconcile()
	find(f.actor, "verify", 0)
	read(f.actor, "desk/actions/"+verify["action_ref"].(string), 404)
}
