package runtime_test

import (
	"context"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/coreapi"
)

func TestStartupCompletesTheAlertNotificationMirror(t *testing.T) {
	pool := setupTestDB(t)
	ctx := context.Background()
	ownerID := insertCreator(t, pool)
	agentID := insertAgent(t, pool, ownerID, "https://example.test/startup-mirror", 0, "approved")
	failed := upsertPresenceAlert(t, pool, agentID, ownerID, "availability_failed", 2)
	recovered := upsertPresenceAlert(t, pool, agentID, ownerID, "availability_recovered", 0)
	forget := func() {
		_, err := pool.Exec(ctx, `DELETE FROM notifications WHERE source_alert_id = ANY($1::uuid[])`, []uuid.UUID{failed.ID, recovered.ID})
		require.NoError(t, err)
		require.Empty(t, listPresenceNotifications(t, pool, ownerID))
	}
	requireMirrored := func(reason string) {
		t.Helper()
		notifications := listPresenceNotifications(t, pool, ownerID)
		require.Len(t, notifications, 2, reason)
		for _, item := range notifications {
			require.NotNil(t, item.sourceAlertID)
			require.Equal(t, 1, item.count)
		}
	}

	forget()
	newPresenceHarness(t, pool, false)
	requireMirrored("startup completes the mirror while the switch is off")

	forget()
	on := newPresenceHarness(t, pool, true)
	requireMirrored("startup completes the mirror before the shared endpoints serve")
	listed := on.getJSON("/api/v1/notifications", ownerID)
	require.Len(t, listed["items"], 2)

	forget()
	attachOnly := echo.New()
	coreapi.RegisterRuntimeAttachOnly(ctx, attachOnly, pool, on.cfg, coreapi.Options{})
	require.Empty(t, listPresenceNotifications(t, pool, ownerID), "the attach-only surface does not run application work")
}

func TestStartupRequiresTheAlertMirrorOnlyWhenSharedEndpointsServe(t *testing.T) {
	pool := setupTestDB(t)
	on := newPresenceHarness(t, pool, true)
	off := newPresenceHarness(t, pool, false)
	unavailable, err := pgxpool.New(context.Background(), os.Getenv("TEST_DATABASE_URL"))
	require.NoError(t, err)
	unavailable.Close()
	workers, stop := context.WithCancel(context.Background())
	stop()

	require.NotPanics(t, func() {
		coreapi.Register(workers, echo.New(), unavailable, off.cfg, coreapi.Options{})
	}, "with the switch off a mirror failure must not stop startup")
	require.Panics(t, func() {
		coreapi.Register(workers, echo.New(), unavailable, on.cfg, coreapi.Options{})
	}, "the shared endpoints must not start serving an incomplete mirror")
}
