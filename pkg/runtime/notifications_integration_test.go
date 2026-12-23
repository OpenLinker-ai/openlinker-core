package runtime_test

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/usertoken"
)

const (
	alertSensitiveError = "SENSITIVE-ENDPOINT-BODY upstream said: caller input echoed"
	alertTitleMarker    = "ALERT-TITLE-MARKER"
	alertMessageMarker  = "ALERT-MESSAGE-MARKER"
	alertHintMarker     = "ALERT-HINT-MARKER"
)

func upsertPresenceAlert(t *testing.T, pool *pgxpool.Pool, agentID, creatorID uuid.UUID, alertType string, failures int32) db.AgentAvailabilityAlert {
	t.Helper()
	sensitive := alertSensitiveError
	severity, status := "critical", "unreachable"
	if alertType == "availability_recovered" {
		severity, status = "info", "healthy"
	}
	alert, err := db.New(pool).UpsertAgentAvailabilityAlert(context.Background(), db.UpsertAgentAvailabilityAlertParams{
		AgentID: agentID, CreatorID: creatorID, AlertType: alertType, Severity: severity,
		AvailabilityStatus: status, ConsecutiveFailures: failures,
		Title: alertTitleMarker, Message: alertMessageMarker, LastError: &sensitive,
		RepairHints: []string{alertHintMarker},
	})
	require.NoError(t, err)
	return alert
}

func TestNotificationsMirrorAvailabilityAlerts(t *testing.T) {
	pool := setupTestDB(t)
	on := newPresenceHarness(t, pool, true)
	off := newPresenceHarness(t, pool, false)
	ctx := context.Background()
	ownerID := insertCreator(t, pool)
	agentID := insertAgent(t, pool, ownerID, "https://example.test/alerts", 0, "approved")

	first := upsertPresenceAlert(t, pool, agentID, ownerID, "availability_failed", 3)
	notifications := listPresenceNotifications(t, pool, ownerID)
	require.Len(t, notifications, 1)
	mirrored := notifications[0]
	require.Equal(t, "agent_availability_failed", mirrored.kind)
	require.Equal(t, agentID, mirrored.resourceID)
	require.NotNil(t, mirrored.sourceAlertID)
	require.Equal(t, first.ID, *mirrored.sourceAlertID)
	require.Equal(t, 1, mirrored.count)
	require.False(t, mirrored.read)
	require.JSONEq(t, `{"alert_type":"availability_failed","severity":"critical","availability_status":"unreachable","consecutive_failures":3}`, mirrored.payload)
	for _, marker := range []string{"SENSITIVE-ENDPOINT-BODY", alertTitleMarker, alertMessageMarker, alertHintMarker} {
		require.NotContains(t, mirrored.payload, marker)
	}

	time.Sleep(20 * time.Millisecond)
	again := upsertPresenceAlert(t, pool, agentID, ownerID, "availability_failed", 4)
	require.Equal(t, first.ID, again.ID, "an unread alert keeps its id")
	notifications = listPresenceNotifications(t, pool, ownerID)
	require.Len(t, notifications, 1, "one alert is one notification")
	require.Equal(t, 2, notifications[0].count)
	require.True(t, notifications[0].lastOccurred.After(mirrored.lastOccurred))
	require.JSONEq(t, `{"alert_type":"availability_failed","severity":"critical","availability_status":"unreachable","consecutive_failures":4}`, notifications[0].payload)
	afterRecurrence := notifications[0]

	listOn := on.get("/api/v1/creator/availability-alerts", ownerID)
	listOff := off.get("/api/v1/creator/availability-alerts", ownerID)
	require.Equal(t, http.StatusOK, listOn.Code)
	require.JSONEq(t, listOff.Body.String(), listOn.Body.String(), "the original alert list is the same in both switch states")
	require.Contains(t, listOn.Body.String(), "SENSITIVE-ENDPOINT-BODY", "the original endpoint still shows the owner the last error")

	markOriginal := func(h *presenceHarness) map[string]any {
		rec := h.do(presenceCall{
			method: http.MethodPost,
			path:   "/api/v1/creator/availability-alerts/" + first.ID.String() + "/read",
			token:  presenceJWT(t, ownerID),
		})
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		return decodePresenceObject(t, rec.Body.Bytes())
	}
	readBody := markOriginal(off)
	require.NotEmpty(t, readBody["read_at"])
	notifications = listPresenceNotifications(t, pool, ownerID)
	require.Len(t, notifications, 1)
	require.True(t, notifications[0].read, "marking the alert read marks its notification read")
	require.Equal(t, 2, notifications[0].count)
	require.True(t, notifications[0].lastOccurred.Equal(afterRecurrence.lastOccurred))

	time.Sleep(20 * time.Millisecond)
	repeated := markOriginal(on)
	require.Equal(t, readBody["read_at"], repeated["read_at"])
	notifications = listPresenceNotifications(t, pool, ownerID)
	require.Equal(t, 2, notifications[0].count, "repeating mark-read is not another occurrence")
	require.True(t, notifications[0].lastOccurred.Equal(afterRecurrence.lastOccurred), "repeating mark-read must not refresh last-occurred")

	second := upsertPresenceAlert(t, pool, agentID, ownerID, "availability_failed", 5)
	require.NotEqual(t, first.ID, second.ID, "a read alert is followed by a new alert")
	notifications = listPresenceNotifications(t, pool, ownerID)
	require.Len(t, notifications, 2)
	require.True(t, notifications[0].read)
	require.False(t, notifications[1].read)
	require.Equal(t, 1, notifications[1].count)
	require.Equal(t, second.ID, *notifications[1].sourceAlertID)

	markNew := func() map[string]any {
		rec := on.do(presenceCall{
			method: http.MethodPost,
			path:   "/api/v1/notifications/" + notifications[1].id.String() + "/read",
			token:  presenceJWT(t, ownerID),
		})
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		return decodePresenceObject(t, rec.Body.Bytes())
	}
	newRead := markNew()
	require.NotEmpty(t, newRead["read_at"])
	require.Equal(t, second.ID.String(), newRead["source_alert_id"])
	var alertReadAt *time.Time
	require.NoError(t, pool.QueryRow(ctx, `SELECT read_at FROM agent_availability_alerts WHERE id = $1`, second.ID).Scan(&alertReadAt))
	require.NotNil(t, alertReadAt, "marking the notification read marks its alert read")
	require.Equal(t, newRead["read_at"], markNew()["read_at"], "mark-read is idempotent")
	var unreadAlerts, unreadNotifications int
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM agent_availability_alerts WHERE creator_id = $1 AND read_at IS NULL`, ownerID).Scan(&unreadAlerts))
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM notifications WHERE user_id = $1 AND read_at IS NULL`, ownerID).Scan(&unreadNotifications))
	require.Zero(t, unreadAlerts)
	require.Zero(t, unreadNotifications)

	recovered := upsertPresenceAlert(t, pool, agentID, ownerID, "availability_recovered", 0)
	notifications = listPresenceNotifications(t, pool, ownerID)
	require.Len(t, notifications, 3)
	require.Equal(t, "agent_availability_recovered", notifications[2].kind)
	require.Equal(t, recovered.ID, *notifications[2].sourceAlertID)

	countOn := decodePresenceObject(t, on.get("/api/v1/creator/availability-alerts", ownerID).Body.Bytes())
	countOff := decodePresenceObject(t, off.get("/api/v1/creator/availability-alerts", ownerID).Body.Bytes())
	require.Equal(t, countOff["total"], countOn["total"])
	require.Equal(t, countOff["unread"], countOn["unread"])
	require.EqualValues(t, 3, countOn["total"])
	require.EqualValues(t, 1, countOn["unread"])

	_, err := pool.Exec(ctx, `DELETE FROM agents WHERE id = $1`, agentID)
	require.NoError(t, err)
	require.Empty(t, listPresenceNotifications(t, pool, ownerID), "notifications leave with their alerts")
}

func TestNotificationsMergeWaitingRuns(t *testing.T) {
	pool := setupTestDB(t)
	harness := newPresenceHarness(t, pool, true)
	ctx := context.Background()
	ownerID := insertCreator(t, pool)
	agent := insertPresenceAgent(t, pool, ownerID, "public")
	caller := func() uuid.UUID { return insertRuntimeUser(t, pool) }

	harness.startRunID(caller(), agent.id, "merge-1")
	first := listPresenceNotifications(t, pool, ownerID)
	require.Len(t, first, 1)
	time.Sleep(20 * time.Millisecond)
	harness.startRunID(caller(), agent.id, "merge-2")
	merged := listPresenceNotifications(t, pool, ownerID)
	require.Len(t, merged, 1, "waits inside thirty minutes merge into one unread notification")
	require.Equal(t, 2, merged[0].count)
	require.True(t, merged[0].lastOccurred.After(first[0].lastOccurred))
	require.False(t, merged[0].read)

	rec := harness.do(presenceCall{
		method: http.MethodPost, path: "/api/v1/notifications/" + merged[0].id.String() + "/read", token: presenceJWT(t, ownerID),
	})
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	harness.startRunID(caller(), agent.id, "merge-3")
	afterRead := listPresenceNotifications(t, pool, ownerID)
	require.Len(t, afterRead, 1)
	require.True(t, afterRead[0].read, "a wait inside the window does not turn a read notification unread")
	require.Equal(t, 3, afterRead[0].count)

	_, err := pool.Exec(ctx, `
UPDATE notifications
SET created_at = created_at - INTERVAL '31 minutes', last_occurred_at = last_occurred_at - INTERVAL '31 minutes'
WHERE id = $1`, afterRead[0].id)
	require.NoError(t, err)
	harness.startRunID(caller(), agent.id, "merge-4")
	afterWindow := listPresenceNotifications(t, pool, ownerID)
	require.Len(t, afterWindow, 2, "after the window a new notification is produced")
	require.Equal(t, 3, afterWindow[0].count)
	require.Equal(t, 1, afterWindow[1].count)
	require.False(t, afterWindow[1].read)

	other := insertPresenceAgent(t, pool, ownerID, "public")
	harness.startRunID(caller(), other.id, "merge-other-agent")
	perAgent := listPresenceNotifications(t, pool, ownerID)
	require.Len(t, perAgent, 3, "each Agent merges separately")
	require.Equal(t, other.id, perAgent[2].resourceID)

	concurrent := insertPresenceAgent(t, pool, ownerID, "public")
	const waits = 8
	callers := make([]uuid.UUID, waits)
	for i := range callers {
		callers[i] = caller()
	}
	start := make(chan struct{})
	codes := make(chan int, waits)
	var group sync.WaitGroup
	for i := range callers {
		group.Add(1)
		go func(index int) {
			defer group.Done()
			<-start
			codes <- harness.startRun(callers[index], concurrent.id, fmt.Sprintf("merge-concurrent-%d", index)).Code
		}(i)
	}
	close(start)
	group.Wait()
	close(codes)
	for code := range codes {
		require.Equal(t, http.StatusCreated, code)
	}
	var records, occurrences int
	require.NoError(t, pool.QueryRow(ctx, `
SELECT count(*), COALESCE(sum(occurrence_count), 0) FROM notifications WHERE user_id = $1 AND resource_id = $2`,
		ownerID, concurrent.id).Scan(&records, &occurrences))
	require.Equal(t, 1, records, "concurrent waits produce one notification")
	require.Equal(t, waits, occurrences)
}

func TestNotificationEndpoints(t *testing.T) {
	pool := setupTestDB(t)
	on := newPresenceHarness(t, pool, true)
	off := newPresenceHarness(t, pool, false)
	ctx := context.Background()
	ownerID := insertCreator(t, pool)
	strangerID := insertRuntimeUser(t, pool)

	var expected []uuid.UUID
	for i := 0; i < 4; i++ {
		agentID := insertAgent(t, pool, ownerID, fmt.Sprintf("https://example.test/list-%d", i), 0, "approved")
		upsertPresenceAlert(t, pool, agentID, ownerID, "availability_failed", int32(i+1))
	}
	waitingAgent := insertPresenceAgent(t, pool, ownerID, "public")
	on.startRunID(strangerID, waitingAgent.id, "list-waiting")
	stored := listPresenceNotifications(t, pool, ownerID)
	require.Len(t, stored, 5)
	for index, item := range stored {
		_, err := pool.Exec(ctx, `UPDATE notifications SET last_occurred_at = $2 WHERE id = $1`,
			item.id, time.Date(2026, 12, 1, 8, index, 0, 0, time.UTC))
		require.NoError(t, err)
		expected = append([]uuid.UUID{item.id}, expected...)
	}
	_, err := pool.Exec(ctx, `UPDATE agent_availability_alerts SET read_at = NOW() WHERE id = $1`, *stored[0].sourceAlertID)
	require.NoError(t, err)

	var seen []uuid.UUID
	path := "/api/v1/notifications?limit=2"
	for page := 0; page < 3; page++ {
		body := on.getJSON(path, ownerID)
		require.EqualValues(t, 4, body["unread"], "the unread count covers every page")
		items := body["items"].([]any)
		for _, raw := range items {
			item := raw.(map[string]any)
			seen = append(seen, uuid.MustParse(item["id"].(string)))
			require.Contains(t, item, "kind")
			require.Contains(t, item, "payload")
			require.Contains(t, item, "occurrence_count")
			require.Contains(t, item, "last_occurred_at")
			require.Contains(t, item, "created_at")
			resource := item["resource"].(map[string]any)
			require.Equal(t, "agent", resource["type"])
			require.NotEmpty(t, resource["id"])
			require.NotEmpty(t, resource["slug"])
			require.NotEmpty(t, resource["name"])
			require.NotContains(t, fmt.Sprint(item), "SENSITIVE-ENDPOINT-BODY")
			require.NotContains(t, fmt.Sprint(item), strangerID.String())
		}
		cursor, _ := body["next_cursor"].(string)
		if page < 2 {
			require.Len(t, items, 2)
			require.NotEmpty(t, cursor)
			path = "/api/v1/notifications?limit=2&cursor=" + cursor
			continue
		}
		require.Len(t, items, 1)
		require.Empty(t, cursor)
	}
	require.Equal(t, expected, seen, "newest occurrence first, every notification exactly once")

	for _, invalid := range []string{
		"/api/v1/notifications?limit=0",
		"/api/v1/notifications?limit=abc",
		"/api/v1/notifications?cursor=not-a-cursor",
	} {
		require.Equal(t, http.StatusBadRequest, on.get(invalid, ownerID).Code, invalid)
	}

	foreign := on.getJSON("/api/v1/notifications", strangerID)
	require.Empty(t, foreign["items"])
	require.EqualValues(t, 0, foreign["unread"])
	denied := on.do(presenceCall{
		method: http.MethodPost, path: "/api/v1/notifications/" + stored[4].id.String() + "/read", token: presenceJWT(t, strangerID),
	})
	require.Equal(t, http.StatusNotFound, denied.Code, denied.Body.String())
	missing := on.do(presenceCall{
		method: http.MethodPost, path: "/api/v1/notifications/" + uuid.NewString() + "/read", token: presenceJWT(t, ownerID),
	})
	require.Equal(t, http.StatusNotFound, missing.Code)
	require.False(t, listPresenceNotifications(t, pool, ownerID)[4].read)

	token, err := usertoken.NewService(pool).Create(ctx, ownerID, &usertoken.CreateRequest{
		Name: "every grant", Scopes: []string{"agents:read", "agents:run", "runs:read", "runs:cancel", "tasks:read", "tasks:create", "tasks:run"},
	})
	require.NoError(t, err)
	for _, call := range []presenceCall{
		{method: http.MethodGet, path: "/api/v1/notifications", token: token.PlaintextToken},
		{method: http.MethodPost, path: "/api/v1/notifications/" + stored[4].id.String() + "/read", token: token.PlaintextToken},
		{method: http.MethodGet, path: "/api/v1/notifications"},
		{method: http.MethodPost, path: "/api/v1/notifications/" + stored[4].id.String() + "/read"},
	} {
		rec := on.do(call)
		require.Equal(t, http.StatusUnauthorized, rec.Code, "%s %s: %s", call.method, call.path, rec.Body.String())
	}
	require.False(t, listPresenceNotifications(t, pool, ownerID)[4].read, "a User Token must not mark notifications read")

	require.Equal(t, http.StatusNotFound, off.get("/api/v1/notifications", ownerID).Code)
	require.Equal(t, http.StatusOK, off.get("/api/v1/creator/availability-alerts", ownerID).Code)
}

func TestAgentOwnerSettingsEndpoint(t *testing.T) {
	pool := setupTestDB(t)
	harness := newPresenceHarness(t, pool, true)
	ctx := context.Background()
	ownerID := insertCreator(t, pool)
	strangerID := insertCreator(t, pool)
	agent := insertPresenceAgent(t, pool, ownerID, "private")
	path := "/api/v1/creator/agents/" + agent.id.String() + "/owner-settings"
	stored := func() (int, bool) {
		var seconds int
		err := pool.QueryRow(ctx, `SELECT offline_wait_seconds FROM agent_owner_settings WHERE agent_id = $1`, agent.id).Scan(&seconds)
		if err != nil {
			return 0, false
		}
		return seconds, true
	}

	initial := harness.getJSON(path, ownerID)
	require.EqualValues(t, 600, initial["offline_wait_seconds"], "the default is today's ten minutes")
	require.Equal(t, agent.id.String(), initial["agent_id"])
	_, exists := stored()
	require.False(t, exists, "reading the default writes nothing")

	for _, seconds := range []int{60, 600, 86400} {
		rec := harness.setOfflineWait(ownerID, agent.id, seconds)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		require.EqualValues(t, seconds, decodePresenceObject(t, rec.Body.Bytes())["offline_wait_seconds"])
		require.EqualValues(t, seconds, harness.getJSON(path, ownerID)["offline_wait_seconds"])
		value, ok := stored()
		require.True(t, ok)
		require.Equal(t, seconds, value)
	}

	put := func(userToken string, body any) int {
		return harness.do(presenceCall{method: http.MethodPut, path: path, token: userToken, body: body}).Code
	}
	ownerJWT := presenceJWT(t, ownerID)
	require.Equal(t, http.StatusUnprocessableEntity, put(ownerJWT, map[string]any{"offline_wait_seconds": 59}))
	require.Equal(t, http.StatusUnprocessableEntity, put(ownerJWT, map[string]any{"offline_wait_seconds": 86401}))
	require.Equal(t, http.StatusUnprocessableEntity, put(ownerJWT, map[string]any{}))
	require.Equal(t, http.StatusUnprocessableEntity, put(ownerJWT, `{"offline_wait_seconds":null}`))
	require.Equal(t, http.StatusUnprocessableEntity, put(ownerJWT, map[string]any{"offline_wait_seconds": 900, "invitations_enabled": true}))
	require.Equal(t, http.StatusUnprocessableEntity, put(ownerJWT, map[string]any{"invitations_enabled": true}))
	require.Contains(t, []int{http.StatusBadRequest, http.StatusUnprocessableEntity}, put(ownerJWT, `{"offline_wait_seconds":"900"}`))
	require.Contains(t, []int{http.StatusBadRequest, http.StatusUnprocessableEntity}, put(ownerJWT, `{"offline_wait_seconds":12.5}`))
	require.Contains(t, []int{http.StatusBadRequest, http.StatusUnprocessableEntity}, put(ownerJWT, `not json`))
	value, _ := stored()
	require.Equal(t, 86400, value, "a rejected write stores nothing")
	for _, malformed := range []string{
		`{"offline_wait_seconds":900}]`,
		`{"offline_wait_seconds":900}}`,
		`{"offline_wait_seconds":900} trailing`,
		`{"offline_wait_seconds":900}{"offline_wait_seconds":1200}`,
		`{"offline_wait_seconds":900} {}`,
		`{"offline_wait_seconds":900},`,
		`[{"offline_wait_seconds":900}]`,
	} {
		rec := harness.do(presenceCall{method: http.MethodPut, path: path, token: ownerJWT, body: malformed})
		require.Equal(t, http.StatusBadRequest, rec.Code, "body %q: %s", malformed, rec.Body.String())
		value, _ = stored()
		require.Equal(t, 86400, value, "body %q must leave the previous setting", malformed)
	}
	accepted := harness.do(presenceCall{method: http.MethodPut, path: path, token: ownerJWT, body: "  {\"offline_wait_seconds\":86400}\n\t "})
	require.Equal(t, http.StatusOK, accepted.Code, "surrounding whitespace is still valid JSON: %s", accepted.Body.String())

	require.Equal(t, http.StatusNotFound, put(presenceJWT(t, strangerID), map[string]any{"offline_wait_seconds": 900}))
	require.Equal(t, http.StatusNotFound, harness.get(path, strangerID).Code)
	unknown := "/api/v1/creator/agents/" + uuid.NewString() + "/owner-settings"
	require.Equal(t, http.StatusNotFound, harness.do(presenceCall{
		method: http.MethodPut, path: unknown, token: ownerJWT, body: map[string]any{"offline_wait_seconds": 900},
	}).Code)
	require.Equal(t, http.StatusBadRequest, harness.do(presenceCall{
		method: http.MethodPut, path: "/api/v1/creator/agents/not-a-uuid/owner-settings", token: ownerJWT, body: map[string]any{"offline_wait_seconds": 900},
	}).Code)

	token, err := usertoken.NewService(pool).Create(ctx, ownerID, &usertoken.CreateRequest{
		Name: "owner settings", Scopes: []string{"agents:read", "agents:run", "agents:create", "runs:read"},
	})
	require.NoError(t, err)
	updateAgent := harness.do(presenceCall{
		method: http.MethodPatch, path: "/api/v1/creator/agents/" + agent.id.String(), token: token.PlaintextToken,
		body: map[string]any{"name": "renamed by token"},
	})
	settingsByToken := harness.do(presenceCall{
		method: http.MethodPut, path: path, token: token.PlaintextToken, body: map[string]any{"offline_wait_seconds": 900},
	})
	require.Equal(t, http.StatusUnauthorized, updateAgent.Code, "the existing update-Agent rule")
	require.Equal(t, updateAgent.Code, settingsByToken.Code, "owner settings follow the update-Agent credential rule")
	require.Equal(t, http.StatusUnauthorized, harness.do(presenceCall{method: http.MethodGet, path: path, token: token.PlaintextToken}).Code)
	require.Equal(t, http.StatusUnauthorized, put("", map[string]any{"offline_wait_seconds": 900}))
	value, _ = stored()
	require.Equal(t, 86400, value)
}
