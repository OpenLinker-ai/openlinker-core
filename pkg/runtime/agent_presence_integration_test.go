package runtime_test

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
)

const (
	presenceDefaultDispatchWindow = 10 * time.Minute
	presenceDefaultRunWindow      = 60 * time.Minute
)

func TestAgentPresenceConnectionStates(t *testing.T) {
	cases := []struct {
		name     string
		sessions []presenceSessionSpec
		mutate   func(*testing.T, *pgxpool.Pool, []presenceSession)
		want     string
	}{
		{name: "no session", want: "offline"},
		{name: "free session and node", sessions: []presenceSessionSpec{freePresenceSession()}, want: "available"},
		{name: "session at capacity", sessions: []presenceSessionSpec{fullPresenceSession()}, want: "full"},
		{name: "node at capacity", sessions: []presenceSessionSpec{nodeFullPresenceSession()}, want: "full"},
		{name: "session draining", sessions: []presenceSessionSpec{drainingPresenceSession()}, want: "draining"},
		{name: "node draining", sessions: []presenceSessionSpec{nodeDrainingPresenceSession()}, want: "draining"},
		{name: "full and free", sessions: []presenceSessionSpec{fullPresenceSession(), freePresenceSession()}, want: "available"},
		{name: "draining and full", sessions: []presenceSessionSpec{drainingPresenceSession(), fullPresenceSession()}, want: "full"},
		{name: "draining and free", sessions: []presenceSessionSpec{nodeDrainingPresenceSession(), freePresenceSession()}, want: "available"},
		{
			name:     "disconnected session",
			sessions: []presenceSessionSpec{freePresenceSession()},
			want:     "offline",
			mutate: func(t *testing.T, pool *pgxpool.Pool, sessions []presenceSession) {
				disconnectPresenceSession(t, pool, sessions[0])
			},
		},
		{
			name: "expired credential",
			sessions: []presenceSessionSpec{{
				sessionCapacity: 2, sessionInflight: 0, nodeCapacity: 4, nodeInflight: 0, credentialTTL: 400 * time.Millisecond,
			}},
			want: "offline",
			mutate: func(*testing.T, *pgxpool.Pool, []presenceSession) {
				time.Sleep(600 * time.Millisecond)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pool := setupTestDB(t)
			harness := newPresenceHarness(t, pool, true)
			creatorID := insertCreator(t, pool)
			agent := insertPresenceAgent(t, pool, creatorID, "public")
			var sessions []presenceSession
			for _, spec := range tc.sessions {
				sessions = append(sessions, insertPresenceSession(t, pool, agent, spec))
			}
			if tc.mutate != nil {
				tc.mutate(t, pool, sessions)
			}
			detail := harness.getJSON("/api/v1/agents/"+agent.slug, uuid.Nil)
			require.Equal(t, tc.want, detail["connection_state"], "public detail")
			online, err := db.New(pool).HasActiveRuntimeSessionForAgent(context.Background(), agent.id)
			require.NoError(t, err)
			require.Equal(t, online, tc.want != "offline", "connection state must agree with the existing online rule")
		})
	}
}

func TestAgentPresenceConnectionStateOnAgentEndpoints(t *testing.T) {
	pool := setupTestDB(t)
	counting, counter := newCountingPresencePool(t)
	on := newPresenceHarness(t, counting, true)
	off := newPresenceHarness(t, pool, false)
	ownerID := insertCreator(t, pool)
	strangerID := insertRuntimeUser(t, pool)

	available := insertPresenceAgent(t, pool, ownerID, "public")
	insertPresenceSession(t, pool, available, freePresenceSession())
	full := insertPresenceAgent(t, pool, ownerID, "public")
	insertPresenceSession(t, pool, full, fullPresenceSession())
	draining := insertPresenceAgent(t, pool, ownerID, "unlisted")
	insertPresenceSession(t, pool, draining, drainingPresenceSession())
	private := insertPresenceAgent(t, pool, ownerID, "private")
	endpointAgentID := insertAgent(t, pool, ownerID, "https://example.test/presence-http", 0, "approved")
	var endpointSlug string
	require.NoError(t, pool.QueryRow(context.Background(), `SELECT slug FROM agents WHERE id = $1`, endpointAgentID).Scan(&endpointSlug))

	want := map[string]string{
		available.id.String(): "available",
		full.id.String():      "full",
		draining.id.String():  "draining",
		private.id.String():   "offline",
	}
	itemsByID := func(body map[string]any) map[string]map[string]any {
		out := map[string]map[string]any{}
		for _, raw := range body["items"].([]any) {
			item := raw.(map[string]any)
			out[item["id"].(string)] = item
		}
		return out
	}

	publicList := itemsByID(on.getJSON("/api/v1/agents?size=50", uuid.Nil))
	require.Equal(t, "available", publicList[available.id.String()]["connection_state"])
	require.Equal(t, "full", publicList[full.id.String()]["connection_state"])
	require.NotContains(t, publicList, draining.id.String(), "unlisted Agents are not in the public list")
	require.NotContains(t, publicList, private.id.String(), "private Agents are not in the public list")
	require.Contains(t, publicList, endpointAgentID.String())
	require.NotContains(t, publicList[endpointAgentID.String()], "connection_state", "only Runtime Agents carry a connection state")

	require.Equal(t, "available", on.getJSON("/api/v1/agents/"+available.slug, uuid.Nil)["connection_state"])
	require.Equal(t, "draining", on.getJSON("/api/v1/agents/"+draining.slug, strangerID)["connection_state"], "an unlisted Agent is visible by slug")
	require.NotContains(t, on.getJSON("/api/v1/agents/"+endpointSlug, uuid.Nil), "connection_state")
	require.Equal(t, http.StatusNotFound, on.get("/api/v1/agents/"+private.slug, strangerID).Code)
	require.Equal(t, http.StatusNotFound, on.get("/api/v1/creator/agents/by-slug/"+private.slug, strangerID).Code)
	require.Equal(t, http.StatusNotFound, on.get("/api/v1/creator/agents/"+private.id.String(), strangerID).Code)

	require.Equal(t, "offline", on.getJSON("/api/v1/creator/agents/by-slug/"+private.slug, ownerID)["connection_state"])
	require.Equal(t, "offline", on.getJSON("/api/v1/creator/agents/"+private.id.String(), ownerID)["connection_state"])
	require.Equal(t, "full", on.getJSON("/api/v1/creator/agents/"+full.id.String(), ownerID)["connection_state"])
	require.NotContains(t, on.getJSON("/api/v1/creator/agents/"+endpointAgentID.String(), ownerID), "connection_state")
	ownerList := itemsByID(on.getJSON("/api/v1/creator/agents?limit=100", ownerID))
	for id, state := range want {
		require.Equal(t, state, ownerList[id]["connection_state"], "owner list %s", id)
	}
	require.NotContains(t, ownerList[endpointAgentID.String()], "connection_state")
	require.Empty(t, itemsByID(on.getJSON("/api/v1/creator/agents?limit=100", strangerID)))

	measure := func(path string, userID uuid.UUID) int64 {
		before := counter.count.Load()
		require.Equal(t, http.StatusOK, on.get(path, userID).Code)
		return counter.count.Load() - before
	}
	publicOne := measure("/api/v1/agents?size=1", uuid.Nil)
	publicAll := measure("/api/v1/agents?size=50", uuid.Nil)
	require.Equal(t, publicOne, publicAll, "the public list must read connection states with one statement per page")
	ownerOne := measure("/api/v1/creator/agents?limit=1", ownerID)
	ownerAll := measure("/api/v1/creator/agents?limit=100", ownerID)
	require.Equal(t, ownerOne, ownerAll, "the owner list must read connection states with one statement per page")

	for _, probe := range []struct {
		path   string
		userID uuid.UUID
	}{
		{"/api/v1/agents?size=50", uuid.Nil},
		{"/api/v1/agents/" + available.slug, uuid.Nil},
		{"/api/v1/agents/" + draining.slug, strangerID},
		{"/api/v1/creator/agents/by-slug/" + private.slug, ownerID},
		{"/api/v1/creator/agents/" + full.id.String(), ownerID},
		{"/api/v1/creator/agents?limit=100", ownerID},
	} {
		rec := off.get(probe.path, probe.userID)
		require.Equal(t, http.StatusOK, rec.Code, probe.path)
		require.NotContains(t, rec.Body.String(), "connection_state", "switch off: %s", probe.path)
	}
}

func TestAgentPresenceWaitingReasons(t *testing.T) {
	cases := []struct {
		name          string
		sessions      []presenceSessionSpec
		wantEvent     string
		wantReason    string
		wantKeys      []string
		wantNotifying bool
	}{
		{
			name:          "offline",
			wantEvent:     "run.dispatch.waiting_runtime",
			wantReason:    "offline",
			wantKeys:      []string{"agent_id", "connection_mode", "next_action", "reason", "recommended_action", "waiting_reason"},
			wantNotifying: true,
		},
		{
			name:       "full",
			sessions:   []presenceSessionSpec{fullPresenceSession()},
			wantEvent:  "run.dispatch.pending",
			wantReason: "full",
			wantKeys:   []string{"agent_id", "connection_mode", "waiting_reason"},
		},
		{
			name:       "draining",
			sessions:   []presenceSessionSpec{drainingPresenceSession()},
			wantEvent:  "run.dispatch.pending",
			wantReason: "draining",
			wantKeys:   []string{"agent_id", "connection_mode", "waiting_reason"},
		},
		{
			name:      "available",
			sessions:  []presenceSessionSpec{freePresenceSession()},
			wantEvent: "run.dispatch.pending",
			wantKeys:  []string{"agent_id", "connection_mode"},
		},
		{
			name:      "full and free",
			sessions:  []presenceSessionSpec{fullPresenceSession(), freePresenceSession()},
			wantEvent: "run.dispatch.pending",
			wantKeys:  []string{"agent_id", "connection_mode"},
		},
		{
			name:       "draining and full",
			sessions:   []presenceSessionSpec{nodeDrainingPresenceSession(), nodeFullPresenceSession()},
			wantEvent:  "run.dispatch.pending",
			wantReason: "full",
			wantKeys:   []string{"agent_id", "connection_mode", "waiting_reason"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pool := setupTestDB(t)
			harness := newPresenceHarness(t, pool, true)
			ownerID := insertCreator(t, pool)
			callerID := insertRuntimeUser(t, pool)
			agent := insertPresenceAgent(t, pool, ownerID, "public")
			for _, spec := range tc.sessions {
				insertPresenceSession(t, pool, agent, spec)
			}

			created := harness.startRun(callerID, agent.id, "waiting-"+tc.name)
			require.Equal(t, http.StatusCreated, created.Code, created.Body.String())
			createdBody := decodePresenceObject(t, created.Body.Bytes())
			runID := uuid.MustParse(createdBody["run_id"].(string))
			facts := readPresenceRunFacts(t, pool, runID)
			require.Equal(t, tc.wantEvent, facts.eventType)
			require.Equal(t, tc.wantKeys, sortedPresenceKeys(facts.eventPayload))
			requirePresenceWindow(t, facts, presenceDefaultDispatchWindow, presenceDefaultRunWindow)

			detail := harness.getJSON("/api/v1/runs/"+runID.String(), callerID)
			ownerDetail := harness.getJSON("/api/v1/runs/"+runID.String(), ownerID)
			if tc.wantReason == "" {
				require.NotContains(t, facts.eventPayload, "waiting_reason")
				require.NotContains(t, createdBody, "waiting_reason")
				require.NotContains(t, detail, "waiting_reason")
				require.NotContains(t, ownerDetail, "waiting_reason")
			} else {
				require.Equal(t, tc.wantReason, facts.eventPayload["waiting_reason"])
				require.Equal(t, tc.wantReason, createdBody["waiting_reason"])
				require.Equal(t, tc.wantReason, detail["waiting_reason"])
				require.Equal(t, tc.wantReason, ownerDetail["waiting_reason"])
			}
			if tc.wantReason == "offline" {
				require.Equal(t, "runtime_offline", facts.eventPayload["reason"])
				require.Equal(t, "start_worker", facts.eventPayload["recommended_action"])
			}

			notifications := listPresenceNotifications(t, pool, ownerID)
			if !tc.wantNotifying {
				require.Empty(t, notifications, "only an offline wait notifies the owner")
				return
			}
			require.Len(t, notifications, 1)
			require.Equal(t, "agent_run_waiting", notifications[0].kind)
			require.Equal(t, agent.id, notifications[0].resourceID)
			require.Equal(t, 1, notifications[0].count)
			require.False(t, notifications[0].read)
			require.Nil(t, notifications[0].sourceAlertID)
			require.JSONEq(t, `{"waiting_reason":"offline"}`, notifications[0].payload)
			require.NotContains(t, notifications[0].payload, callerID.String())
			require.NotContains(t, notifications[0].payload, "synthetic waiting input")
			require.Empty(t, listPresenceNotifications(t, pool, callerID))
		})
	}
}

func TestAgentPresenceSynchronousAndEndpointRunsAreUnchanged(t *testing.T) {
	pool := setupTestDB(t)
	harness := newPresenceHarness(t, pool, true)
	ownerID := insertCreator(t, pool)
	callerID := insertRuntimeUser(t, pool)
	offline := insertPresenceAgent(t, pool, ownerID, "public")

	rejected := harness.do(presenceCall{
		method:  http.MethodPost,
		path:    "/api/v1/run",
		token:   presenceJWT(t, callerID),
		body:    map[string]any{"agent_id": offline.id.String(), "input": map[string]any{"text": "sync"}},
		headers: map[string]string{"Idempotency-Key": "sync-offline"},
	})
	require.Equal(t, http.StatusConflict, rejected.Code, rejected.Body.String())
	require.Zero(t, countPresenceRuns(t, pool, callerID))
	require.Empty(t, listPresenceNotifications(t, pool, ownerID))

	endpointAgentID := insertAgent(t, pool, ownerID, "https://127.0.0.1:9/unreachable", 0, "approved")
	require.Equal(t, http.StatusOK, harness.setOfflineWait(ownerID, endpointAgentID, 3600).Code)
	runID := harness.startRunID(callerID, endpointAgentID, "endpoint-run")
	require.Eventually(t, func() bool {
		var status string
		if err := pool.QueryRow(context.Background(), `SELECT status FROM runs WHERE id = $1`, runID).Scan(&status); err != nil {
			return false
		}
		return status != "running"
	}, 30*time.Second, 100*time.Millisecond, "the endpoint Run must settle before the fixture is torn down")
	var dispatchSeconds, runSeconds float64
	require.NoError(t, pool.QueryRow(context.Background(), `
SELECT EXTRACT(EPOCH FROM dispatch_deadline_at - started_at)::float8,
       EXTRACT(EPOCH FROM run_deadline_at - started_at)::float8
FROM runs WHERE id = $1`, runID).Scan(&dispatchSeconds, &runSeconds))
	require.InDelta(t, 30, dispatchSeconds, 5, "an endpoint Agent keeps the endpoint dispatch window")
	require.InDelta(t, 90, runSeconds, 5, "an endpoint Agent keeps the endpoint run window")
	detail := harness.getJSON("/api/v1/runs/"+runID.String(), callerID)
	require.NotContains(t, detail, "waiting_reason")
	require.Empty(t, listPresenceNotifications(t, pool, ownerID))
}

func TestAgentPresenceOfflineWaitWindow(t *testing.T) {
	pool := setupTestDB(t)
	harness := newPresenceHarness(t, pool, true)
	ownerID := insertCreator(t, pool)
	callerID := insertRuntimeUser(t, pool)

	t.Run("no settings row keeps ten minutes", func(t *testing.T) {
		agent := insertPresenceAgent(t, pool, ownerID, "public")
		facts := readPresenceRunFacts(t, pool, harness.startRunID(callerID, agent.id, "window-default"))
		requirePresenceWindow(t, facts, presenceDefaultDispatchWindow, presenceDefaultRunWindow)
	})

	for _, seconds := range []int{60, 3600, 86400} {
		t.Run("configured "+time.Duration(seconds*int(time.Second)).String(), func(t *testing.T) {
			agent := insertPresenceAgent(t, pool, ownerID, "public")
			require.Equal(t, http.StatusOK, harness.setOfflineWait(ownerID, agent.id, seconds).Code)
			facts := readPresenceRunFacts(t, pool, harness.startRunID(callerID, agent.id, "window-configured"))
			require.Equal(t, "offline", facts.eventPayload["waiting_reason"])
			wait := time.Duration(seconds) * time.Second
			requirePresenceWindow(t, facts, wait, wait+50*time.Minute)
		})
	}

	t.Run("creator calling their own offline Agent", func(t *testing.T) {
		agent := insertPresenceAgent(t, pool, ownerID, "private")
		require.Equal(t, http.StatusOK, harness.setOfflineWait(ownerID, agent.id, 1800).Code)
		before := len(listPresenceNotifications(t, pool, ownerID))
		facts := readPresenceRunFacts(t, pool, harness.startRunID(ownerID, agent.id, "window-creator"))
		require.Equal(t, "offline", facts.eventPayload["waiting_reason"])
		requirePresenceWindow(t, facts, 30*time.Minute, 80*time.Minute)
		require.Len(t, listPresenceNotifications(t, pool, ownerID), before, "the creator is not notified about their own wait")
	})

	for name, spec := range map[string]presenceSessionSpec{
		"available": freePresenceSession(),
		"full":      fullPresenceSession(),
		"draining":  drainingPresenceSession(),
	} {
		t.Run("online and "+name+" keeps ten minutes", func(t *testing.T) {
			agent := insertPresenceAgent(t, pool, ownerID, "public")
			insertPresenceSession(t, pool, agent, spec)
			require.Equal(t, http.StatusOK, harness.setOfflineWait(ownerID, agent.id, 3600).Code)
			facts := readPresenceRunFacts(t, pool, harness.startRunID(callerID, agent.id, "window-online-"+name))
			requirePresenceWindow(t, facts, presenceDefaultDispatchWindow, presenceDefaultRunWindow)
		})
	}
}

func TestAgentPresenceIdempotentRetry(t *testing.T) {
	pool := setupTestDB(t)
	harness := newPresenceHarness(t, pool, true)
	ownerID := insertCreator(t, pool)
	callerID := insertRuntimeUser(t, pool)
	agent := insertPresenceAgent(t, pool, ownerID, "public")
	require.Equal(t, http.StatusOK, harness.setOfflineWait(ownerID, agent.id, 1200).Code)

	first := harness.startRunID(callerID, agent.id, "retry-key")
	before := readPresenceRunFacts(t, pool, first)
	require.Equal(t, http.StatusOK, harness.setOfflineWait(ownerID, agent.id, 7200).Code)
	replayed := harness.startRun(callerID, agent.id, "retry-key")
	require.Contains(t, []int{http.StatusOK, http.StatusAccepted}, replayed.Code, replayed.Body.String())
	require.Equal(t, "true", replayed.Header().Get("Idempotency-Replayed"))
	require.Equal(t, first.String(), decodePresenceObject(t, replayed.Body.Bytes())["run_id"])

	after := readPresenceRunFacts(t, pool, first)
	require.Equal(t, before.dispatchWindow, after.dispatchWindow, "a retry must not move the deadlines")
	require.Equal(t, before.runWindow, after.runWindow)
	require.Equal(t, 1, countPresenceRuns(t, pool, callerID))
	var dispatchEvents int
	require.NoError(t, pool.QueryRow(context.Background(),
		`SELECT count(*) FROM run_events WHERE run_id = $1 AND event_type LIKE 'run.dispatch.%'`, first).Scan(&dispatchEvents))
	require.Equal(t, 1, dispatchEvents)
	notifications := listPresenceNotifications(t, pool, ownerID)
	require.Len(t, notifications, 1)
	require.Equal(t, 1, notifications[0].count, "a retry is not another wait")
}

func TestAgentPresenceSwitchOffIsUnchanged(t *testing.T) {
	pool := setupTestDB(t)
	ownerID := insertCreator(t, pool)
	callerID := insertRuntimeUser(t, pool)
	on := newPresenceHarness(t, pool, true)

	configured := insertPresenceAgent(t, pool, ownerID, "public")
	require.Equal(t, http.StatusOK, on.setOfflineWait(ownerID, configured.id, 3600).Code)
	waitingWhileOn := on.startRunID(callerID, configured.id, "switch-on")
	require.Len(t, listPresenceNotifications(t, pool, ownerID), 1)

	off := newPresenceHarness(t, pool, false)
	for _, route := range []presenceCall{
		{method: http.MethodGet, path: "/api/v1/notifications", token: presenceJWT(t, ownerID)},
		{method: http.MethodPost, path: "/api/v1/notifications/" + uuid.NewString() + "/read", token: presenceJWT(t, ownerID)},
		{method: http.MethodPut, path: "/api/v1/creator/agents/" + configured.id.String() + "/owner-settings", token: presenceJWT(t, ownerID), body: map[string]any{"offline_wait_seconds": 900}},
		{method: http.MethodGet, path: "/api/v1/creator/agents/" + configured.id.String() + "/owner-settings", token: presenceJWT(t, ownerID)},
	} {
		rec := off.do(route)
		require.Contains(t, []int{http.StatusNotFound, http.StatusMethodNotAllowed}, rec.Code, "%s %s must not be registered: %s", route.method, route.path, rec.Body.String())
	}

	offlineRun := off.startRun(callerID, configured.id, "switch-off-offline")
	require.Equal(t, http.StatusCreated, offlineRun.Code, offlineRun.Body.String())
	offlineBody := decodePresenceObject(t, offlineRun.Body.Bytes())
	require.NotContains(t, offlineBody, "waiting_reason")
	offlineID := uuid.MustParse(offlineBody["run_id"].(string))
	offlineFacts := readPresenceRunFacts(t, pool, offlineID)
	require.Equal(t, "run.dispatch.waiting_runtime", offlineFacts.eventType)
	require.Equal(t, []string{"agent_id", "connection_mode", "next_action", "reason", "recommended_action"}, sortedPresenceKeys(offlineFacts.eventPayload))
	requirePresenceWindow(t, offlineFacts, presenceDefaultDispatchWindow, presenceDefaultRunWindow)
	require.NotContains(t, off.getJSON("/api/v1/runs/"+offlineID.String(), callerID), "waiting_reason")
	require.NotContains(t, off.getJSON("/api/v1/runs/"+waitingWhileOn.String(), callerID), "waiting_reason",
		"switch off: a reason recorded earlier stays in its event and is not surfaced on the Run")

	busy := insertPresenceAgent(t, pool, ownerID, "public")
	insertPresenceSession(t, pool, busy, fullPresenceSession())
	busyID := off.startRunID(callerID, busy.id, "switch-off-full")
	busyFacts := readPresenceRunFacts(t, pool, busyID)
	require.Equal(t, "run.dispatch.pending", busyFacts.eventType)
	require.Equal(t, []string{"agent_id", "connection_mode"}, sortedPresenceKeys(busyFacts.eventPayload))
	require.NotContains(t, off.getJSON("/api/v1/runs/"+busyID.String(), callerID), "waiting_reason")

	events := off.get("/api/v1/runs/"+offlineID.String()+"/events", callerID)
	require.Equal(t, http.StatusOK, events.Code)
	require.NotContains(t, events.Body.String(), "waiting_reason")

	notifications := listPresenceNotifications(t, pool, ownerID)
	require.Len(t, notifications, 1, "switch off: no waiting notification is written, the earlier one is kept")
	require.Equal(t, 1, notifications[0].count)
	var storedWait int
	require.NoError(t, pool.QueryRow(context.Background(),
		`SELECT offline_wait_seconds FROM agent_owner_settings WHERE agent_id = $1`, configured.id).Scan(&storedWait))
	require.Equal(t, 3600, storedWait, "switch off keeps the stored setting")
	var recordedReason string
	require.NoError(t, pool.QueryRow(context.Background(), `
SELECT payload->>'waiting_reason' FROM run_events
WHERE run_id = $1 AND event_type = 'run.dispatch.waiting_runtime'`, waitingWhileOn).Scan(&recordedReason))
	require.Equal(t, "offline", recordedReason, "switch off keeps events recorded earlier")

	manifestOff := off.getJSON("/.well-known/openlinker.json", uuid.Nil)
	require.Equal(t, false, manifestOff["features"].(map[string]any)["agent_presence"])
	manifestOn := on.getJSON("/.well-known/openlinker.json", uuid.Nil)
	require.Equal(t, true, manifestOn["features"].(map[string]any)["agent_presence"])

	back := newPresenceHarness(t, pool, true)
	settings := back.getJSON("/api/v1/creator/agents/"+configured.id.String()+"/owner-settings", ownerID)
	require.EqualValues(t, 3600, settings["offline_wait_seconds"], "switching back on finds the stored setting")
	require.False(t, strings.Contains(back.get("/api/v1/agents/"+busy.slug, uuid.Nil).Body.String(), `"connection_state":"offline"`))
}
