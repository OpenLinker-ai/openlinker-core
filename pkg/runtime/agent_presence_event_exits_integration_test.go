package runtime_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/usertoken"
	"github.com/OpenLinker-ai/openlinker-core/pkg/webhook"
)

const recordedWaitingReasonKey = "waiting_reason"

func (h *presenceHarness) stream(path string, userID uuid.UUID, open time.Duration, whileOpen func()) string {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), open)
	defer cancel()
	req := httptest.NewRequest(http.MethodGet, path, nil).WithContext(ctx)
	req.Header.Set("Authorization", "Bearer "+presenceJWT(h.t, userID))
	req.Header.Set("Accept", "text/event-stream")
	rec := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.echo.ServeHTTP(rec, req)
	}()
	if whileOpen != nil {
		whileOpen()
	}
	select {
	case <-done:
	case <-time.After(open + 10*time.Second):
		h.t.Fatalf("stream %s did not end after its context expired", path)
	}
	require.Equal(h.t, http.StatusOK, rec.Code, "%s: %s", path, rec.Body.String())
	return rec.Body.String()
}

type callbackStub struct {
	mu     sync.Mutex
	bodies []string
	status int
	server *httptest.Server
}

func newCallbackStub(t *testing.T, status int) *callbackStub {
	t.Helper()
	stub := &callbackStub{status: status}
	stub.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		stub.mu.Lock()
		stub.bodies = append(stub.bodies, string(raw))
		status := stub.status
		stub.mu.Unlock()
		w.WriteHeader(status)
	}))
	t.Cleanup(stub.server.Close)
	return stub
}

func (s *callbackStub) setStatus(status int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.status = status
}

func (s *callbackStub) received() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.bodies...)
}

func (s *callbackStub) waitFor(t *testing.T, count int) []string {
	t.Helper()
	require.Eventually(t, func() bool { return len(s.received()) >= count }, 15*time.Second, 50*time.Millisecond,
		"the callback target received %d deliveries, want %d", len(s.received()), count)
	return s.received()
}

func storedDispatchPayload(t *testing.T, pool *pgxpool.Pool, runID uuid.UUID) map[string]any {
	t.Helper()
	var raw []byte
	require.NoError(t, pool.QueryRow(context.Background(), `
SELECT payload FROM run_events
WHERE run_id = $1 AND event_type LIKE 'run.dispatch.%'
ORDER BY sequence ASC LIMIT 1`, runID).Scan(&raw))
	return decodePresenceObject(t, raw)
}

func TestAgentPresenceOffHidesRecordedWaitingReasons(t *testing.T) {
	pool := setupTestDB(t)
	on := newPresenceHarness(t, pool, true)
	off := newPresenceHarness(t, pool, false)
	ctx := context.Background()
	ownerID := insertCreator(t, pool)
	callerID := insertRuntimeUser(t, pool)

	offlineAgent := insertPresenceAgent(t, pool, ownerID, "public")
	offlineRun := on.startRunID(callerID, offlineAgent.id, "exit-offline")
	fullAgent := insertPresenceAgent(t, pool, ownerID, "public")
	insertPresenceSession(t, pool, fullAgent, fullPresenceSession())
	fullRun := on.startRunID(callerID, fullAgent.id, "exit-full")
	require.Equal(t, "offline", storedDispatchPayload(t, pool, offlineRun)[recordedWaitingReasonKey])
	require.Equal(t, "full", storedDispatchPayload(t, pool, fullRun)[recordedWaitingReasonKey])

	dispatchEvent := func(body string, eventType string) map[string]any {
		t.Helper()
		var page struct {
			Items []struct {
				EventType string         `json:"event_type"`
				Payload   map[string]any `json:"payload"`
			} `json:"items"`
		}
		require.NoError(t, json.Unmarshal([]byte(body), &page), body)
		for _, item := range page.Items {
			if item.EventType == eventType {
				return item.Payload
			}
		}
		t.Fatalf("no %s event in %s", eventType, body)
		return nil
	}

	t.Run("event list", func(t *testing.T) {
		for _, run := range []struct {
			id        uuid.UUID
			eventType string
			reason    string
			keys      []string
		}{
			{offlineRun, "run.dispatch.waiting_runtime", "offline", []string{"agent_id", "connection_mode", "next_action", "reason", "recommended_action"}},
			{fullRun, "run.dispatch.pending", "full", []string{"agent_id", "connection_mode"}},
		} {
			path := "/api/v1/runs/" + run.id.String() + "/events"
			visible := dispatchEvent(on.get(path, callerID).Body.String(), run.eventType)
			require.Equal(t, run.reason, visible[recordedWaitingReasonKey], "switch on keeps the recorded reason")
			hidden := off.get(path, callerID)
			require.Equal(t, http.StatusOK, hidden.Code)
			require.NotContains(t, hidden.Body.String(), recordedWaitingReasonKey)
			require.Equal(t, run.keys, sortedPresenceKeys(dispatchEvent(hidden.Body.String(), run.eventType)),
				"switch off returns exactly today's fields")
		}
	})

	t.Run("sse replay", func(t *testing.T) {
		for _, run := range []struct {
			id        uuid.UUID
			eventType string
		}{{offlineRun, "run.dispatch.waiting_runtime"}, {fullRun, "run.dispatch.pending"}} {
			path := "/api/v1/runs/" + run.id.String() + "/stream"
			shown := on.stream(path, callerID, 1500*time.Millisecond, nil)
			require.Contains(t, shown, "event: "+run.eventType)
			require.Contains(t, shown, recordedWaitingReasonKey)
			hidden := off.stream(path, callerID, 1500*time.Millisecond, nil)
			require.Contains(t, hidden, "event: "+run.eventType)
			require.NotContains(t, hidden, recordedWaitingReasonKey)
		}
	})

	t.Run("sse live", func(t *testing.T) {
		liveRun := on.startRunID(callerID, fullAgent.id, "exit-live")
		var lastSequence int32
		require.NoError(t, pool.QueryRow(ctx, `SELECT max(sequence) FROM run_events WHERE run_id = $1`, liveRun).Scan(&lastSequence))
		payload, err := json.Marshal(map[string]any{
			"agent_id": fullAgent.id.String(), "connection_mode": "runtime", recordedWaitingReasonKey: "full", "marker": "LIVE-DISPATCH-EVENT",
		})
		require.NoError(t, err)
		appendLive := func() {
			time.Sleep(400 * time.Millisecond)
			_, appendErr := db.New(pool).CreateRunEvent(ctx, db.CreateRunEventParams{
				RunID: liveRun, EventType: "run.dispatch.pending", Payload: payload,
			})
			require.NoError(t, appendErr)
		}
		path := "/api/v1/runs/" + liveRun.String() + "/stream?after_sequence=" + strings.TrimSpace(jsonNumber(lastSequence))
		hidden := off.stream(path, callerID, 4*time.Second, appendLive)
		require.Contains(t, hidden, "LIVE-DISPATCH-EVENT", "the event appended while the stream was open must be delivered")
		require.NotContains(t, hidden, recordedWaitingReasonKey)
	})

	t.Run("mcp list_run_events", func(t *testing.T) {
		token, err := usertoken.NewService(pool).Create(ctx, callerID, &usertoken.CreateRequest{
			Name: "event exits", Scopes: []string{"agents:run", "runs:read"},
		})
		require.NoError(t, err)
		call := func(h *presenceHarness, path string, body any) string {
			rec := h.do(presenceCall{method: http.MethodPost, path: path, token: token.PlaintextToken, body: body})
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			return rec.Body.String()
		}
		rest := map[string]any{"run_id": fullRun.String()}
		rpc := map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": map[string]any{
			"name": "list_run_events", "arguments": map[string]any{"run_id": fullRun.String()},
		}}
		require.Contains(t, call(on, "/api/v1/mcp/list_run_events", rest), recordedWaitingReasonKey)
		require.Contains(t, call(on, "/api/v1/mcp", rpc), recordedWaitingReasonKey)
		hiddenREST := call(off, "/api/v1/mcp/list_run_events", rest)
		require.Contains(t, hiddenREST, "run.dispatch.pending")
		require.NotContains(t, hiddenREST, recordedWaitingReasonKey)
		hiddenRPC := call(off, "/api/v1/mcp", rpc)
		require.Contains(t, hiddenRPC, "run.dispatch.pending")
		require.NotContains(t, hiddenRPC, recordedWaitingReasonKey)
	})

	t.Run("a2a task subscription", func(t *testing.T) {
		a2aCaller := insertRuntimeUser(t, pool)
		rec := on.do(presenceCall{
			method: http.MethodPost,
			path:   "/api/v1/a2a/agents/" + fullAgent.slug,
			token:  presenceJWT(t, a2aCaller),
			body:   `{"jsonrpc":"2.0","id":"exit","method":"SendMessage","params":{"message":{"messageId":"exit-message","role":"user","parts":[{"text":"hello"}]},"configuration":{"returnImmediately":true}}}`,
		})
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		taskRun := latestPresenceRun(t, pool, a2aCaller, fullAgent.id)
		require.Equal(t, "full", storedDispatchPayload(t, pool, taskRun)[recordedWaitingReasonKey])
		path := "/api/v1/a2a/agents/" + fullAgent.slug + "/tasks/" + taskRun.String() + "/subscribe"
		shown := on.stream(path, a2aCaller, 2500*time.Millisecond, nil)
		require.Contains(t, shown, "run.dispatch.pending")
		require.Contains(t, shown, recordedWaitingReasonKey)
		hidden := off.stream(path, a2aCaller, 2500*time.Millisecond, nil)
		require.Contains(t, hidden, "run.dispatch.pending")
		require.NotContains(t, hidden, recordedWaitingReasonKey)
	})

	t.Run("task callback for a late subscriber", func(t *testing.T) {
		for _, shape := range []struct {
			name     string
			metadata map[string]any
			marker   string
		}{
			{"plain", nil, `"payload"`},
			{"a2a stream response", map[string]any{"openlinker_a2a_stream_response": true}, "openlinker_original_body"},
		} {
			t.Run(shape.name, func(t *testing.T) {
				subscribe := func(h *presenceHarness) string {
					stub := newCallbackStub(t, http.StatusOK)
					body := map[string]any{"target_url": stub.server.URL + "/callback", "event_types": []string{"run.dispatch.pending"}}
					if shape.metadata != nil {
						body["metadata"] = shape.metadata
					}
					rec := h.do(presenceCall{
						method: http.MethodPost, path: "/api/v1/runs/" + fullRun.String() + "/task-callbacks",
						token: presenceJWT(t, callerID), body: body,
					})
					require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
					return stub.waitFor(t, 1)[0]
				}
				shown := subscribe(on)
				require.Contains(t, shown, shape.marker)
				require.Contains(t, shown, recordedWaitingReasonKey)
				hidden := subscribe(off)
				require.Contains(t, hidden, shape.marker)
				require.Contains(t, hidden, "run.dispatch.pending")
				require.NotContains(t, hidden, recordedWaitingReasonKey)
			})
		}
	})

	t.Run("task callback delivery queued while on", func(t *testing.T) {
		stub := newCallbackStub(t, http.StatusInternalServerError)
		rec := on.do(presenceCall{
			method: http.MethodPost,
			path:   "/api/v1/runs",
			token:  presenceJWT(t, callerID),
			body: map[string]any{
				"agent_id": fullAgent.id.String(), "input": map[string]any{"text": "queued callback"},
				"task_callback": map[string]any{"url": stub.server.URL + "/callback", "eventTypes": []string{"run.dispatch.pending"}},
			},
			headers: map[string]string{"Idempotency-Key": "exit-queued-callback"},
		})
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		queuedRun := uuid.MustParse(decodePresenceObject(t, rec.Body.Bytes())["run_id"].(string))
		first := stub.waitFor(t, 1)[0]
		require.Contains(t, first, recordedWaitingReasonKey, "the delivery was built while the switch was on")
		var deliveryID uuid.UUID
		var stored string
		require.Eventually(t, func() bool {
			err := pool.QueryRow(ctx, `
SELECT d.id, d.payload::text
FROM task_callback_deliveries d
JOIN task_callback_subscriptions s ON s.id = d.subscription_id
WHERE s.run_id = $1 AND d.status = 'pending' AND d.attempt_count >= 1`, queuedRun).Scan(&deliveryID, &stored)
			return err == nil
		}, 15*time.Second, 50*time.Millisecond, "the failed first attempt must leave a pending delivery")
		require.Contains(t, stored, recordedWaitingReasonKey)

		stub.setStatus(http.StatusOK)
		require.NoError(t, webhook.NewService(pool, off.cfg).AttemptTaskCallbackDelivery(ctx, deliveryID))
		bodies := stub.waitFor(t, 2)
		require.NotContains(t, bodies[1], recordedWaitingReasonKey, "a retry sent while the switch is off hides the reason")
		require.Contains(t, bodies[1], "run.dispatch.pending")
		var kept string
		require.NoError(t, pool.QueryRow(ctx, `SELECT payload::text FROM task_callback_deliveries WHERE id = $1`, deliveryID).Scan(&kept))
		require.Equal(t, stored, kept, "the stored delivery is not rewritten")
	})

	require.Equal(t, "offline", storedDispatchPayload(t, pool, offlineRun)[recordedWaitingReasonKey], "stored events are not modified")
	require.Equal(t, "full", storedDispatchPayload(t, pool, fullRun)[recordedWaitingReasonKey])
}

func jsonNumber(value int32) string {
	raw, _ := json.Marshal(value)
	return string(raw)
}
