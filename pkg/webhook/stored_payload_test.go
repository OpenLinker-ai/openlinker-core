package webhook

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	runtimepkg "github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func TestStoredTaskCallbacksAreFilteredBeforeSending(t *testing.T) {
	token := "seller-endpoint-token"
	creatorID, buyer, runID := uuid.New(), uuid.New(), uuid.New()
	run := db.Run{ID: runID, UserID: buyer, AgentID: uuid.New()}
	agent := &db.Agent{ID: run.AgentID, CreatorID: creatorID, EndpointAuthHeader: &token}
	var body string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		body = string(raw)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	for name, stored := range map[string]string{
		"native": `{"event_id":"e","sequence":3,"payload":{"output":{"origin":"203.0.113.7","marker":"kept","note":"seller-endpoint-token"},"error_message":"echo: {\"headers\":{\"Cookie\":\"private-cookie\"}}"}}`,
		"a2a":    `{"statusUpdate":{"status":{"message":{"parts":[{"text":"kept seller-endpoint-token"}]}},"metadata":{"openlinker_original_body":{"origin":"203.0.113.7"}}}}`,
	} {
		t.Run(name, func(t *testing.T) {
			effectID, subscriptionID := uuid.New(), uuid.New()
			delivery := db.TaskCallbackDelivery{
				ID: effectID, SubscriptionID: subscriptionID, RunEventID: effectID, Status: "pending",
				AttemptCount: 1, EffectOutboxID: &effectID, Payload: []byte(stored),
			}
			row := db.GetTaskCallbackDeliveryByIDRow{
				TaskCallbackDelivery: delivery, TargetURL: server.URL, Secret: "secret", EventType: "run.completed",
				OwnerUserID: buyer, RunID: runID,
			}
			requireFiltered := func() {
				t.Helper()
				for _, leaked := range []string{token, "203.0.113.7", "private-cookie"} {
					require.NotContains(t, body, leaked)
				}
				require.Contains(t, body, "kept")
			}

			direct := &fakeWebhookQueries{run: run, agent: agent, runDeliveryRow: row}
			svc := &Service{queries: direct, httpClient: server.Client()}
			require.NoError(t, svc.AttemptTaskCallbackDelivery(context.Background(), effectID))
			requireFiltered()

			row.OwnerUserID = creatorID
			owned := &fakeWebhookQueries{run: run, agent: agent, runDeliveryRow: row}
			svc = &Service{queries: owned, httpClient: server.Client()}
			require.NoError(t, svc.AttemptTaskCallbackDelivery(context.Background(), effectID))
			require.Equal(t, stored, body)

			effects := &fakeWebhookEffectQueries{
				run: run, agent: agent, taskDelivery: delivery,
				subscription: db.TaskCallbackSubscription{ID: subscriptionID, RunID: runID, OwnerUserID: buyer, TargetURL: server.URL, Secret: "secret", Status: "active"},
				event:        db.RunEvent{ID: effectID, RunID: runID, EventType: "run.completed"},
			}
			svc = &Service{effectQueries: effects, httpClient: server.Client()}
			lease := uuid.New()
			result := svc.AttemptTaskCallbackEffect(context.Background(), db.RunEffectOutbox{
				ID: effectID, RunID: runID, TerminalEventID: effectID, EffectType: runtimepkg.RunEffectTypeTaskCallback,
				TargetKey: "subscription:" + subscriptionID.String(), Status: "processing", LeaseOwner: &lease, AttemptCount: 2, MaxAttempts: 3,
			})
			require.True(t, result.Succeeded)
			requireFiltered()
			require.Equal(t, stored, string(effects.taskDelivery.Payload))
		})
	}
}
