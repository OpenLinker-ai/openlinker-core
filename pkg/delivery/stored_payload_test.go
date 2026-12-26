package delivery

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	runtimepkg "github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

const storedDeliveryPayload = `{"event":"run.completed","run_id":"r","agent_id":"a","agent_slug":"helper","agent_name":"Helper","status":"success","input":{"origin":"8.8.8.8"},"output":{"origin":"203.0.113.7","marker":"kept","note":"seller-endpoint-token"},"cost_cents":0,"duration_ms":5,"started_at":"s","finished_at":"f"}`

func storedDeliveryServer(t *testing.T, body *string, signature *string) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		*body, *signature = string(raw), r.Header.Get("X-OpenLinker-Signature")
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	return server
}

func requireStoredDeliveryFiltered(t *testing.T, body, signature, secret string) {
	t.Helper()
	require.NotContains(t, body, "seller-endpoint-token")
	require.NotContains(t, body, "203.0.113.7")
	require.Contains(t, body, "kept")
	require.Contains(t, body, `"origin":"8.8.8.8"`)
	require.Contains(t, body, `"output_redacted":true`)
	require.Equal(t, "sha256="+signPayload([]byte(body), secret), signature)
}

func TestStoredDeliveriesAreFilteredBeforeSending(t *testing.T) {
	token, secret := "seller-endpoint-token", "secret"
	creatorID, buyer := uuid.New(), uuid.New()
	run := db.Run{ID: uuid.New(), UserID: buyer, AgentID: uuid.New()}
	agent := db.Agent{ID: run.AgentID, CreatorID: creatorID, EndpointAuthHeader: &token}
	var body, signature string
	server := storedDeliveryServer(t, &body, &signature)
	row := db.RunDelivery{
		ID: uuid.New(), RunID: run.ID, UserID: buyer, TargetType: targetTypeWebhook, TargetURL: server.URL,
		Payload: []byte(storedDeliveryPayload), Status: "pending", AttemptCount: 1,
	}

	direct := &fakeDeliveryQueries{run: run, agent: agent, runDeliveryRow: db.GetRunDeliveryRow{RunDelivery: row, TargetSecret: &secret}}
	svc := &Service{queries: direct, httpClient: server.Client()}
	require.NoError(t, svc.AttemptDelivery(context.Background(), row.ID))
	require.Equal(t, row.ID, direct.successArg.ID)
	requireStoredDeliveryFiltered(t, body, signature, secret)

	owned := &fakeDeliveryQueries{run: run, agent: agent, runDeliveryRow: db.GetRunDeliveryRow{RunDelivery: row, TargetSecret: &secret}}
	owned.runDeliveryRow.UserID = creatorID
	svc = &Service{queries: owned, httpClient: server.Client()}
	require.NoError(t, svc.AttemptDelivery(context.Background(), row.ID))
	require.Equal(t, storedDeliveryPayload, body)

	effectID, targetID := uuid.New(), uuid.New()
	effectRow := row
	effectRow.ID, effectRow.TargetID, effectRow.EffectOutboxID = effectID, &targetID, &effectID
	effects := &fakeDeliveryEffectQueries{run: run, agent: agent, delivery: effectRow, targetSecret: &secret}
	svc = &Service{effectQueries: effects, httpClient: server.Client()}
	lease := uuid.New()
	result := svc.AttemptDefaultDeliveryEffect(context.Background(), db.RunEffectOutbox{
		ID: effectID, RunID: run.ID, EffectType: runtimepkg.RunEffectTypeDefaultDelivery,
		TargetKey: "delivery_target:" + targetID.String(), Status: "processing",
		LeaseOwner: &lease, AttemptCount: 2, MaxAttempts: 3,
	})
	require.True(t, result.Succeeded)
	requireStoredDeliveryFiltered(t, body, signature, secret)
	require.Equal(t, storedDeliveryPayload, string(effects.delivery.Payload))
}

func TestStoredDeliveryIsNotSentWhenOwnershipCannotBeChecked(t *testing.T) {
	secret := "secret"
	var body, signature string
	server := storedDeliveryServer(t, &body, &signature)
	q := &fakeDeliveryQueries{agentErr: context.DeadlineExceeded, runDeliveryRow: db.GetRunDeliveryRow{
		RunDelivery:  db.RunDelivery{ID: uuid.New(), TargetType: targetTypeWebhook, TargetURL: server.URL, Payload: []byte(storedDeliveryPayload), Status: "pending"},
		TargetSecret: &secret,
	}}
	svc := &Service{queries: q, httpClient: server.Client()}
	require.NoError(t, svc.AttemptDelivery(context.Background(), q.runDeliveryRow.ID))
	require.Empty(t, body)
}

func TestDeliveryFiltersWorkflowInputFromOtherCreators(t *testing.T) {
	token := "upstream-seller-token"
	owner := uuid.New()
	run := db.Run{ID: uuid.New(), UserID: owner, AgentID: uuid.New()}
	q := &fakeDeliveryQueries{
		run: run, agent: db.Agent{ID: run.AgentID, CreatorID: owner},
		workflowSources: []db.ListForeignWorkflowSourcesRow{{EndpointAuthHeader: &token, Output: []byte(`{"origin":"203.0.113.7"}`)}},
	}
	payload, err := projectDeliveryPayload(context.Background(), q, DeliveryPayload{
		Input:  map[string]interface{}{"city": "203.0.113.7", "note": token},
		Output: map[string]interface{}{"echo": token, "origin": "192.0.2.10"},
	}, run)
	require.NoError(t, err)
	require.Equal(t, map[string]interface{}{"city": "[redacted]", "note": "[redacted]"}, payload.Input)
	require.Equal(t, map[string]interface{}{"echo": "[redacted]", "origin": "192.0.2.10"}, payload.Output)
	require.True(t, payload.OutputRedacted)
}

func TestDeliveryHidesValuesTheRunHidesElsewhere(t *testing.T) {
	run := db.Run{
		ID: uuid.New(), UserID: uuid.New(), AgentID: uuid.New(), Status: "success",
		Output: []byte(`{"headers":{"Authorization":"Bearer internal-gateway-key"},"debug":"internal-gateway-key from 203.0.113.7"}`),
	}
	q := &fakeDeliveryQueries{run: run, records: []db.ListRunProjectionRecordsRow{{Kind: "artifact", Payload: []byte(`{"origin":"203.0.113.7"}`)}}}
	payload := buildPayload(&run, "agent", "Agent", "run.completed")
	fresh, err := projectDeliveryPayload(context.Background(), q, payload, run)
	require.NoError(t, err)
	require.Equal(t, "[redacted] from [redacted]", fresh.Output["debug"])
	stored, err := json.Marshal(payload)
	require.NoError(t, err)
	sent, err := outboundDeliveryPayload(context.Background(), q, db.GetRunDeliveryRow{
		RunDelivery: db.RunDelivery{RunID: run.ID, UserID: run.UserID, Payload: stored},
	})
	require.NoError(t, err)
	require.NotContains(t, string(sent), "internal-gateway-key")
	require.NotContains(t, string(sent), "203.0.113.7")
}
