package webhook

import (
	"context"
	"encoding/json"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
)

type countingWebhookQueries struct {
	*fakeWebhookQueries
	loads atomic.Int32
}

func (q *countingWebhookQueries) ListRunProjectionRecords(ctx context.Context, runID uuid.UUID) ([]db.ListRunProjectionRecordsRow, error) {
	q.loads.Add(1)
	return q.fakeWebhookQueries.ListRunProjectionRecords(ctx, runID)
}

func TestStreamedCallbacksDoNotReloadTheRunEachTime(t *testing.T) {
	run := db.Run{ID: uuid.New(), UserID: uuid.New(), AgentID: uuid.New(), Status: "running"}
	queries := &countingWebhookQueries{fakeWebhookQueries: &fakeWebhookQueries{run: run}}
	service := &Service{queries: queries}
	ctx := context.Background()
	subscription := db.TaskCallbackSubscription{ID: uuid.New(), RunID: run.ID, OwnerUserID: run.UserID}
	send := func(sequence int, payload string) string {
		t.Helper()
		event := db.RunEvent{ID: uuid.New(), RunID: run.ID, EventType: "run.message.delta", Sequence: int32(sequence), Payload: []byte(payload)}
		fresh, err := projectedTaskCallbackPayload(ctx, service.callbackLookup(queries), subscription, event)
		require.NoError(t, err)
		stored, err := json.Marshal(fresh)
		require.NoError(t, err)
		sent, err := outboundTaskCallbackPayload(ctx, service.callbackLookup(queries), db.GetTaskCallbackDeliveryByIDRow{
			TaskCallbackDelivery: db.TaskCallbackDelivery{Payload: stored}, EventType: event.EventType, OwnerUserID: run.UserID, RunID: run.ID,
		})
		require.NoError(t, err)
		return string(sent)
	}
	for i := range 100 {
		send(i, `{"text":"part `+strconv.Itoa(i)+`"}`)
	}
	require.LessOrEqual(t, queries.loads.Load(), int32(2))

	require.NotContains(t, send(100, `{"text":"echo 203.0.113.7","origin":"203.0.113.7"}`), "203.0.113.7")
	require.NotContains(t, send(101, `{"text":"again 203.0.113.7"}`), "203.0.113.7")

	other := db.TaskCallbackSubscription{ID: uuid.New(), RunID: run.ID, OwnerUserID: uuid.New()}
	before := queries.loads.Load()
	_, err := projectedTaskCallbackPayload(ctx, service.callbackLookup(queries), other, db.RunEvent{RunID: run.ID, EventType: "run.message.delta", Payload: []byte(`{}`)})
	require.NoError(t, err)
	require.Equal(t, before+1, queries.loads.Load(), "another viewer has its own filter")

	queries.run.Status = "success"
	queries.run.Output = []byte(`{"origin":"198.51.100.4"}`)
	require.NotContains(t, send(102, `{"text":"end 198.51.100.4"}`), "198.51.100.4")
}

func TestCallbackMessageComesFromTheFirstFieldWithText(t *testing.T) {
	run := db.Run{ID: uuid.New(), UserID: uuid.New(), AgentID: uuid.New(), Status: "running"}
	queries := &fakeWebhookQueries{run: run}
	subscription := db.TaskCallbackSubscription{ID: uuid.New(), RunID: run.ID, OwnerUserID: run.UserID, Metadata: []byte(`{"openlinker_a2a_stream_response":true}`)}
	event := db.RunEvent{ID: uuid.New(), RunID: run.ID, EventType: "run.message.delta", Sequence: 3, Payload: []byte(`{"text":"","message":"Build finished","origin":"203.0.113.7"}`)}
	fresh, err := projectedTaskCallbackPayload(context.Background(), queries, subscription, event)
	require.NoError(t, err)
	created, err := json.Marshal(fresh)
	require.NoError(t, err)
	stored, err := json.Marshal(taskCallbackPayload(subscription, event))
	require.NoError(t, err)
	sent, err := outboundTaskCallbackPayload(context.Background(), queries, db.GetTaskCallbackDeliveryByIDRow{
		TaskCallbackDelivery: db.TaskCallbackDelivery{Payload: stored}, EventType: event.EventType, OwnerUserID: run.UserID, RunID: run.ID,
	})
	require.NoError(t, err)
	for _, raw := range [][]byte{created, sent} {
		require.Contains(t, string(raw), `"parts":[{"text":"Build finished"}]`)
		require.NotContains(t, string(raw), "203.0.113.7")
	}
}
