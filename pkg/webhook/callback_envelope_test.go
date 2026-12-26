package webhook

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
)

func TestCallbackFilteringKeepsProtocolFields(t *testing.T) {
	token := "completed"
	run := db.Run{ID: uuid.New(), UserID: uuid.New(), AgentID: uuid.New()}
	queries := &fakeWebhookQueries{run: run, agent: &db.Agent{ID: run.AgentID, CreatorID: uuid.New(), EndpointAuthHeader: &token}}
	ctx := context.Background()
	event := db.RunEvent{ID: uuid.New(), RunID: run.ID, EventType: "run.completed", Sequence: 7,
		Payload: []byte(`{"output":{"note":"was completed","n":12345678901234567890},"context_id":"ctx-completed","summary":"all completed"}`)}
	native := db.TaskCallbackSubscription{ID: uuid.New(), RunID: run.ID, OwnerUserID: run.UserID}
	a2a := native
	a2a.Metadata = []byte(`{"openlinker_a2a_stream_response":true}`)

	decode := func(raw []byte) map[string]interface{} {
		t.Helper()
		var out map[string]interface{}
		require.NoError(t, json.Unmarshal(raw, &out))
		return out
	}
	requireNative := func(raw []byte) {
		t.Helper()
		out := decode(raw)
		require.Equal(t, "run.completed", out["event_type"])
		require.Equal(t, true, out["output_redacted"])
		require.Equal(t, "was [redacted]", out["payload"].(map[string]interface{})["output"].(map[string]interface{})["note"])
	}
	requireA2A := func(raw []byte) {
		t.Helper()
		update := decode(raw)["statusUpdate"].(map[string]interface{})
		metadata := update["metadata"].(map[string]interface{})
		require.Equal(t, "run.completed", metadata["openlinker_event_type"])
		require.Equal(t, true, metadata["openlinker_output_redacted"])
		require.Equal(t, run.ID.String(), update["contextId"])
		status := update["status"].(map[string]interface{})
		require.Equal(t, "TASK_STATE_COMPLETED", status["state"])
		message := status["message"].(map[string]interface{})
		require.Equal(t, "all [redacted]", message["parts"].([]interface{})[0].(map[string]interface{})["text"])
		body := metadata["openlinker_original_body"].(map[string]interface{})
		require.Equal(t, "was [redacted]", body["output"].(map[string]interface{})["note"])
	}
	for name, tc := range map[string]struct {
		subscription db.TaskCallbackSubscription
		verify       func([]byte)
	}{"native": {native, requireNative}, "a2a": {a2a, requireA2A}} {
		t.Run(name, func(t *testing.T) {
			fresh, err := projectedTaskCallbackPayload(ctx, queries, tc.subscription, event)
			require.NoError(t, err)
			raw, err := json.Marshal(fresh)
			require.NoError(t, err)
			tc.verify(raw)

			stored, err := json.Marshal(taskCallbackPayload(tc.subscription, event))
			require.NoError(t, err)
			row := db.GetTaskCallbackDeliveryByIDRow{
				TaskCallbackDelivery: db.TaskCallbackDelivery{Payload: stored}, EventType: event.EventType, OwnerUserID: run.UserID, RunID: run.ID,
			}
			sent, err := outboundTaskCallbackPayload(ctx, queries, row)
			require.NoError(t, err)
			tc.verify(sent)

			row.Payload = sent
			again, err := outboundTaskCallbackPayload(ctx, queries, row)
			require.NoError(t, err)
			require.Equal(t, sent, again)
		})
	}

	started := event
	started.EventType = "run.started"
	started.Payload = []byte(`{"endpoint_host":"seller.internal"}`)
	stored, err := json.Marshal(taskCallbackPayload(native, started))
	require.NoError(t, err)
	sent, err := outboundTaskCallbackPayload(ctx, queries, db.GetTaskCallbackDeliveryByIDRow{
		TaskCallbackDelivery: db.TaskCallbackDelivery{Payload: stored}, EventType: started.EventType, OwnerUserID: run.UserID, RunID: run.ID,
	})
	require.NoError(t, err)
	require.NotContains(t, string(sent), "seller.internal")
	require.NotContains(t, decode(sent), "output_redacted")
}

func TestStoredA2AContextFollowsTheFilteredBody(t *testing.T) {
	run := db.Run{ID: uuid.New(), UserID: uuid.New(), AgentID: uuid.New()}
	subscription := db.TaskCallbackSubscription{ID: uuid.New(), RunID: run.ID, OwnerUserID: run.UserID, Metadata: []byte(`{"openlinker_a2a_stream_response":true}`)}
	event := db.RunEvent{ID: uuid.New(), RunID: run.ID, EventType: "run.completed", Payload: []byte(`{"context_id":"seller_user_id=usr-1"}`)}
	stored, err := json.Marshal(taskCallbackPayload(subscription, event))
	require.NoError(t, err)
	require.Contains(t, string(stored), "usr-1")
	sent, err := outboundTaskCallbackPayload(context.Background(), &fakeWebhookQueries{run: run}, db.GetTaskCallbackDeliveryByIDRow{
		TaskCallbackDelivery: db.TaskCallbackDelivery{Payload: stored}, EventType: event.EventType, OwnerUserID: run.UserID, RunID: run.ID,
	})
	require.NoError(t, err)
	require.NotContains(t, string(sent), "usr-1")
	var envelope struct {
		StatusUpdate struct {
			ContextID string `json:"contextId"`
		} `json:"statusUpdate"`
	}
	require.NoError(t, json.Unmarshal(sent, &envelope))
	require.Equal(t, run.ID.String(), envelope.StatusUpdate.ContextID)
}

func TestLateCallbacksHideWhatTheFinishedRunHides(t *testing.T) {
	run := db.Run{ID: uuid.New(), UserID: uuid.New(), AgentID: uuid.New(), Status: "success", Output: []byte(`{"origin":"203.0.113.7"}`)}
	sequence := func(n int32) *int32 { return &n }
	queries := &fakeWebhookQueries{run: run, records: []db.ListRunProjectionRecordsRow{
		{Kind: "run.message.delta", Sequence: sequence(3), Payload: []byte(`{"text":"came from 203.0."}`)},
		{Kind: "run.message.delta", Sequence: sequence(4), Payload: []byte(`{"text":"113.7 today"}`)},
	}}
	ctx := context.Background()
	for _, metadata := range []string{`{}`, `{"openlinker_a2a_stream_response":true}`} {
		subscription := db.TaskCallbackSubscription{ID: uuid.New(), RunID: run.ID, OwnerUserID: run.UserID, Metadata: []byte(metadata)}
		for _, record := range queries.records {
			event := db.RunEvent{ID: uuid.New(), RunID: run.ID, EventType: record.Kind, Sequence: *record.Sequence, Payload: record.Payload}
			fresh, err := projectedTaskCallbackPayload(ctx, queries, subscription, event)
			require.NoError(t, err)
			created, err := json.Marshal(fresh)
			require.NoError(t, err)
			stored, err := json.Marshal(taskCallbackPayload(subscription, event))
			require.NoError(t, err)
			sent, err := outboundTaskCallbackPayload(ctx, queries, db.GetTaskCallbackDeliveryByIDRow{
				TaskCallbackDelivery: db.TaskCallbackDelivery{Payload: stored}, EventType: event.EventType, OwnerUserID: run.UserID, RunID: run.ID,
			})
			require.NoError(t, err)
			for _, raw := range [][]byte{created, sent} {
				require.NotContains(t, string(raw), "203.0.")
				require.NotContains(t, string(raw), "113.7")
			}
		}
	}
	repeated := db.RunEvent{ID: uuid.New(), RunID: run.ID, EventType: "run.status.changed", Payload: []byte(`{"note":"seen 203.0.113.7"}`)}
	fresh, err := projectedTaskCallbackPayload(ctx, queries, db.TaskCallbackSubscription{RunID: run.ID, OwnerUserID: run.UserID}, repeated)
	require.NoError(t, err)
	require.Equal(t, "seen [redacted]", fresh.Payload["note"])
}

func TestEmptiedFragmentIsNotReplacedByAStatusSentence(t *testing.T) {
	token := "seller-token"
	run := db.Run{ID: uuid.New(), UserID: uuid.New(), AgentID: uuid.New(), Status: "success"}
	first, second := int32(3), int32(4)
	queries := &fakeWebhookQueries{run: run, agent: &db.Agent{ID: run.AgentID, CreatorID: uuid.New(), EndpointAuthHeader: &token}, records: []db.ListRunProjectionRecordsRow{
		{Kind: "run.message.delta", Sequence: &first, Payload: []byte(`{"text":"using seller-"}`)},
		{Kind: "run.message.delta", Sequence: &second, Payload: []byte(`{"text":"token"}`)},
	}}
	ctx := context.Background()
	subscription := db.TaskCallbackSubscription{ID: uuid.New(), RunID: run.ID, OwnerUserID: run.UserID, Metadata: []byte(`{"openlinker_a2a_stream_response":true}`)}
	event := db.RunEvent{ID: uuid.New(), RunID: run.ID, EventType: "run.message.delta", Sequence: second, Payload: queries.records[1].Payload}
	fresh, err := projectedTaskCallbackPayload(ctx, queries, subscription, event)
	require.NoError(t, err)
	created, err := json.Marshal(fresh)
	require.NoError(t, err)
	stored, err := json.Marshal(taskCallbackPayload(subscription, event))
	require.NoError(t, err)
	sent, err := outboundTaskCallbackPayload(ctx, queries, db.GetTaskCallbackDeliveryByIDRow{
		TaskCallbackDelivery: db.TaskCallbackDelivery{Payload: stored}, EventType: event.EventType, OwnerUserID: run.UserID, RunID: run.ID,
	})
	require.NoError(t, err)
	for _, raw := range [][]byte{created, sent} {
		require.Contains(t, string(raw), `"parts":[{"text":""}]`)
		require.NotContains(t, string(raw), "OpenLinker task updated")
	}
}
