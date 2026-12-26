package webhook

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	runtimepkg "github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func TestUncheckedTaskCallbackCountsAsAFailedAttempt(t *testing.T) {
	sent := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { sent++ }))
	defer server.Close()
	runID, subscriptionID := uuid.New(), uuid.New()
	run := db.Run{ID: runID, UserID: uuid.New(), AgentID: uuid.New()}
	delivery := db.TaskCallbackDelivery{ID: uuid.New(), SubscriptionID: subscriptionID, Status: "pending", Payload: []byte(`{"payload":{"output":{"a":1}}}`)}
	for name, attempts := range map[string]int32{"retry": 0, "final": maxAttempts - 1} {
		t.Run("direct "+name, func(t *testing.T) {
			stored := delivery
			stored.AttemptCount = attempts
			q := &fakeWebhookQueries{run: run, projectionErr: context.DeadlineExceeded, runDeliveryRow: db.GetTaskCallbackDeliveryByIDRow{
				TaskCallbackDelivery: stored, TargetURL: server.URL, Secret: "secret", EventType: "run.completed", OwnerUserID: run.UserID, RunID: runID,
			}}
			require.NoError(t, (&Service{queries: q, httpClient: server.Client()}).AttemptTaskCallbackDelivery(context.Background(), delivery.ID))
			message := q.runRetryArg.ErrorMessage
			if name == "final" {
				message = q.runFinalArg.ErrorMessage
				require.Equal(t, subscriptionID, q.incrementSubscriptionID)
			}
			require.Equal(t, "task callback payload cannot be checked", *message)
		})
	}
	for name, attempt := range map[string]int32{"pending": 1, "failed": 3} {
		t.Run("effect "+name, func(t *testing.T) {
			effectID, lease := uuid.New(), uuid.New()
			stored := delivery
			stored.ID, stored.RunEventID, stored.EffectOutboxID = effectID, effectID, &effectID
			q := &fakeWebhookEffectQueries{
				run: run, projectionErr: context.DeadlineExceeded, taskDelivery: stored,
				subscription: db.TaskCallbackSubscription{ID: subscriptionID, RunID: runID, OwnerUserID: run.UserID, TargetURL: server.URL, Secret: "secret", Status: "active"},
				event:        db.RunEvent{ID: effectID, RunID: runID, EventType: "run.completed"},
			}
			result := (&Service{effectQueries: q, httpClient: server.Client()}).AttemptTaskCallbackEffect(context.Background(), db.RunEffectOutbox{
				ID: effectID, RunID: runID, TerminalEventID: effectID, EffectType: runtimepkg.RunEffectTypeTaskCallback,
				TargetKey: "subscription:" + subscriptionID.String(), Status: "processing", LeaseOwner: &lease, AttemptCount: attempt, MaxAttempts: 3,
			})
			require.False(t, result.Succeeded)
			require.True(t, result.Retryable)
			require.Equal(t, name, q.taskDelivery.Status)
			require.Equal(t, attempt, q.taskDelivery.AttemptCount)
		})
	}
	require.Zero(t, sent)
}

func TestTaskCallbackIsStoredForRetryWhenItCannotBeCheckedYet(t *testing.T) {
	run := db.Run{ID: uuid.New(), UserID: uuid.New(), AgentID: uuid.New()}
	event := db.RunEvent{ID: uuid.New(), RunID: run.ID, EventType: "run.completed", Payload: []byte(`{"output":{"seller_user_id":"alice","ok":true}}`)}
	subscription := db.TaskCallbackSubscription{ID: uuid.New(), RunID: run.ID, OwnerUserID: run.UserID, TargetURL: "https://callback.example", Secret: "secret"}
	q := &fakeWebhookQueries{run: run, projectionErr: context.DeadlineExceeded}
	require.NoError(t, (&Service{queries: q}).enqueueTaskCallbackDelivery(context.Background(), subscription, event))
	require.Equal(t, subscription.ID, q.createRunDeliveryArg.SubscriptionID)
	require.Equal(t, event.ID, q.createRunDeliveryArg.RunEventID)

	recovered := &fakeWebhookQueries{run: run}
	sent, err := outboundTaskCallbackPayload(context.Background(), recovered, db.GetTaskCallbackDeliveryByIDRow{
		TaskCallbackDelivery: db.TaskCallbackDelivery{Payload: q.createRunDeliveryArg.Payload}, EventType: event.EventType, OwnerUserID: run.UserID, RunID: run.ID,
	})
	require.NoError(t, err)
	require.NotContains(t, string(sent), "alice")
	require.Contains(t, string(sent), `"ok":true`)
}

type expiringWebhookQueries struct {
	*fakeWebhookQueries
	expire context.CancelFunc
}

func (q *expiringWebhookQueries) GetRunByID(ctx context.Context, _ uuid.UUID) (db.Run, error) {
	q.expire()
	return db.Run{}, ctx.Err()
}

func (q *expiringWebhookQueries) CreateTaskCallbackDelivery(ctx context.Context, arg db.CreateTaskCallbackDeliveryParams) (db.TaskCallbackDelivery, error) {
	if err := ctx.Err(); err != nil {
		return db.TaskCallbackDelivery{}, err
	}
	return q.fakeWebhookQueries.CreateTaskCallbackDelivery(ctx, arg)
}

func TestTaskCallbackIsStoredWhenTheCheckUsedUpTheDeadline(t *testing.T) {
	run := db.Run{ID: uuid.New(), UserID: uuid.New(), AgentID: uuid.New()}
	event := db.RunEvent{ID: uuid.New(), RunID: run.ID, EventType: "run.completed", Payload: []byte(`{"output":{"ok":true}}`)}
	subscription := db.TaskCallbackSubscription{ID: uuid.New(), RunID: run.ID, OwnerUserID: run.UserID, TargetURL: "https://callback.example", Secret: "secret"}
	ctx, expire := context.WithCancel(context.Background())
	q := &expiringWebhookQueries{fakeWebhookQueries: &fakeWebhookQueries{run: run}, expire: expire}
	require.NoError(t, (&Service{queries: q}).enqueueTaskCallbackDelivery(ctx, subscription, event))
	require.Error(t, ctx.Err())
	require.Equal(t, subscription.ID, q.createRunDeliveryArg.SubscriptionID)
}
