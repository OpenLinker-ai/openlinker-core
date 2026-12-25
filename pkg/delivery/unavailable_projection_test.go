package delivery

import (
	"context"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	runtimepkg "github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func TestUncheckedDeliveryCountsAsAFailedAttempt(t *testing.T) {
	secret := "secret"
	var body, signature string
	server := storedDeliveryServer(t, &body, &signature)
	row := db.RunDelivery{
		ID: uuid.New(), RunID: uuid.New(), UserID: uuid.New(), TargetType: targetTypeWebhook, TargetURL: server.URL,
		Payload: []byte(storedDeliveryPayload), Status: "pending",
	}
	for name, attempts := range map[string]int32{"retry": 0, "final": maxAttempts - 1} {
		t.Run("direct "+name, func(t *testing.T) {
			stored := row
			stored.AttemptCount = attempts
			q := &fakeDeliveryQueries{agentErr: context.DeadlineExceeded, runDeliveryRow: db.GetRunDeliveryRow{RunDelivery: stored, TargetSecret: &secret}}
			require.NoError(t, (&Service{queries: q, httpClient: http.DefaultClient}).AttemptDelivery(context.Background(), row.ID))
			require.Empty(t, body)
			message := q.retryArg.ErrorMessage
			if name == "final" {
				require.Equal(t, row.ID, q.finalArg.ID)
				message = q.finalArg.ErrorMessage
			} else {
				require.Equal(t, row.ID, q.retryArg.ID)
			}
			require.Equal(t, "delivery payload cannot be checked", *message)
		})
	}
	for name, attempt := range map[string]int32{"pending": 1, "failed": 3} {
		t.Run("effect "+name, func(t *testing.T) {
			effectID, targetID, lease := uuid.New(), uuid.New(), uuid.New()
			stored := row
			stored.ID, stored.TargetID, stored.EffectOutboxID = effectID, &targetID, &effectID
			q := &fakeDeliveryEffectQueries{agentErr: context.DeadlineExceeded, run: db.Run{ID: row.RunID}, delivery: stored, targetSecret: &secret}
			result := (&Service{effectQueries: q, httpClient: http.DefaultClient}).AttemptDefaultDeliveryEffect(context.Background(), db.RunEffectOutbox{
				ID: effectID, RunID: row.RunID, EffectType: runtimepkg.RunEffectTypeDefaultDelivery,
				TargetKey: "delivery_target:" + targetID.String(), Status: "processing", LeaseOwner: &lease, AttemptCount: attempt, MaxAttempts: 3,
			})
			require.False(t, result.Succeeded)
			require.True(t, result.Retryable)
			require.Empty(t, body)
			require.Equal(t, name, q.delivery.Status)
			require.Equal(t, attempt, q.delivery.AttemptCount)
		})
	}
}
