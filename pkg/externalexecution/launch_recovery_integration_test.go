package externalexecution

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestSQLStoreRecoverExpiredLaunchIsFenced(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	const caller = "recover-launch"
	actorID := uuid.New()
	if _, err := pool.Exec(ctx, `INSERT INTO users (id,email,password_hash,display_name) VALUES ($1,$2,'x','External Recover Launch')`, actorID, actorID.String()+"@external-recover-launch.test"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM external_execution_cancellations WHERE caller_service_id=$1`, caller)
		_, _ = pool.Exec(context.Background(), `DELETE FROM external_executions WHERE caller_service_id=$1`, caller)
		_, _ = pool.Exec(context.Background(), `DELETE FROM external_execution_keys WHERE caller_service_id=$1`, caller)
		_, _ = pool.Exec(context.Background(), `DELETE FROM users WHERE id=$1`, actorID)
	})
	store := NewSQLStore(pool)
	contractHash := "hct:v1:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	launching := func(targetType string) (uuid.UUID, uuid.UUID) {
		t.Helper()
		requestID, evaluationToken, launchToken := uuid.New(), uuid.New(), uuid.New()
		if _, err := store.Reserve(ctx, ExecutionRecord{
			CallerServiceID: caller, ExternalRequestID: requestID, ActorUserID: actorID,
			RequestFingerprintVersion: currentRequestFingerprintVersion, TargetType: targetType, TargetID: uuid.New(),
			InputFingerprint: make([]byte, 32), ExpectedContractHash: &contractHash, InputSchemaFingerprint: make([]byte, 32), TraceID: "recover-launch",
		}); err != nil {
			t.Fatal(err)
		}
		if _, claimed, err := store.ClaimStartEvaluation(ctx, caller, requestID, evaluationToken, time.Minute); err != nil || !claimed {
			t.Fatalf("evaluation claim = %v, %v", claimed, err)
		}
		if _, authorized, err := store.AuthorizeStart(ctx, caller, requestID, evaluationToken, actorID); err != nil || !authorized {
			t.Fatalf("authorize = %v, %v", authorized, err)
		}
		if _, claimed, err := store.ClaimLaunch(ctx, caller, requestID, launchToken, time.Minute); err != nil || !claimed {
			t.Fatalf("launch claim = %v, %v", claimed, err)
		}
		return requestID, launchToken
	}
	expire := func(requestID uuid.UUID) {
		t.Helper()
		if _, err := pool.Exec(ctx, `UPDATE external_executions SET start_lease_until = clock_timestamp() - interval '1 second' WHERE caller_service_id=$1 AND external_request_id=$2 AND start_state='launching'`, caller, requestID); err != nil {
			t.Fatal(err)
		}
	}

	liveID, liveToken := launching(TargetTypeWorkflow)
	if record, recovered, err := store.RecoverExpiredLaunch(ctx, caller, liveID, liveToken); err != nil || recovered || record.StartState != startStateLaunching {
		t.Fatalf("live launch recovery = %#v, %v, %v", record, recovered, err)
	}

	expire(liveID)
	if record, recovered, err := store.RecoverExpiredLaunch(ctx, caller, liveID, uuid.New()); err != nil || recovered || record.StartState != startStateLaunching {
		t.Fatalf("other token recovery = %#v, %v, %v", record, recovered, err)
	}
	record, recovered, err := store.RecoverExpiredLaunch(ctx, caller, liveID, liveToken)
	if err != nil || !recovered || record.StartState != startStatePending || record.StartToken != nil ||
		record.StartLeaseUntil != nil || record.AuthorizedTargetOwnerID != nil {
		t.Fatalf("expired launch recovery = %#v, %v, %v", record, recovered, err)
	}
	if _, again, err := store.RecoverExpiredLaunch(ctx, caller, liveID, liveToken); err != nil || again {
		t.Fatalf("second recovery = %v, %v", again, err)
	}
	if after, attached, err := store.AttachLaunched(ctx, caller, liveID, liveToken, "workflow_run", uuid.New()); err != nil || attached || after.ExecutionID != nil {
		t.Fatalf("stale attach = %#v, %v, %v", after, attached, err)
	}
	if after, rejected, err := store.RejectLaunch(ctx, caller, liveID, liveToken, "TARGET_UNAVAILABLE"); err != nil || rejected || after.StartState != startStatePending {
		t.Fatalf("stale reject = %#v, %v, %v", after, rejected, err)
	}

	agentID, agentToken := launching(TargetTypeAgent)
	expire(agentID)
	if record, recovered, err := store.RecoverExpiredLaunch(ctx, caller, agentID, agentToken); err != nil || recovered || record.StartState != startStateLaunching {
		t.Fatalf("agent launch recovery = %#v, %v, %v", record, recovered, err)
	}

	canceledID, canceledToken := launching(TargetTypeWorkflow)
	if _, _, err := store.RequestCancel(ctx, caller, canceledID, actorID, "CALLER_REQUESTED"); err != nil {
		t.Fatal(err)
	}
	expire(canceledID)
	if record, recovered, err := store.RecoverExpiredLaunch(ctx, caller, canceledID, canceledToken); err != nil || recovered || record.StartState == startStatePending {
		t.Fatalf("canceled launch recovery = %#v, %v, %v", record, recovered, err)
	}
}
