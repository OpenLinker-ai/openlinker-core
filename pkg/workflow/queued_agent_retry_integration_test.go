package workflow_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	runtimemod "github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workflow"
)

type queuedRuntimeSession struct {
	coreID       uuid.UUID
	agentID      uuid.UUID
	credentialID uuid.UUID
	nodeID       uuid.UUID
	sessionID    uuid.UUID
	attachmentID uuid.UUID
	workerID     string
}

func insertQueuedRuntimeSession(t *testing.T, pool *pgxpool.Pool, coreID, creatorID, agentID uuid.UUID) queuedRuntimeSession {
	t.Helper()
	ctx := context.Background()
	s := queuedRuntimeSession{
		coreID: coreID, agentID: agentID, credentialID: uuid.New(), nodeID: uuid.New(),
		sessionID: uuid.New(), attachmentID: uuid.New(), workerID: uuid.NewString(),
	}
	serial := hex.EncodeToString(s.nodeID[:])
	digest := sha256.Sum256(s.nodeID[:])
	thumbprint := hex.EncodeToString(digest[:])
	prefix := "ol_agent_" + hex.EncodeToString(s.credentialID[:6])
	err := pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
			INSERT INTO agent_tokens (
				id, agent_id, creator_user_id, name, prefix, token_hash,
				scopes, status, redeemed_at
			) VALUES ($1, $2, $3, 'Queued workflow worker', $4, $5,
				ARRAY['agent:call', 'agent:pull']::text[], 'active_runtime', clock_timestamp())`,
			s.credentialID, agentID, creatorID, prefix, "hash-"+s.credentialID.String()); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO runtime_nodes (
				node_id, display_name, device_certificate_serial,
				device_public_key_thumbprint, node_version, protocol_version,
				runtime_contract_id, runtime_contract_digest, features,
				capacity, last_seen_at
			) VALUES ($1, 'Queued workflow worker', $2, $3, 'test-v2', 2,
				'openlinker.runtime.v2', $4, $5, 1, clock_timestamp())`,
			s.nodeID, serial, thumbprint, runtimemod.RuntimeContractDigest, runtimemod.RuntimeRequiredFeatures()); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO runtime_sessions (
				runtime_session_id, node_id, agent_id, credential_id, worker_id,
				session_epoch, device_certificate_serial, node_version,
				protocol_version, runtime_contract_id, runtime_contract_digest,
				features, capacity, attached_core_instance_id
			) VALUES ($1, $2, $3, $4, $5, 1, $6, 'test-v2', 2,
				'openlinker.runtime.v2', $7, $8, 1, $9)`,
			s.sessionID, s.nodeID, agentID, s.credentialID, s.workerID, serial,
			runtimemod.RuntimeContractDigest, runtimemod.RuntimeRequiredFeatures(), coreID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO runtime_session_attachments (
				id, runtime_session_id, core_instance_id, attachment_kind
			) VALUES ($1, $2, $3, 'connected')`, s.attachmentID, s.sessionID, coreID)
		return err
	})
	require.NoError(t, err)
	return s
}

func (s queuedRuntimeSession) offer(t *testing.T, pool *pgxpool.Pool, runID uuid.UUID, accept bool, ttl time.Duration) uuid.UUID {
	t.Helper()
	ctx := context.Background()
	attemptID, leaseID := uuid.New(), uuid.New()
	err := pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		var now time.Time
		var offerNo, attemptCount int32
		if err := tx.QueryRow(ctx, `
			SELECT clock_timestamp(), offer_count + 1, attempt_count
			FROM runs WHERE id = $1 AND dispatch_state = 'pending' FOR UPDATE`, runID).Scan(&now, &offerNo, &attemptCount); err != nil {
			return err
		}
		offerExpires := now.Add(30 * time.Second)
		leaseExpires := now.Add(ttl)
		var attemptNo *int32
		var acceptedAt *time.Time
		var attachmentID *uuid.UUID
		state := "offered"
		if accept {
			n := attemptCount + 1
			attemptNo, acceptedAt, attachmentID = &n, &now, &s.attachmentID
			attemptCount = n
			state = "executing"
		} else {
			offerExpires = now.Add(ttl)
		}
		if _, err := tx.Exec(ctx, `UPDATE runtime_nodes SET inflight = 1, status = 'active' WHERE node_id = $1`, s.nodeID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE runtime_sessions SET inflight = 1, status = 'active',
				connected_at = COALESCE(connected_at, $2), heartbeat_at = $2
			WHERE runtime_session_id = $1`, s.sessionID, now); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO run_attempts (
				id, run_id, agent_id, offer_no, attempt_no, executor_type,
				lease_id, fencing_token, runtime_token_id, runtime_worker_id,
				runtime_session_id, node_id, offered_by_core_instance_id,
				attached_core_instance_id, offered_at, offer_expires_at,
				accepted_at, lease_expires_at, attempt_deadline_at,
				slot_acquired_at, active_runtime_session_id, runtime_attachment_id
			) VALUES (
				$1, $2, $3, $4, $5, 'runtime', $6, $18, $7, $8, $9, $10, $11, $11,
				$12, $13, $14, $15, $16, $12, $9, $17
			)`,
			attemptID, runID, s.agentID, offerNo, attemptNo, leaseID, s.credentialID, s.workerID,
			s.sessionID, s.nodeID, s.coreID, now, offerExpires, acceptedAt, leaseExpires,
			now.Add(5*time.Minute), attachmentID, int64(offerNo)); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `
			UPDATE runs
			SET dispatch_state = $2, offer_count = $3, attempt_count = $4,
				latest_attempt_id = $5, active_attempt_id = $5, lease_id = $6,
				fencing_token = $16, executor_type = 'runtime', active_core_instance_id = $7,
				runtime_node_id = $8, runtime_worker_id = $9, runtime_session_id = $10,
				lease_token_id = $11, lease_offered_at = $12, lease_accepted_at = $13,
				lease_expires_at = $14, attempt_deadline_at = $15
			WHERE id = $1`,
			runID, state, offerNo, attemptCount, attemptID, leaseID, s.coreID, s.nodeID,
			s.workerID, s.sessionID, s.credentialID, now, acceptedAt, leaseExpires, now.Add(5*time.Minute), int64(offerNo))
		return err
	})
	require.NoError(t, err)
	return attemptID
}

func waitAttemptDue(t *testing.T, pool *pgxpool.Pool, attemptID uuid.UUID) {
	t.Helper()
	require.Eventually(t, func() bool {
		var due bool
		err := pool.QueryRow(context.Background(), `
			SELECT clock_timestamp() >= CASE WHEN accepted_at IS NULL THEN offer_expires_at ELSE lease_expires_at END
			FROM run_attempts WHERE id = $1`, attemptID).Scan(&due)
		return err == nil && due
	}, 2*time.Second, 5*time.Millisecond)
}

func waitPendingChild(t *testing.T, pool *pgxpool.Pool, workflowRunID uuid.UUID, exclude map[uuid.UUID]bool) uuid.UUID {
	t.Helper()
	var child uuid.UUID
	require.Eventually(t, func() bool {
		rows, err := pool.Query(context.Background(), `
			SELECT r.id FROM workflow_run_steps s JOIN runs r ON r.id = s.run_id
			WHERE s.workflow_run_id = $1 AND r.dispatch_state = 'pending'`, workflowRunID)
		if err != nil {
			return false
		}
		defer rows.Close()
		for rows.Next() {
			var id uuid.UUID
			if rows.Scan(&id) == nil && !exclude[id] {
				child = id
				return true
			}
		}
		return false
	}, 10*time.Second, 20*time.Millisecond)
	return child
}

func TestWorkflowQueuedChildRedispatchesOnlyUnacceptedOffersAndIsNotAutoRetried(t *testing.T) {
	pool := setupWorkflowTestDB(t)
	resetWorkflowAdmission(t, pool)
	ctx := context.Background()
	coreID := uuid.New()
	ownerID := insertWorkflowUser(t, pool, "wf-queued-owner")
	creatorID := insertWorkflowUser(t, pool, "wf-queued-creator")
	agentID := insertWorkflowAgent(t, pool, creatorID, "openlinker-runtime://workflow-queued-retry")
	_, err := pool.Exec(ctx, `UPDATE agents SET connection_mode = 'runtime' WHERE id = $1`, agentID)
	require.NoError(t, err)
	session := insertQueuedRuntimeSession(t, pool, coreID, creatorID, agentID)

	runtimeSvc := runtimemod.NewService(pool, newWorkflowRuntimeTestConfig(60, false))
	runtimeSvc.ConfigureCoreRuntime(coreID)
	svc := workflow.NewService(pool, runtimeSvc)
	created, err := svc.CreateWorkflow(ctx, ownerID, &workflow.CreateWorkflowRequest{
		Name: "Queued retry", Semantics: "v2",
		Nodes: []workflow.WorkflowNodeRequest{{Key: "worker", AgentID: agentID, Config: map[string]interface{}{
			"policy": map[string]interface{}{"retry": map[string]interface{}{"max_attempts": 2, "on": []interface{}{"failed"}}},
		}}},
	})
	require.NoError(t, err)
	queued, err := svc.StartWorkflowRun(ctx, ownerID, uuid.MustParse(created.ID), &workflow.RunWorkflowRequest{})
	require.NoError(t, err)
	workflowRunID := uuid.MustParse(queued.ID)

	workerCtx, stopWorker := context.WithCancel(ctx)
	defer stopWorker()
	workerDone := make(chan error, 1)
	go func() {
		_, claimErr := svc.ClaimAndRunPendingWorkflow(workerCtx)
		workerDone <- claimErr
	}()

	reconciler := runtimemod.NewRuntimeDeadlineReconciler(pool, nil)
	first := waitPendingChild(t, pool, workflowRunID, nil)
	var maxAttempts int32
	require.NoError(t, pool.QueryRow(ctx, `SELECT max_attempts FROM runs WHERE id = $1`, first).Scan(&maxAttempts))
	require.EqualValues(t, 1, maxAttempts)

	unaccepted := session.offer(t, pool, first, false, 20*time.Millisecond)
	waitAttemptDue(t, pool, unaccepted)
	result, err := reconciler.ReconcileBatch(ctx, 10)
	require.NoError(t, err)
	require.Equal(t, 1, result.Requeued)
	require.Zero(t, result.DeadLettered)
	again := waitPendingChild(t, pool, workflowRunID, nil)
	require.Equal(t, first, again)

	accepted := session.offer(t, pool, first, true, 20*time.Millisecond)
	waitAttemptDue(t, pool, accepted)
	result, err = reconciler.ReconcileBatch(ctx, 10)
	require.NoError(t, err)
	require.Zero(t, result.Requeued)
	require.Equal(t, 1, result.DeadLettered)

	select {
	case err := <-workerDone:
		require.NoError(t, err)
	case <-time.After(15 * time.Second):
		t.Fatal("workflow worker did not finish after the child was dead-lettered")
	}
	run, err := svc.GetWorkflowRun(ctx, ownerID, workflowRunID)
	require.NoError(t, err)
	require.Equal(t, "failed", run.Status)
	require.Len(t, run.Steps, 1)
	require.True(t, run.HasUnconfirmedChildren)

	var launches int
	var status, dispatch, code string
	var attempts, offers int32
	var acceptedRows int
	require.NoError(t, pool.QueryRow(ctx, `
		SELECT (SELECT COUNT(*) FROM workflow_step_launches WHERE workflow_run_id = $1),
		       r.status, r.dispatch_state, r.error_code, r.attempt_count, r.offer_count,
		       (SELECT COUNT(*) FROM run_attempts a WHERE a.run_id = r.id AND a.accepted_at IS NOT NULL)
		FROM runs r WHERE r.id = $2`, workflowRunID, first,
	).Scan(&launches, &status, &dispatch, &code, &attempts, &offers, &acceptedRows))
	require.Equal(t, 1, launches)
	require.Equal(t, "failed", status)
	require.Equal(t, "dead_letter", dispatch)
	require.Equal(t, "RUNTIME_RETRY_EXHAUSTED", code)
	require.EqualValues(t, 1, attempts)
	require.EqualValues(t, 2, offers)
	require.Equal(t, 1, acceptedRows)

	_, err = svc.RetryWorkflowRun(ctx, ownerID, workflowRunID, nil)
	requireWorkflowConflictCode(t, err, "WORKFLOW_CHILDREN_UNCONFIRMED")
	retried, err := svc.RetryWorkflowRun(ctx, ownerID, workflowRunID, &workflow.RetryWorkflowRunRequest{AcknowledgeUnconfirmedChildren: true})
	require.NoError(t, err)
	require.Equal(t, "pending", retried.Status)
}
