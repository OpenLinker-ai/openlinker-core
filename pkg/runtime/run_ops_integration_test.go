package runtime_test

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func TestRuntimeDeadLetterReplayIsAppendOnlyAndIdempotent(t *testing.T) {
	pool := setupTestDB(t)
	requireReliableRuntimeSchema(t, pool)
	fixture := insertEventStoreExecutingAttempt(t, pool, 20*time.Millisecond)
	setFinalizerMaxAttempts(t, pool, fixture.identity.RunID, 1)
	seedFinalizerEffectTargets(t, pool, fixture.identity.RunID, fixture.identity.AgentID, "run.failed")
	waitForRuntimeLeaseDue(t, pool, fixture.identity.AttemptID)

	result, err := runtime.NewRuntimeDeadlineReconciler(pool, nil).ReconcileBatch(context.Background(), 1)
	require.NoError(t, err)
	require.Equal(t, 1, result.DeadLettered)

	var ownerID uuid.UUID
	require.NoError(t, pool.QueryRow(context.Background(), `
		SELECT user_id FROM runs WHERE id = $1`, fixture.identity.RunID,
	).Scan(&ownerID))
	queries := db.New(pool)
	_, err = queries.UpsertA2AContextMapping(context.Background(), db.UpsertA2AContextMappingParams{
		RunID: fixture.identity.RunID, UserID: ownerID, AgentID: fixture.identity.AgentID,
		ProtocolContextID: "replay-conversation", ProtocolTaskID: "replay-source-task",
		RootContextID: "replay-conversation", TraceID: "replay-trace", Source: "a2a_protocol",
		ReferenceTaskIDs: []string{},
	})
	require.NoError(t, err)
	// Replay uses the current Agent configuration. Keep this fixture on the
	// queued v2 path so the test does not depend on an external endpoint.
	_, err = pool.Exec(context.Background(), `
		UPDATE agents
		SET connection_mode = 'runtime',
		    endpoint_url = 'openlinker-runtime://run-ops-test'
		WHERE id = $1`,
		fixture.identity.AgentID)
	require.NoError(t, err)
	_, err = pool.Exec(context.Background(), `
		UPDATE agent_tokens SET last_used_at = clock_timestamp() WHERE id = $1`,
		fixture.credentialID)
	require.NoError(t, err)

	var sourceStatus, sourceDispatch string
	var sourceAttempts, sourceEvents, sourceDLQ int32
	require.NoError(t, pool.QueryRow(context.Background(), `
		SELECT r.status, r.dispatch_state,
		       (SELECT COUNT(*)::int FROM run_attempts WHERE run_id = r.id),
		       (SELECT COUNT(*)::int FROM run_events WHERE run_id = r.id),
		       (SELECT COUNT(*)::int FROM run_dead_letters WHERE run_id = r.id)
		FROM runs r WHERE r.id = $1`, fixture.identity.RunID).Scan(
		&sourceStatus, &sourceDispatch, &sourceAttempts, &sourceEvents, &sourceDLQ,
	))
	require.Equal(t, "failed", sourceStatus)
	require.Equal(t, "dead_letter", sourceDispatch)
	require.Equal(t, int32(1), sourceDLQ)

	svc := newTestService(t, pool)
	const workers = 24
	type replayResult struct {
		response *runtime.RunResponse
		err      error
	}
	results := make(chan replayResult, workers)
	start := make(chan struct{})
	var wait sync.WaitGroup
	wait.Add(workers)
	for range workers {
		go func() {
			defer wait.Done()
			<-start
			response, replayErr := svc.ReplayRun(
				context.Background(), ownerID, fixture.identity.RunID, "dlq-replay-once", "api",
			)
			results <- replayResult{response: response, err: replayErr}
		}()
	}
	close(start)
	wait.Wait()
	close(results)

	createdRunID := ""
	replayedResponses := 0
	for item := range results {
		require.NoError(t, item.err)
		require.NotNil(t, item.response)
		if createdRunID == "" {
			createdRunID = item.response.RunID
		}
		require.Equal(t, createdRunID, item.response.RunID)
		require.Equal(t, fixture.identity.RunID.String(), item.response.ReplayOfRunID)
		if item.response.Replayed {
			replayedResponses++
		}
	}
	require.Equal(t, workers-1, replayedResponses)
	require.NotEqual(t, fixture.identity.RunID.String(), createdRunID)

	createdID := uuid.MustParse(createdRunID)
	created, err := svc.GetRun(context.Background(), ownerID, createdID)
	require.NoError(t, err)
	require.Equal(t, runtime.RuntimeContractID, created.RuntimeContractID)
	require.Equal(t, "pending", created.DispatchState)
	require.Zero(t, created.AttemptCount)
	require.Equal(t, int32(3), created.MaxAttempts)
	require.Equal(t, fixture.identity.RunID.String(), created.ReplayOfRunID)
	require.Empty(t, created.ActiveAttemptID)
	require.Nil(t, created.DeadLetteredAt)
	replayedContext, err := queries.GetA2AContextMappingByRun(context.Background(), createdID)
	require.NoError(t, err)
	require.Equal(t, "replay-conversation", replayedContext.ProtocolContextID)
	require.Equal(t, "replay-conversation", replayedContext.RootContextID)
	require.Equal(t, "replay-source-task", replayedContext.ProtocolTaskID)
	var sourceInput, replayInput []byte
	require.NoError(t, pool.QueryRow(context.Background(), `
		SELECT (SELECT input FROM runs WHERE id = $1), (SELECT input FROM runs WHERE id = $2)`,
		fixture.identity.RunID, createdID,
	).Scan(&sourceInput, &replayInput))
	require.JSONEq(t, string(sourceInput), string(replayInput),
		"replay continues the source conversation without adding its fields to the copied input")

	listedRuns, err := queries.ListRunsByUserWithAgent(context.Background(), db.ListRunsByUserWithAgentParams{
		UserID: ownerID,
		Limit:  10,
		Offset: 0,
	})
	require.NoError(t, err)
	require.NotEmpty(t, listedRuns)
	require.Equal(t, createdID, listedRuns[0].ID)
	require.Equal(t, runtime.RuntimeContractID, listedRuns[0].RuntimeContractID)
	require.Equal(t, "pending", listedRuns[0].DispatchState)

	agentRuns, err := queries.ListRunsByUserAndAgent(context.Background(), db.ListRunsByUserAndAgentParams{
		UserID:         ownerID,
		AgentID:        fixture.identity.AgentID,
		NoCursor:       true,
		NoStatusFilter: true,
		NoSinceFilter:  true,
		Limit:          10,
	})
	require.NoError(t, err)
	require.NotEmpty(t, agentRuns)
	require.Equal(t, runtime.RuntimeContractID, agentRuns[0].RuntimeContractID)

	callRecords, err := queries.ListCallRecordsForUser(context.Background(), db.ListCallRecordsForUserParams{
		UserID: ownerID,
		View:   "made",
		Sort:   "started_desc",
		Limit:  10,
	})
	require.NoError(t, err)
	require.NotEmpty(t, callRecords)
	require.Equal(t, runtime.RuntimeContractID, callRecords[0].RuntimeContractID)
	require.Equal(t, "pending", callRecords[0].DispatchState)

	var replayChildren int32
	require.NoError(t, pool.QueryRow(context.Background(), `
		SELECT COUNT(*)::int FROM runs WHERE replay_of_run_id = $1`,
		fixture.identity.RunID,
	).Scan(&replayChildren))
	require.Equal(t, int32(1), replayChildren)

	var afterStatus, afterDispatch string
	var afterAttempts, afterEvents, afterDLQ int32
	require.NoError(t, pool.QueryRow(context.Background(), `
		SELECT r.status, r.dispatch_state,
		       (SELECT COUNT(*)::int FROM run_attempts WHERE run_id = r.id),
		       (SELECT COUNT(*)::int FROM run_events WHERE run_id = r.id),
		       (SELECT COUNT(*)::int FROM run_dead_letters WHERE run_id = r.id)
		FROM runs r WHERE r.id = $1`, fixture.identity.RunID).Scan(
		&afterStatus, &afterDispatch, &afterAttempts, &afterEvents, &afterDLQ,
	))
	require.Equal(t, sourceStatus, afterStatus)
	require.Equal(t, sourceDispatch, afterDispatch)
	require.Equal(t, sourceAttempts, afterAttempts)
	require.Equal(t, sourceEvents, afterEvents)
	require.Equal(t, sourceDLQ, afterDLQ)

	second, err := svc.ReplayRun(
		context.Background(), ownerID, fixture.identity.RunID, "dlq-replay-two", "api",
	)
	require.NoError(t, err)
	require.NotEqual(t, createdRunID, second.RunID)
	require.Equal(t, fixture.identity.RunID.String(), second.ReplayOfRunID)

	setDeadLetterText(t, pool, fixture.identity.RunID, "refused seller_user_id=usr-1")
	var creatorID uuid.UUID
	require.NoError(t, pool.QueryRow(context.Background(), `
		SELECT a.creator_id FROM agents a JOIN runs r ON r.agent_id = a.id WHERE r.id = $1`, fixture.identity.RunID).Scan(&creatorID))
	own, err := svc.ListRuntimeDeadLetters(context.Background(), creatorID, 25, 0)
	require.NoError(t, err)
	require.Equal(t, "refused seller_user_id=usr-1", own.Items[0].ErrorMessage)
	deadLetters, err := svc.ListRuntimeDeadLetters(context.Background(), uuid.New(), 25, 0)
	require.NoError(t, err)
	for _, text := range []string{deadLetters.Items[0].ErrorMessage, deadLetters.Items[0].ErrorDetail, deadLetters.Items[0].Reason} {
		require.Equal(t, "refused seller_user_id=[redacted]", text)
	}
	require.NoError(t, err)
	require.Equal(t, int32(1), deadLetters.Total)
	require.Len(t, deadLetters.Items, 1)
	require.Equal(t, fixture.identity.RunID.String(), deadLetters.Items[0].RunID)
	require.Equal(t, fixture.identity.AttemptID.String(), deadLetters.Items[0].FinalAttemptID)
	require.Equal(t, int32(1), deadLetters.Items[0].FinalAttemptNo)
	require.Equal(t, "RUNTIME_RETRY_EXHAUSTED", deadLetters.Items[0].ReasonCode)
	require.Equal(t, []string{createdRunID, second.RunID}, deadLetters.Items[0].ReplayedAsRunIDs)

	otherOwner := insertRuntimeUser(t, pool)
	_, err = svc.ReplayRun(context.Background(), otherOwner, fixture.identity.RunID, "not-owner", "api")
	requireRunOpsHTTPStatus(t, err, http.StatusNotFound)
	_, err = svc.ReplayRun(context.Background(), ownerID, createdID, "not-dlq", "api")
	requireRunOpsHTTPStatus(t, err, http.StatusConflict)

	t.Run("retained input cannot create a new replay but committed replay still resolves", func(t *testing.T) {
		updateErr := pgx.BeginFunc(context.Background(), pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(context.Background(), `SET LOCAL session_replication_role = replica`); err != nil {
				return err
			}
			_, err := tx.Exec(context.Background(), `UPDATE runs SET input = 'null'::jsonb WHERE id = $1`, fixture.identity.RunID)
			return err
		})
		if updateErr != nil && strings.Contains(updateErr.Error(), "permission denied") {
			t.Skipf("test database cannot emulate input retention: %v", updateErr)
		}
		require.NoError(t, updateErr)

		committed, replayErr := svc.ReplayRun(
			context.Background(), ownerID, fixture.identity.RunID, "dlq-replay-once", "api",
		)
		require.NoError(t, replayErr)
		require.True(t, committed.Replayed)
		require.Equal(t, createdRunID, committed.RunID)

		_, replayErr = svc.ReplayRun(
			context.Background(), ownerID, fixture.identity.RunID, "retained-input-new-key", "api",
		)
		var httpErr *httpx.HTTPError
		require.True(t, errors.As(replayErr, &httpErr))
		require.Equal(t, http.StatusConflict, httpErr.Status)
		require.Equal(t, httpx.ErrorCode(runtime.RuntimeErrorReplayInputUnavailable), httpErr.Code)
	})
}

func requireRunOpsHTTPStatus(t *testing.T, err error, want int) {
	t.Helper()
	var httpErr *httpx.HTTPError
	require.True(t, errors.As(err, &httpErr), "expected HTTP error, got %T: %v", err, err)
	require.Equal(t, want, httpErr.Status)
}

// A caller-chosen conversation is persisted twice: in the mapping and in the
// A2A fields attached to the stored input. Replay must keep both exactly.
func TestRuntimeDeadLetterReplayKeepsExplicitContextInput(t *testing.T) {
	pool := setupTestDB(t)
	requireReliableRuntimeSchema(t, pool)
	ctx := context.Background()
	fixture := insertEventStoreExecutingAttempt(t, pool, 20*time.Millisecond)
	setFinalizerMaxAttempts(t, pool, fixture.identity.RunID, 1)
	seedFinalizerEffectTargets(t, pool, fixture.identity.RunID, fixture.identity.AgentID, "run.failed")
	waitForRuntimeLeaseDue(t, pool, fixture.identity.AttemptID)
	result, err := runtime.NewRuntimeDeadlineReconciler(pool, nil).ReconcileBatch(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, 1, result.DeadLettered)

	var ownerID uuid.UUID
	require.NoError(t, pool.QueryRow(ctx, `SELECT user_id FROM runs WHERE id = $1`, fixture.identity.RunID).Scan(&ownerID))
	_, err = db.New(pool).UpsertA2AContextMapping(ctx, db.UpsertA2AContextMappingParams{
		RunID: fixture.identity.RunID, UserID: ownerID, AgentID: fixture.identity.AgentID,
		ProtocolContextID: "explicit-conversation", ProtocolTaskID: "explicit-task",
		RootContextID: "explicit-root", ParentTaskID: "explicit-parent-task",
		TraceID: "explicit-trace", Source: "a2a_protocol",
		ReferenceTaskIDs: []string{"explicit-reference"},
	})
	require.NoError(t, err)
	sourceInput := `{"task":"explicit","a2a_context_id":"explicit-conversation","a2a_task_id":"explicit-task",` +
		`"a2a_root_context_id":"explicit-root","a2a_parent_task_id":"explicit-parent-task","a2a_reference_task_ids":["explicit-reference"]}`
	// Runs are immutable after creation; the fixture stores the input an
	// explicit-context creation would have committed, bypassing that trigger.
	require.NoError(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET LOCAL session_replication_role = replica`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE runs SET input = $2::jsonb WHERE id = $1`, fixture.identity.RunID, sourceInput)
		return err
	}))
	_, err = pool.Exec(ctx, `
		UPDATE agents
		SET connection_mode = 'runtime',
		    endpoint_url = 'openlinker-runtime://run-ops-test'
		WHERE id = $1`, fixture.identity.AgentID)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `UPDATE agent_tokens SET last_used_at = clock_timestamp() WHERE id = $1`, fixture.credentialID)
	require.NoError(t, err)

	replay, err := newTestService(t, pool).ReplayRun(ctx, ownerID, fixture.identity.RunID, "dlq-explicit-context", "api")
	require.NoError(t, err)
	replayID := uuid.MustParse(replay.RunID)
	var replayInput []byte
	require.NoError(t, pool.QueryRow(ctx, `SELECT input FROM runs WHERE id = $1`, replayID).Scan(&replayInput))
	require.JSONEq(t, sourceInput, string(replayInput))
	mapping, err := db.New(pool).GetA2AContextMappingByRun(ctx, replayID)
	require.NoError(t, err)
	require.Equal(t, "explicit-conversation", mapping.ProtocolContextID)
	require.Equal(t, "explicit-root", mapping.RootContextID)
	require.Equal(t, "explicit-task", mapping.ProtocolTaskID)
	require.Equal(t, []string{"explicit-reference"}, mapping.ReferenceTaskIDs)
	require.Equal(t, "explicit-parent-task", mapping.ParentTaskID)
}

func setDeadLetterText(t *testing.T, pool *pgxpool.Pool, runID uuid.UUID, text string) {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, `SET LOCAL session_replication_role = replica`)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, `UPDATE runs SET error_message = $2 WHERE id = $1`, runID, text)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, `UPDATE run_dead_letters SET reason_redacted = $2 WHERE run_id = $1`, runID, text)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, `UPDATE run_attempts SET error_detail_redacted = $2 WHERE run_id = $1`, runID, text)
	require.NoError(t, err)
	require.NoError(t, tx.Commit(ctx))
}
