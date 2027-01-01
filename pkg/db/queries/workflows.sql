-- workflows.sql
-- Minimal production workflow execution engine.

-- name: CreateWorkflow :one
INSERT INTO workflows (user_id, name, description, edges)
VALUES ($1, $2, $3, $4)
RETURNING id, user_id, name, description, status, edges, created_at, updated_at;

-- name: CreateWorkflowNode :one
INSERT INTO workflow_nodes (
    workflow_id, node_key, node_type, agent_id, title, config, position
) VALUES (
    $1, $2, $3, $4, $5, $6, $7
)
RETURNING id, workflow_id, node_key, node_type, agent_id, title, config, position, created_at;

-- name: GetWorkflowByID :one
SELECT id, user_id, name, description, status, edges, created_at, updated_at
FROM workflows
WHERE id = $1;

-- name: ListWorkflowNodes :many
SELECT id, workflow_id, node_key, node_type, agent_id, title, config, position, created_at
FROM workflow_nodes
WHERE workflow_id = $1
ORDER BY position ASC, created_at ASC;

-- name: ListWorkflowNodesByWorkflowIDs :many
SELECT id, workflow_id, node_key, node_type, agent_id, title, config, position, created_at
FROM workflow_nodes
WHERE workflow_id = ANY($1::uuid[])
ORDER BY workflow_id ASC, position ASC, created_at ASC;

-- name: ListWorkflowsByUser :many
SELECT id, user_id, name, description, status, edges, created_at, updated_at
FROM workflows
WHERE user_id = $1
  AND (
      $2::text = ''
      OR id::text ILIKE '%' || $2 || '%'
      OR name ILIKE '%' || $2 || '%'
      OR COALESCE(description, '') ILIKE '%' || $2 || '%'
      OR status ILIKE '%' || $2 || '%'
      OR EXISTS (
          SELECT 1
          FROM workflow_nodes n
          WHERE n.workflow_id = workflows.id
            AND (
                n.id::text ILIKE '%' || $2 || '%'
                OR n.node_key ILIKE '%' || $2 || '%'
                OR n.title ILIKE '%' || $2 || '%'
                OR n.agent_id::text ILIKE '%' || $2 || '%'
            )
      )
  )
  AND ($3::text = '' OR status = $3)
ORDER BY
  CASE WHEN $4 = 'updated_asc' THEN updated_at END ASC,
  CASE WHEN $4 = 'updated_desc' THEN updated_at END DESC,
  CASE WHEN $4 = 'created_asc' THEN created_at END ASC,
  CASE WHEN $4 = 'created_desc' THEN created_at END DESC,
  CASE WHEN $4 = 'name_asc' THEN lower(name) END ASC,
  CASE WHEN $4 = 'name_desc' THEN lower(name) END DESC,
  updated_at DESC,
  created_at DESC,
  id DESC
LIMIT $5 OFFSET $6;

-- name: CountWorkflowsByUser :one
SELECT COUNT(*)::int
FROM workflows
WHERE user_id = $1
  AND (
      $2::text = ''
      OR id::text ILIKE '%' || $2 || '%'
      OR name ILIKE '%' || $2 || '%'
      OR COALESCE(description, '') ILIKE '%' || $2 || '%'
      OR status ILIKE '%' || $2 || '%'
      OR EXISTS (
          SELECT 1
          FROM workflow_nodes n
          WHERE n.workflow_id = workflows.id
            AND (
                n.id::text ILIKE '%' || $2 || '%'
                OR n.node_key ILIKE '%' || $2 || '%'
                OR n.title ILIKE '%' || $2 || '%'
                OR n.agent_id::text ILIKE '%' || $2 || '%'
            )
      )
  )
  AND ($3::text = '' OR status = $3);

-- name: CreateWorkflowRun :one
-- Returns no row while workflow admission is draining. Reading the admission
-- row FOR SHARE makes a committed switch to 'draining' a barrier.
-- An archived workflow yields a NULL version, which the NOT NULL column
-- rejects: archiving is a barrier for new runs.
INSERT INTO workflow_runs (workflow_id, user_id, status, input, attempt_count, workflow_version_id)
SELECT $1, $2, 'running', $3, 1,
       CASE WHEN (SELECT status FROM workflows WHERE id = $1) = 'active'
            THEN COALESCE(sqlc.narg(workflow_version_id)::uuid, (SELECT current_version_id FROM workflows WHERE id = $1)) END
WHERE EXISTS (
    SELECT 1 FROM workflow_admission
    WHERE singleton AND state = 'open'
    FOR SHARE
)
RETURNING id, workflow_id, user_id, status, input, output, error_message,
          started_at, finished_at, created_at, updated_at,
          attempt_count, max_attempts, next_retry_at, claimed_at, last_worker_error;

-- name: CreatePendingWorkflowRun :one
-- Returns no row while workflow admission is draining.
INSERT INTO workflow_runs (workflow_id, user_id, status, input, max_attempts, workflow_version_id)
SELECT $1, $2, 'pending', $3, $4,
       CASE WHEN (SELECT status FROM workflows WHERE id = $1) = 'active'
            THEN COALESCE(sqlc.narg(workflow_version_id)::uuid, (SELECT current_version_id FROM workflows WHERE id = $1)) END
WHERE EXISTS (
    SELECT 1 FROM workflow_admission
    WHERE singleton AND state = 'open'
    FOR SHARE
)
RETURNING id, workflow_id, user_id, status, input, output, error_message,
          started_at, finished_at, created_at, updated_at,
          attempt_count, max_attempts, next_retry_at, claimed_at, last_worker_error;

-- name: CreatePendingExternalExecutionWorkflowRun :one
-- Returns no row on an identity conflict or while workflow admission is
-- draining; callers distinguish the two by looking the identity up.
INSERT INTO workflow_runs (id, workflow_id, user_id, status, input, max_attempts, workflow_version_id)
SELECT $1, $2, $3, 'pending', $4, $5,
       CASE WHEN (SELECT status FROM workflows WHERE id = $2) = 'active'
            THEN COALESCE(sqlc.narg(workflow_version_id)::uuid, (SELECT current_version_id FROM workflows WHERE id = $2)) END
WHERE EXISTS (
    SELECT 1 FROM workflow_admission
    WHERE singleton AND state = 'open'
    FOR SHARE
)
ON CONFLICT (id) DO NOTHING
RETURNING id, workflow_id, user_id, status, input, output, error_message,
          started_at, finished_at, created_at, updated_at,
          attempt_count, max_attempts, next_retry_at, claimed_at, last_worker_error;

-- name: MarkWorkflowRunSuccess :one
UPDATE workflow_runs
SET status = 'success',
    output = $2,
    error_message = NULL,
    finished_at = NOW(),
    updated_at = NOW()
WHERE id = $1
  AND status = 'running'
RETURNING id, workflow_id, user_id, status, input, output, error_message,
          started_at, finished_at, created_at, updated_at,
          attempt_count, max_attempts, next_retry_at, claimed_at, last_worker_error;

-- name: MarkWorkflowRunFailed :one
UPDATE workflow_runs
SET status = 'failed',
    error_message = $2,
    finished_at = NOW(),
    updated_at = NOW()
WHERE id = $1
  AND status = 'running'
RETURNING id, workflow_id, user_id, status, input, output, error_message,
          started_at, finished_at, created_at, updated_at,
          attempt_count, max_attempts, next_retry_at, claimed_at, last_worker_error;

-- name: PauseWorkflowRun :one
UPDATE workflow_runs
SET status = 'paused',
    claimed_at = CASE
        WHEN status = 'running' THEN claimed_at
        ELSE NULL
    END,
    next_retry_at = NULL,
    last_worker_error = NULL,
    updated_at = NOW(),
    revision = revision + 1
WHERE id = $1
  AND (
      status = 'pending'
      OR (status = 'running' AND claimed_at IS NOT NULL)
  )
RETURNING id, workflow_id, user_id, status, input, output, error_message,
          started_at, finished_at, created_at, updated_at,
          attempt_count, max_attempts, next_retry_at, claimed_at, last_worker_error;

-- name: ResumeWorkflowRun :one
UPDATE workflow_runs
SET status = 'pending',
    claimed_at = NULL,
    next_retry_at = NOW(),
    finished_at = NULL,
    error_message = NULL,
    last_worker_error = NULL,
    updated_at = NOW(),
    revision = revision + 1
WHERE id = $1
  AND status = 'paused'
  AND claimed_at IS NULL
RETURNING id, workflow_id, user_id, status, input, output, error_message,
          started_at, finished_at, created_at, updated_at,
          attempt_count, max_attempts, next_retry_at, claimed_at, last_worker_error;

-- name: ReleasePausedWorkflowRunClaim :execrows
UPDATE workflow_runs
SET claimed_at = NULL,
    updated_at = NOW()
WHERE id = sqlc.arg(id)
  AND status = 'paused'
  AND claimed_at = sqlc.arg(expected_claimed_at)
  AND attempt_count = sqlc.arg(expected_attempt_count);

-- name: CancelWorkflowRun :one
UPDATE workflow_runs
SET status = 'canceled',
    claimed_at = NULL,
    next_retry_at = NULL,
    error_message = COALESCE(error_message, 'workflow run canceled by user'),
    finished_at = COALESCE(finished_at, NOW()),
    updated_at = NOW()
WHERE id = $1
  AND status IN ('pending', 'running', 'paused')
RETURNING id, workflow_id, user_id, status, input, output, error_message,
          started_at, finished_at, created_at, updated_at,
          attempt_count, max_attempts, next_retry_at, claimed_at, last_worker_error;

-- name: GetWorkflowRunByID :one
SELECT id, workflow_id, user_id, status, input, output, error_message,
       started_at, finished_at, created_at, updated_at,
       attempt_count, max_attempts, next_retry_at, claimed_at, last_worker_error
FROM workflow_runs
WHERE id = $1;

-- name: ListWorkflowRunsByWorkflow :many
SELECT id, workflow_id, user_id, status, input, output, error_message,
       started_at, finished_at, created_at, updated_at,
       attempt_count, max_attempts, next_retry_at, claimed_at, last_worker_error
FROM workflow_runs
WHERE workflow_id = $1
  AND user_id = $7
  AND NOT EXISTS (SELECT FROM workflow_private_runs p WHERE p.run_id=workflow_runs.id)
  AND (
      $2::text = ''
      OR id::text ILIKE '%' || $2 || '%'
      OR status ILIKE '%' || $2 || '%'
      OR COALESCE(input::text, '') ILIKE '%' || $2 || '%'
      OR (
          (
              COALESCE(output::text, '') ILIKE '%' || $2 || '%'
              OR COALESCE(error_message, '') ILIKE '%' || $2 || '%'
              OR COALESCE(last_worker_error, '') ILIKE '%' || $2 || '%'
              OR EXISTS (
                  SELECT 1
                  FROM workflow_run_steps failed_step
                  WHERE failed_step.workflow_run_id = workflow_runs.id
                    AND COALESCE(failed_step.error_message, '') ILIKE '%' || $2 || '%'
              )
          )
          AND NOT EXISTS (
              SELECT 1
              FROM workflow_run_steps foreign_step
              LEFT JOIN agents foreign_agent ON foreign_agent.id = foreign_step.agent_id
              WHERE foreign_step.workflow_run_id = workflow_runs.id
                AND foreign_agent.creator_id IS DISTINCT FROM workflow_runs.user_id
          )
      )
      OR EXISTS (
          SELECT 1
          FROM workflow_run_steps s
          WHERE s.workflow_run_id = workflow_runs.id
            AND (
                s.id::text ILIKE '%' || $2 || '%'
                OR s.node_key ILIKE '%' || $2 || '%'
                OR s.agent_id::text ILIKE '%' || $2 || '%'
                OR COALESCE(s.run_id::text, '') ILIKE '%' || $2 || '%'
                OR s.status ILIKE '%' || $2 || '%'
            )
      )
  )
  AND ($3::text = '' OR status = $3)
ORDER BY
  CASE WHEN $4 = 'created_asc' THEN created_at END ASC,
  CASE WHEN $4 = 'created_desc' THEN created_at END DESC,
  CASE WHEN $4 = 'updated_asc' THEN updated_at END ASC,
  CASE WHEN $4 = 'updated_desc' THEN updated_at END DESC,
  CASE WHEN $4 = 'finished_asc' THEN finished_at END ASC NULLS LAST,
  CASE WHEN $4 = 'finished_desc' THEN finished_at END DESC NULLS LAST,
  CASE WHEN $4 = 'status_asc' THEN status END ASC,
  CASE WHEN $4 = 'status_desc' THEN status END DESC,
  created_at DESC,
  id DESC
LIMIT $5 OFFSET $6;

-- name: CountWorkflowRunsByWorkflow :one
SELECT COUNT(*)::int
FROM workflow_runs
WHERE workflow_id = $1
  AND user_id = $4
  AND NOT EXISTS (SELECT FROM workflow_private_runs p WHERE p.run_id=workflow_runs.id)
  AND (
      $2::text = ''
      OR id::text ILIKE '%' || $2 || '%'
      OR status ILIKE '%' || $2 || '%'
      OR COALESCE(input::text, '') ILIKE '%' || $2 || '%'
      OR (
          (
              COALESCE(output::text, '') ILIKE '%' || $2 || '%'
              OR COALESCE(error_message, '') ILIKE '%' || $2 || '%'
              OR COALESCE(last_worker_error, '') ILIKE '%' || $2 || '%'
              OR EXISTS (
                  SELECT 1
                  FROM workflow_run_steps failed_step
                  WHERE failed_step.workflow_run_id = workflow_runs.id
                    AND COALESCE(failed_step.error_message, '') ILIKE '%' || $2 || '%'
              )
          )
          AND NOT EXISTS (
              SELECT 1
              FROM workflow_run_steps foreign_step
              LEFT JOIN agents foreign_agent ON foreign_agent.id = foreign_step.agent_id
              WHERE foreign_step.workflow_run_id = workflow_runs.id
                AND foreign_agent.creator_id IS DISTINCT FROM workflow_runs.user_id
          )
      )
      OR EXISTS (
          SELECT 1
          FROM workflow_run_steps s
          WHERE s.workflow_run_id = workflow_runs.id
            AND (
                s.id::text ILIKE '%' || $2 || '%'
                OR s.node_key ILIKE '%' || $2 || '%'
                OR s.agent_id::text ILIKE '%' || $2 || '%'
                OR COALESCE(s.run_id::text, '') ILIKE '%' || $2 || '%'
                OR s.status ILIKE '%' || $2 || '%'
            )
      )
  )
  AND ($3::text = '' OR status = $3);

-- name: ClaimPendingWorkflowRun :one
WITH candidate AS (
    SELECT id
    FROM workflow_runs
    WHERE status = 'pending'
      AND (next_retry_at IS NULL OR next_retry_at <= NOW())
      AND EXISTS (
          SELECT 1 FROM workflow_admission
          WHERE singleton AND state = 'open'
          FOR SHARE
      )
    ORDER BY created_at ASC
    LIMIT 1
    FOR UPDATE SKIP LOCKED
)
UPDATE workflow_runs r
SET status = 'running',
    claimed_at = NOW(),
    next_retry_at = NULL,
    attempt_count = r.attempt_count + 1,
    last_worker_error = NULL,
    updated_at = NOW()
FROM candidate
WHERE r.id = candidate.id
RETURNING r.id, r.workflow_id, r.user_id, r.status, r.input, r.output, r.error_message,
          r.started_at, r.finished_at, r.created_at, r.updated_at,
          r.attempt_count, r.max_attempts, r.next_retry_at, r.claimed_at, r.last_worker_error;

-- name: RequeueStaleWorkflowRuns :execrows
UPDATE workflow_runs
SET status = CASE
        WHEN attempt_count < max_attempts THEN 'pending'
        ELSE 'failed'
    END,
    next_retry_at = CASE
        WHEN attempt_count < max_attempts THEN NOW()
        ELSE NULL
    END,
    claimed_at = NULL,
    finished_at = CASE
        WHEN attempt_count < max_attempts THEN finished_at
        ELSE NOW()
    END,
    error_message = CASE
        WHEN attempt_count < max_attempts THEN error_message
        ELSE COALESCE(error_message, 'workflow run timed out before worker completed')
    END,
    last_worker_error = 'workflow worker stale claim timed out',
    updated_at = NOW()
WHERE status = 'running'
  AND claimed_at IS NOT NULL
  AND claimed_at < $1;

-- name: DeleteWorkflowRunSteps :exec
DELETE FROM workflow_run_steps
WHERE workflow_run_id = $1;

-- name: CreateWorkflowRunStep :one
INSERT INTO workflow_run_steps (
    workflow_run_id, workflow_node_id, node_key, agent_id, status, input, sequence
) VALUES (
    $1, $2, $3, $4, 'running', $5, $6
)
RETURNING id, workflow_run_id, workflow_node_id, node_key, agent_id, run_id,
          status, input, output, error_message, sequence, started_at, finished_at,
          created_at, updated_at, attempt, source;

-- name: AttachWorkflowRunStepRun :execrows
-- A matching re-attachment is accepted and deliberately touches updated_at.
UPDATE workflow_run_steps
SET run_id = $2,
    updated_at = NOW()
WHERE id = $1
  AND status = 'running'
  AND (run_id IS NULL OR run_id = $2);

-- name: MarkWorkflowRunStepSuccess :one
UPDATE workflow_run_steps
SET status = 'success',
    run_id = COALESCE(run_id, $2),
    output = $3,
    error_message = NULL,
    finished_at = NOW(),
    updated_at = NOW()
WHERE id = $1
  AND status = 'running'
  AND (run_id IS NULL OR run_id = $2)
RETURNING id, workflow_run_id, workflow_node_id, node_key, agent_id, run_id,
          status, input, output, error_message, sequence, started_at, finished_at,
          created_at, updated_at, attempt, source;

-- name: MarkWorkflowRunStepFailed :one
UPDATE workflow_run_steps
SET status = 'failed',
    run_id = COALESCE(run_id, $2),
    error_message = $3,
    finished_at = NOW(),
    updated_at = NOW()
WHERE id = $1
  AND status = 'running'
  AND (run_id IS NULL OR run_id = $2)
RETURNING id, workflow_run_id, workflow_node_id, node_key, agent_id, run_id,
          status, input, output, error_message, sequence, started_at, finished_at,
          created_at, updated_at, attempt, source;

-- name: ListWorkflowRunSteps :many
SELECT id, workflow_run_id, workflow_node_id, node_key, agent_id, run_id,
       status, input, output, error_message, sequence, started_at, finished_at,
       created_at, updated_at, attempt, source
FROM workflow_run_steps
WHERE workflow_run_id = $1
  -- Attempts that never started (pending, or canceled before starting) are
  -- scheduling data, not execution records.
  AND status <> 'pending'
  AND NOT (status = 'canceled' AND deadline_at IS NULL)
ORDER BY sequence ASC, attempt ASC, created_at ASC, id ASC;

-- name: ListWorkflowRunStepsByRunIDs :many
SELECT id, workflow_run_id, workflow_node_id, node_key, agent_id, run_id,
       status, input, output, error_message, sequence, started_at, finished_at,
       created_at, updated_at, attempt, source
FROM workflow_run_steps
WHERE workflow_run_id = ANY($1::uuid[])
  -- Attempts that never started (pending, or canceled before starting) are
  -- scheduling data, not execution records.
  AND status <> 'pending'
  AND NOT (status = 'canceled' AND deadline_at IS NULL)
ORDER BY workflow_run_id ASC, sequence ASC, attempt ASC, created_at ASC, id ASC;

-- name: GetWorkflowAdmission :one
SELECT state, reason, changed_by, changed_at
FROM workflow_admission
WHERE singleton;

-- name: SetWorkflowAdmission :one
UPDATE workflow_admission
SET state = $1, reason = $2, changed_by = $3, changed_at = clock_timestamp()
WHERE singleton
RETURNING state, reason, changed_by, changed_at;

-- name: ListForeignWorkflowSources :many
-- Outputs a Run may have received from Agents that do not belong to the viewer:
-- earlier steps of the same Workflow Run, and earlier turns of the same
-- conversation, whose messages Core passes on as history (from_history). The
-- Workflow Run named in request_metadata counts only when a step or launch
-- confirms the Run. Replays follow their original Run, and pre-v2 Runs carry no
-- metadata, so their step decides. The conversation limit equals
-- maxConversationHistoryRuns.
WITH RECURSIVE conversation AS (
    SELECT earlier.run_id
    FROM a2a_context_mappings turn
    JOIN a2a_context_mappings earlier
      ON earlier.user_id = turn.user_id
     AND earlier.root_context_id = turn.root_context_id
     AND (earlier.created_at, earlier.run_id) < (turn.created_at, turn.run_id)
    WHERE turn.run_id = $1
    ORDER BY earlier.created_at DESC, earlier.run_id DESC
    LIMIT 50
), lineage AS (
    SELECT id, user_id, replay_of_run_id, idempotency_key_hash, request_metadata, runtime_contract_id, started_at,
           runs.id <> $1 AS from_history
    FROM runs
    WHERE runs.id = ANY(ARRAY(SELECT run_id FROM conversation) || $1::uuid)
    UNION
    SELECT origin.id, origin.user_id, origin.replay_of_run_id, origin.idempotency_key_hash,
           origin.request_metadata, origin.runtime_contract_id, origin.started_at, lineage.from_history
    FROM lineage
    JOIN runs origin ON origin.id = lineage.replay_of_run_id AND origin.user_id = lineage.user_id
), candidate AS (
    SELECT lineage.id AS run_id, lineage.idempotency_key_hash, lineage.started_at, lineage.from_history,
           workflow_run.id AS workflow_run_id
    FROM lineage
    JOIN workflow_runs workflow_run
      ON workflow_run.user_id = lineage.user_id
     AND workflow_run.id = CASE
         WHEN lineage.request_metadata->>'workflow_run_id' ~ '^[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}$'
         THEN (lineage.request_metadata->>'workflow_run_id')::uuid
     END
    UNION
    SELECT lineage.id, lineage.idempotency_key_hash, lineage.started_at, lineage.from_history, workflow_run.id
    FROM lineage
    JOIN workflow_runs workflow_run
      ON workflow_run.user_id = lineage.user_id
     AND workflow_run.created_at <= lineage.started_at
    WHERE lineage.runtime_contract_id = 'legacy.pre-v2'
), member AS (
    SELECT candidate.run_id, candidate.workflow_run_id, candidate.from_history,
           COALESCE(own_step.started_at, launched_step.started_at, candidate.started_at) AS started_at
    FROM candidate
    LEFT JOIN LATERAL (
        SELECT step.id, step.started_at FROM workflow_run_steps step
        WHERE step.workflow_run_id = candidate.workflow_run_id AND step.run_id = candidate.run_id
        ORDER BY step.attempt DESC LIMIT 1
    ) own_step ON true
    LEFT JOIN LATERAL (
        SELECT launch.workflow_node_id, step.started_at
        FROM workflow_step_launches launch
        LEFT JOIN workflow_run_steps step ON step.id = launch.workflow_run_step_id
        WHERE launch.workflow_run_id = candidate.workflow_run_id
          AND (launch.run_id = candidate.run_id OR launch.idempotency_key_hash = candidate.idempotency_key_hash)
        ORDER BY launch.attempt DESC LIMIT 1
    ) launched_step ON true
    WHERE own_step.id IS NOT NULL OR launched_step.workflow_node_id IS NOT NULL
), source AS (
    SELECT step.agent_id, step.output, member.from_history
    FROM member
    JOIN workflow_run_steps step ON step.workflow_run_id = member.workflow_run_id
    WHERE step.run_id IS DISTINCT FROM member.run_id
      AND step.output IS NOT NULL
      AND step.finished_at <= member.started_at
    UNION ALL
    SELECT earlier.agent_id,
           jsonb_build_object('output', earlier.output, 'messages', said.payloads, 'text', said.text), true
    FROM conversation
    JOIN runs earlier ON earlier.id = conversation.run_id
    LEFT JOIN LATERAL (
        SELECT jsonb_agg(message.payload) AS payloads,
               string_agg(COALESCE(message.payload->>'text', message.payload->>'content'), ''
                          ORDER BY message.created_at, message.id) AS text
        FROM run_messages message
        WHERE message.run_id = earlier.id AND message.role <> 'user'
    ) said ON true
)
SELECT agent.endpoint_auth_header, source.output, source.from_history
FROM source
LEFT JOIN agents agent ON agent.id = source.agent_id
WHERE agent.creator_id IS DISTINCT FROM $2::uuid;
