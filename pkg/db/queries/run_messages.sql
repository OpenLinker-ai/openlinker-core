-- run_messages.sql
-- Stable message replay model for A2A Message / Part mapping.

-- name: CreateRunMessage :one
INSERT INTO run_messages (
    run_id, event_sequence, role, content, payload
) VALUES (
    $1, $2, $3, $4, $5
)
RETURNING id, run_id, event_sequence, role, content, payload, created_at;

-- name: ListRunMessagesByRun :many
SELECT id, run_id, event_sequence, role, content, payload, created_at
FROM run_messages
WHERE run_id = $1
ORDER BY created_at ASC, id ASC;

-- name: CountRunMessagesByRun :one
SELECT COUNT(*)::int
FROM run_messages
WHERE run_id = $1;

-- name: ListRunMessagesByRuns :many
SELECT id, run_id, event_sequence, role, content, payload, created_at
FROM run_messages
WHERE run_id = ANY($1::uuid[])
ORDER BY run_id ASC, created_at ASC, id ASC;

-- name: ListRunProjectionRecords :many
-- What one Run's Agent produced besides its output, read to decide what to hide
-- from a viewer. Deltas are joined only once the Run has finished.
SELECT 'artifact'::text AS kind, NULL::int AS sequence, content AS payload
FROM run_artifacts
WHERE run_id = $1
UNION ALL
SELECT 'error', NULL, jsonb_build_object('text', error_message)
FROM runs
WHERE id = $1 AND error_message IS NOT NULL
UNION ALL
SELECT 'message', event_sequence, payload
FROM run_messages
WHERE run_id = $1 AND role <> 'user'
UNION ALL
SELECT event_type, sequence, payload
FROM run_events
WHERE run_id = $1 AND event_type IN ('run.message.delta', 'run.artifact.delta', 'run.status.changed')
ORDER BY sequence;
