// Hand-maintained SQL query implementation.
// sqlc comparison output is isolated under .sqlc/generated; review it manually before any migration of this runtime package.

package db

import (
	"context"

	"github.com/google/uuid"
)

func scanRunMessage(row interface {
	Scan(dest ...any) error
}, m *RunMessage) error {
	return row.Scan(
		&m.ID,
		&m.RunID,
		&m.EventSequence,
		&m.Role,
		&m.Content,
		&m.Payload,
		&m.CreatedAt,
	)
}

const createRunMessage = `-- name: CreateRunMessage :one
INSERT INTO run_messages (
    run_id, event_sequence, role, content, payload
) VALUES (
    $1, $2, $3, $4, $5
)
RETURNING id, run_id, event_sequence, role, content, payload, created_at`

type CreateRunMessageParams struct {
	RunID         uuid.UUID `db:"run_id" json:"run_id"`
	EventSequence *int32    `db:"event_sequence" json:"event_sequence"`
	Role          string    `db:"role" json:"role"`
	Content       string    `db:"content" json:"content"`
	Payload       []byte    `db:"payload" json:"payload"`
}

func (q *Queries) CreateRunMessage(ctx context.Context, arg CreateRunMessageParams) (RunMessage, error) {
	row := q.db.QueryRow(ctx, createRunMessage,
		arg.RunID,
		arg.EventSequence,
		arg.Role,
		arg.Content,
		arg.Payload,
	)
	var m RunMessage
	err := scanRunMessage(row, &m)
	return m, err
}

const listRunMessagesByRun = `-- name: ListRunMessagesByRun :many
SELECT id, run_id, event_sequence, role, content, payload, created_at
FROM run_messages
WHERE run_id = $1
ORDER BY created_at ASC, id ASC`

func (q *Queries) ListRunMessagesByRun(ctx context.Context, runID uuid.UUID) ([]RunMessage, error) {
	rows, err := q.db.Query(ctx, listRunMessagesByRun, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var items []RunMessage
	for rows.Next() {
		var m RunMessage
		if err := scanRunMessage(rows, &m); err != nil {
			return nil, err
		}
		items = append(items, m)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

const countRunMessagesByRun = `-- name: CountRunMessagesByRun :one
SELECT COUNT(*)::int
FROM run_messages
WHERE run_id = $1`

func (q *Queries) CountRunMessagesByRun(ctx context.Context, runID uuid.UUID) (int32, error) {
	var count int32
	err := q.db.QueryRow(ctx, countRunMessagesByRun, runID).Scan(&count)
	return count, err
}

const listRunMessagesByRuns = `-- name: ListRunMessagesByRuns :many
SELECT id, run_id, event_sequence, role, content, payload, created_at
FROM run_messages
WHERE run_id = ANY($1::uuid[])
ORDER BY run_id ASC, created_at ASC, id ASC`

func (q *Queries) ListRunMessagesByRuns(ctx context.Context, runIDs []uuid.UUID) ([]RunMessage, error) {
	rows, err := q.db.Query(ctx, listRunMessagesByRuns, runIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var items []RunMessage
	for rows.Next() {
		var m RunMessage
		if err := scanRunMessage(rows, &m); err != nil {
			return nil, err
		}
		items = append(items, m)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

const listRunProjectionRecords = `-- name: ListRunProjectionRecords :many
-- What one Run's Agent produced besides its output, read to decide what to hide
-- from a viewer. Messages and deltas matter only once the Run has finished.
SELECT 'artifact'::text AS kind, NULL::int AS sequence, content AS payload
FROM run_artifacts
WHERE run_id = $1
UNION ALL
SELECT 'message', event_sequence, payload
FROM run_messages
WHERE $2::bool AND run_id = $1 AND role <> 'user'
UNION ALL
SELECT event_type, sequence, payload
FROM run_events
WHERE $2::bool AND run_id = $1 AND event_type IN ('run.message.delta', 'run.artifact.delta')
ORDER BY sequence`

type ListRunProjectionRecordsParams struct {
	RunID    uuid.UUID `db:"run_id" json:"run_id"`
	Finished bool      `db:"finished" json:"finished"`
}

type ListRunProjectionRecordsRow struct {
	Kind     string `db:"kind" json:"kind"`
	Sequence *int32 `db:"sequence" json:"sequence"`
	Payload  []byte `db:"payload" json:"payload"`
}

func (q *Queries) ListRunProjectionRecords(ctx context.Context, arg ListRunProjectionRecordsParams) ([]ListRunProjectionRecordsRow, error) {
	rows, err := q.db.Query(ctx, listRunProjectionRecords, arg.RunID, arg.Finished)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []ListRunProjectionRecordsRow{}
	for rows.Next() {
		var i ListRunProjectionRecordsRow
		if err := rows.Scan(&i.Kind, &i.Sequence, &i.Payload); err != nil {
			return nil, err
		}
		items = append(items, i)
	}
	return items, rows.Err()
}
