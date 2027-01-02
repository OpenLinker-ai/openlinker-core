// Hand-maintained SQL query implementation.
// sqlc comparison output is isolated under .sqlc/generated; review it manually before any migration of this runtime package.

package db

import (
	"context"
	"time"

	"github.com/google/uuid"
)

func scanWorkflow(row interface {
	Scan(dest ...any) error
}, w *Workflow) error {
	return row.Scan(&w.ID, &w.UserID, &w.Name, &w.Description, &w.Status, &w.Edges, &w.CreatedAt, &w.UpdatedAt)
}

const createWorkflow = `-- name: CreateWorkflow :one
INSERT INTO workflows (user_id, name, description, edges)
VALUES ($1, $2, $3, $4)
RETURNING id, user_id, name, description, status, edges, created_at, updated_at`

type CreateWorkflowParams struct {
	UserID      uuid.UUID `db:"user_id" json:"user_id"`
	Name        string    `db:"name" json:"name"`
	Description string    `db:"description" json:"description"`
	Edges       []byte    `db:"edges" json:"edges"`
}

func (q *Queries) CreateWorkflow(ctx context.Context, arg CreateWorkflowParams) (Workflow, error) {
	row := q.db.QueryRow(ctx, createWorkflow, arg.UserID, arg.Name, arg.Description, arg.Edges)
	var w Workflow
	err := scanWorkflow(row, &w)
	return w, err
}

func scanWorkflowNode(row interface {
	Scan(dest ...any) error
}, n *WorkflowNode) error {
	return row.Scan(&n.ID, &n.WorkflowID, &n.NodeKey, &n.NodeType, &n.AgentID, &n.Title, &n.Config, &n.Position, &n.CreatedAt)
}

const createWorkflowNode = `-- name: CreateWorkflowNode :one
INSERT INTO workflow_nodes (
    workflow_id, node_key, node_type, agent_id, title, config, position
) VALUES (
    $1, $2, $3, $4, $5, $6, $7
)
RETURNING id, workflow_id, node_key, node_type, agent_id, title, config, position, created_at`

type CreateWorkflowNodeParams struct {
	WorkflowID uuid.UUID `db:"workflow_id" json:"workflow_id"`
	NodeKey    string    `db:"node_key" json:"node_key"`
	NodeType   string    `db:"node_type" json:"node_type"`
	AgentID    uuid.UUID `db:"agent_id" json:"agent_id"`
	Title      string    `db:"title" json:"title"`
	Config     []byte    `db:"config" json:"config"`
	Position   int32     `db:"position" json:"position"`
}

func (q *Queries) CreateWorkflowNode(ctx context.Context, arg CreateWorkflowNodeParams) (WorkflowNode, error) {
	row := q.db.QueryRow(ctx, createWorkflowNode,
		arg.WorkflowID, arg.NodeKey, arg.NodeType, arg.AgentID, arg.Title, arg.Config, arg.Position)
	var n WorkflowNode
	err := scanWorkflowNode(row, &n)
	return n, err
}

const getWorkflowByID = `-- name: GetWorkflowByID :one
SELECT id, user_id, name, description, status, edges, created_at, updated_at
FROM workflows
WHERE id = $1`

func (q *Queries) GetWorkflowByID(ctx context.Context, id uuid.UUID) (Workflow, error) {
	row := q.db.QueryRow(ctx, getWorkflowByID, id)
	var w Workflow
	err := scanWorkflow(row, &w)
	return w, err
}

const listWorkflowNodes = `-- name: ListWorkflowNodes :many
SELECT id, workflow_id, node_key, node_type, agent_id, title, config, position, created_at
FROM workflow_nodes
WHERE workflow_id = $1
ORDER BY position ASC, created_at ASC`

func (q *Queries) ListWorkflowNodes(ctx context.Context, workflowID uuid.UUID) ([]WorkflowNode, error) {
	rows, err := q.db.Query(ctx, listWorkflowNodes, workflowID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var items []WorkflowNode
	for rows.Next() {
		var n WorkflowNode
		if err := scanWorkflowNode(rows, &n); err != nil {
			return nil, err
		}
		items = append(items, n)
	}
	return items, rows.Err()
}

const listWorkflowNodesByWorkflowIDs = `-- name: ListWorkflowNodesByWorkflowIDs :many
SELECT id, workflow_id, node_key, node_type, agent_id, title, config, position, created_at
FROM workflow_nodes
WHERE workflow_id = ANY($1::uuid[])
ORDER BY workflow_id ASC, position ASC, created_at ASC`

func (q *Queries) ListWorkflowNodesByWorkflowIDs(ctx context.Context, workflowIds []uuid.UUID) ([]WorkflowNode, error) {
	rows, err := q.db.Query(ctx, listWorkflowNodesByWorkflowIDs, workflowIds)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var items []WorkflowNode
	for rows.Next() {
		var n WorkflowNode
		if err := scanWorkflowNode(rows, &n); err != nil {
			return nil, err
		}
		items = append(items, n)
	}
	return items, rows.Err()
}

const listWorkflowsByUser = `-- name: ListWorkflowsByUser :many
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
LIMIT $5 OFFSET $6`

type ListWorkflowsByUserParams struct {
	UserID uuid.UUID `db:"user_id" json:"user_id"`
	Query  string    `db:"query" json:"query"`
	Status string    `db:"status" json:"status"`
	Sort   string    `db:"sort" json:"sort"`
	Limit  int32     `db:"limit" json:"limit"`
	Offset int32     `db:"offset" json:"offset"`
}

func (q *Queries) ListWorkflowsByUser(ctx context.Context, arg ListWorkflowsByUserParams) ([]Workflow, error) {
	rows, err := q.db.Query(ctx, listWorkflowsByUser, arg.UserID, arg.Query, arg.Status, arg.Sort, arg.Limit, arg.Offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var items []Workflow
	for rows.Next() {
		var w Workflow
		if err := scanWorkflow(rows, &w); err != nil {
			return nil, err
		}
		items = append(items, w)
	}
	return items, rows.Err()
}

const countWorkflowsByUser = `-- name: CountWorkflowsByUser :one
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
  AND ($3::text = '' OR status = $3)`

type CountWorkflowsByUserParams struct {
	UserID uuid.UUID `db:"user_id" json:"user_id"`
	Query  string    `db:"query" json:"query"`
	Status string    `db:"status" json:"status"`
}

func (q *Queries) CountWorkflowsByUser(ctx context.Context, arg CountWorkflowsByUserParams) (int32, error) {
	row := q.db.QueryRow(ctx, countWorkflowsByUser, arg.UserID, arg.Query, arg.Status)
	var count int32
	err := row.Scan(&count)
	return count, err
}

func scanWorkflowRun(row interface {
	Scan(dest ...any) error
}, r *WorkflowRun) error {
	return row.Scan(
		&r.ID, &r.WorkflowID, &r.UserID, &r.Status, &r.Input, &r.Output, &r.ErrorMessage,
		&r.StartedAt, &r.FinishedAt, &r.CreatedAt, &r.UpdatedAt,
		&r.AttemptCount, &r.MaxAttempts, &r.NextRetryAt, &r.ClaimedAt, &r.LastWorkerError,
	)
}

const createWorkflowRun = `-- name: CreateWorkflowRun :one
INSERT INTO workflow_runs (workflow_id, user_id, status, input, attempt_count, workflow_version_id)
SELECT $1, $2, 'running', $3, 1,
       CASE WHEN (SELECT status FROM workflows WHERE id = $1) = 'active'
            THEN COALESCE($4::uuid, (SELECT current_version_id FROM workflows WHERE id = $1)) END
WHERE EXISTS (
    SELECT 1 FROM workflow_admission
    WHERE singleton AND state = 'open'
    FOR SHARE
)
	RETURNING id, workflow_id, user_id, status, input, output, error_message,
	          started_at, finished_at, created_at, updated_at,
	          attempt_count, max_attempts, next_retry_at, claimed_at, last_worker_error`

type CreateWorkflowRunParams struct {
	WorkflowID        uuid.UUID  `db:"workflow_id" json:"workflow_id"`
	UserID            uuid.UUID  `db:"user_id" json:"user_id"`
	Input             []byte     `db:"input" json:"input"`
	WorkflowVersionID *uuid.UUID `db:"workflow_version_id" json:"workflow_version_id"`
}

func (q *Queries) CreateWorkflowRun(ctx context.Context, arg CreateWorkflowRunParams) (WorkflowRun, error) {
	row := q.db.QueryRow(ctx, createWorkflowRun, arg.WorkflowID, arg.UserID, arg.Input, arg.WorkflowVersionID)
	var r WorkflowRun
	err := scanWorkflowRun(row, &r)
	return r, err
}

const createPendingWorkflowRun = `-- name: CreatePendingWorkflowRun :one
INSERT INTO workflow_runs (workflow_id, user_id, status, input, max_attempts, workflow_version_id)
SELECT $1, $2, 'pending', $3, $4,
       CASE WHEN (SELECT status FROM workflows WHERE id = $1) = 'active'
            THEN COALESCE($5::uuid, (SELECT current_version_id FROM workflows WHERE id = $1)) END
WHERE EXISTS (
    SELECT 1 FROM workflow_admission
    WHERE singleton AND state = 'open'
    FOR SHARE
)
	RETURNING id, workflow_id, user_id, status, input, output, error_message,
	          started_at, finished_at, created_at, updated_at,
	          attempt_count, max_attempts, next_retry_at, claimed_at, last_worker_error`

type CreatePendingWorkflowRunParams struct {
	WorkflowID        uuid.UUID  `db:"workflow_id" json:"workflow_id"`
	UserID            uuid.UUID  `db:"user_id" json:"user_id"`
	Input             []byte     `db:"input" json:"input"`
	MaxAttempts       int32      `db:"max_attempts" json:"max_attempts"`
	WorkflowVersionID *uuid.UUID `db:"workflow_version_id" json:"workflow_version_id"`
}

func (q *Queries) CreatePendingWorkflowRun(ctx context.Context, arg CreatePendingWorkflowRunParams) (WorkflowRun, error) {
	row := q.db.QueryRow(ctx, createPendingWorkflowRun, arg.WorkflowID, arg.UserID, arg.Input, arg.MaxAttempts, arg.WorkflowVersionID)
	var r WorkflowRun
	err := scanWorkflowRun(row, &r)
	return r, err
}

const createPendingExternalExecutionWorkflowRun = `-- name: CreatePendingExternalExecutionWorkflowRun :one
INSERT INTO workflow_runs (id, workflow_id, user_id, status, input, max_attempts, workflow_version_id)
SELECT $1, $2, $3, 'pending', $4, $5,
       CASE WHEN (SELECT status FROM workflows WHERE id = $2) = 'active'
            THEN COALESCE($6::uuid, (SELECT current_version_id FROM workflows WHERE id = $2)) END
WHERE EXISTS (
    SELECT 1 FROM workflow_admission
    WHERE singleton AND state = 'open'
    FOR SHARE
)
	ON CONFLICT (id) DO NOTHING
	RETURNING id, workflow_id, user_id, status, input, output, error_message,
	          started_at, finished_at, created_at, updated_at,
	          attempt_count, max_attempts, next_retry_at, claimed_at, last_worker_error`

type CreatePendingExternalExecutionWorkflowRunParams struct {
	ID                uuid.UUID  `db:"id" json:"id"`
	WorkflowID        uuid.UUID  `db:"workflow_id" json:"workflow_id"`
	UserID            uuid.UUID  `db:"user_id" json:"user_id"`
	Input             []byte     `db:"input" json:"input"`
	MaxAttempts       int32      `db:"max_attempts" json:"max_attempts"`
	WorkflowVersionID *uuid.UUID `db:"workflow_version_id" json:"workflow_version_id"`
}

func (q *Queries) CreatePendingExternalExecutionWorkflowRun(ctx context.Context, arg CreatePendingExternalExecutionWorkflowRunParams) (WorkflowRun, error) {
	row := q.db.QueryRow(ctx, createPendingExternalExecutionWorkflowRun, arg.ID, arg.WorkflowID, arg.UserID, arg.Input, arg.MaxAttempts, arg.WorkflowVersionID)
	var r WorkflowRun
	err := scanWorkflowRun(row, &r)
	return r, err
}

const markWorkflowRunSuccess = `-- name: MarkWorkflowRunSuccess :one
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
		          attempt_count, max_attempts, next_retry_at, claimed_at, last_worker_error`

type MarkWorkflowRunSuccessParams struct {
	ID     uuid.UUID `db:"id" json:"id"`
	Output []byte    `db:"output" json:"output"`
}

func (q *Queries) MarkWorkflowRunSuccess(ctx context.Context, arg MarkWorkflowRunSuccessParams) (WorkflowRun, error) {
	row := q.db.QueryRow(ctx, markWorkflowRunSuccess, arg.ID, arg.Output)
	var r WorkflowRun
	err := scanWorkflowRun(row, &r)
	return r, err
}

const markWorkflowRunFailed = `-- name: MarkWorkflowRunFailed :one
		UPDATE workflow_runs
	SET status = 'failed',
	    error_message = $2,
	    finished_at = NOW(),
	    updated_at = NOW()
		WHERE id = $1
		  AND status = 'running'
		RETURNING id, workflow_id, user_id, status, input, output, error_message,
		          started_at, finished_at, created_at, updated_at,
		          attempt_count, max_attempts, next_retry_at, claimed_at, last_worker_error`

type MarkWorkflowRunFailedParams struct {
	ID           uuid.UUID `db:"id" json:"id"`
	ErrorMessage *string   `db:"error_message" json:"error_message"`
}

func (q *Queries) MarkWorkflowRunFailed(ctx context.Context, arg MarkWorkflowRunFailedParams) (WorkflowRun, error) {
	row := q.db.QueryRow(ctx, markWorkflowRunFailed, arg.ID, arg.ErrorMessage)
	var r WorkflowRun
	err := scanWorkflowRun(row, &r)
	return r, err
}

const pauseWorkflowRun = `-- name: PauseWorkflowRun :one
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
	          attempt_count, max_attempts, next_retry_at, claimed_at, last_worker_error`

func (q *Queries) PauseWorkflowRun(ctx context.Context, id uuid.UUID) (WorkflowRun, error) {
	row := q.db.QueryRow(ctx, pauseWorkflowRun, id)
	var r WorkflowRun
	err := scanWorkflowRun(row, &r)
	return r, err
}

const resumeWorkflowRun = `-- name: ResumeWorkflowRun :one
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
	          attempt_count, max_attempts, next_retry_at, claimed_at, last_worker_error`

func (q *Queries) ResumeWorkflowRun(ctx context.Context, id uuid.UUID) (WorkflowRun, error) {
	row := q.db.QueryRow(ctx, resumeWorkflowRun, id)
	var r WorkflowRun
	err := scanWorkflowRun(row, &r)
	return r, err
}

const releasePausedWorkflowRunClaim = `-- name: ReleasePausedWorkflowRunClaim :execrows
UPDATE workflow_runs
SET claimed_at = NULL,
    updated_at = NOW()
WHERE id = $1
  AND status = 'paused'
  AND claimed_at = $2
  AND attempt_count = $3
`

type ReleasePausedWorkflowRunClaimParams struct {
	ID                   uuid.UUID `db:"id" json:"id"`
	ExpectedClaimedAt    time.Time `db:"expected_claimed_at" json:"expected_claimed_at"`
	ExpectedAttemptCount int32     `db:"expected_attempt_count" json:"expected_attempt_count"`
}

func (q *Queries) ReleasePausedWorkflowRunClaim(ctx context.Context, arg ReleasePausedWorkflowRunClaimParams) (int64, error) {
	tag, err := q.db.Exec(ctx, releasePausedWorkflowRunClaim, arg.ID, arg.ExpectedClaimedAt, arg.ExpectedAttemptCount)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

const cancelWorkflowRun = `-- name: CancelWorkflowRun :one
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
	          attempt_count, max_attempts, next_retry_at, claimed_at, last_worker_error`

func (q *Queries) CancelWorkflowRun(ctx context.Context, id uuid.UUID) (WorkflowRun, error) {
	row := q.db.QueryRow(ctx, cancelWorkflowRun, id)
	var r WorkflowRun
	err := scanWorkflowRun(row, &r)
	return r, err
}

const getWorkflowRunByID = `-- name: GetWorkflowRunByID :one
		SELECT id, workflow_id, user_id, status, input, output, error_message,
	       started_at, finished_at, created_at, updated_at,
	       attempt_count, max_attempts, next_retry_at, claimed_at, last_worker_error
	FROM workflow_runs
	WHERE id = $1`

func (q *Queries) GetWorkflowRunByID(ctx context.Context, id uuid.UUID) (WorkflowRun, error) {
	row := q.db.QueryRow(ctx, getWorkflowRunByID, id)
	var r WorkflowRun
	err := scanWorkflowRun(row, &r)
	return r, err
}

const listWorkflowRunsByWorkflow = `-- name: ListWorkflowRunsByWorkflow :many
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
LIMIT $5 OFFSET $6`

type ListWorkflowRunsByWorkflowParams struct {
	WorkflowID uuid.UUID `db:"workflow_id" json:"workflow_id"`
	Query      string    `db:"query" json:"query"`
	Status     string    `db:"status" json:"status"`
	Sort       string    `db:"sort" json:"sort"`
	Limit      int32     `db:"limit" json:"limit"`
	Offset     int32     `db:"offset" json:"offset"`
	UserID     uuid.UUID `db:"user_id" json:"user_id"`
}

func (q *Queries) ListWorkflowRunsByWorkflow(ctx context.Context, arg ListWorkflowRunsByWorkflowParams) ([]WorkflowRun, error) {
	rows, err := q.db.Query(ctx, listWorkflowRunsByWorkflow, arg.WorkflowID, arg.Query, arg.Status, arg.Sort, arg.Limit, arg.Offset, arg.UserID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var items []WorkflowRun
	for rows.Next() {
		var r WorkflowRun
		if err := scanWorkflowRun(rows, &r); err != nil {
			return nil, err
		}
		items = append(items, r)
	}
	return items, rows.Err()
}

const countWorkflowRunsByWorkflow = `-- name: CountWorkflowRunsByWorkflow :one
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
  AND ($3::text = '' OR status = $3)`

type CountWorkflowRunsByWorkflowParams struct {
	WorkflowID uuid.UUID `db:"workflow_id" json:"workflow_id"`
	Query      string    `db:"query" json:"query"`
	Status     string    `db:"status" json:"status"`
	UserID     uuid.UUID `db:"user_id" json:"user_id"`
}

func (q *Queries) CountWorkflowRunsByWorkflow(ctx context.Context, arg CountWorkflowRunsByWorkflowParams) (int32, error) {
	row := q.db.QueryRow(ctx, countWorkflowRunsByWorkflow, arg.WorkflowID, arg.Query, arg.Status, arg.UserID)
	var count int32
	err := row.Scan(&count)
	return count, err
}

const claimPendingWorkflowRun = `-- name: ClaimPendingWorkflowRun :one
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
	          r.attempt_count, r.max_attempts, r.next_retry_at, r.claimed_at, r.last_worker_error`

func (q *Queries) ClaimPendingWorkflowRun(ctx context.Context) (WorkflowRun, error) {
	row := q.db.QueryRow(ctx, claimPendingWorkflowRun)
	var r WorkflowRun
	err := scanWorkflowRun(row, &r)
	return r, err
}

const requeueStaleWorkflowRuns = `-- name: RequeueStaleWorkflowRuns :execrows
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
	  AND claimed_at < $1`

func (q *Queries) RequeueStaleWorkflowRuns(ctx context.Context, before time.Time) (int64, error) {
	tag, err := q.db.Exec(ctx, requeueStaleWorkflowRuns, before)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

const deleteWorkflowRunSteps = `-- name: DeleteWorkflowRunSteps :exec
	DELETE FROM workflow_run_steps
	WHERE workflow_run_id = $1`

func (q *Queries) DeleteWorkflowRunSteps(ctx context.Context, workflowRunID uuid.UUID) error {
	_, err := q.db.Exec(ctx, deleteWorkflowRunSteps, workflowRunID)
	return err
}

func scanWorkflowRunStep(row interface {
	Scan(dest ...any) error
}, s *WorkflowRunStep) error {
	return row.Scan(
		&s.ID, &s.WorkflowRunID, &s.WorkflowNodeID, &s.NodeKey, &s.AgentID, &s.RunID,
		&s.Status, &s.Input, &s.Output, &s.ErrorMessage, &s.Sequence, &s.StartedAt, &s.FinishedAt,
		&s.CreatedAt, &s.UpdatedAt, &s.Attempt, &s.Source,
	)
}

const createWorkflowRunStep = `-- name: CreateWorkflowRunStep :one
INSERT INTO workflow_run_steps (
    workflow_run_id, workflow_node_id, node_key, agent_id, status, input, sequence
) VALUES (
    $1, $2, $3, $4, 'running', $5, $6
)
RETURNING id, workflow_run_id, workflow_node_id, node_key, agent_id, run_id,
          status, input, output, error_message, sequence, started_at, finished_at,
          created_at, updated_at, attempt, source`

type CreateWorkflowRunStepParams struct {
	WorkflowRunID  uuid.UUID `db:"workflow_run_id" json:"workflow_run_id"`
	WorkflowNodeID uuid.UUID `db:"workflow_node_id" json:"workflow_node_id"`
	NodeKey        string    `db:"node_key" json:"node_key"`
	AgentID        uuid.UUID `db:"agent_id" json:"agent_id"`
	Input          []byte    `db:"input" json:"input"`
	Sequence       int32     `db:"sequence" json:"sequence"`
}

func (q *Queries) CreateWorkflowRunStep(ctx context.Context, arg CreateWorkflowRunStepParams) (WorkflowRunStep, error) {
	row := q.db.QueryRow(ctx, createWorkflowRunStep,
		arg.WorkflowRunID, arg.WorkflowNodeID, arg.NodeKey, arg.AgentID, arg.Input, arg.Sequence)
	var s WorkflowRunStep
	err := scanWorkflowRunStep(row, &s)
	return s, err
}

const attachWorkflowRunStepRun = `-- name: AttachWorkflowRunStepRun :execrows
-- A matching re-attachment is accepted and deliberately touches updated_at.
UPDATE workflow_run_steps
SET run_id = $2,
    updated_at = NOW()
WHERE id = $1
  AND status = 'running'
  AND (run_id IS NULL OR run_id = $2)
`

type AttachWorkflowRunStepRunParams struct {
	ID    uuid.UUID `db:"id" json:"id"`
	RunID uuid.UUID `db:"run_id" json:"run_id"`
}

func (q *Queries) AttachWorkflowRunStepRun(ctx context.Context, arg AttachWorkflowRunStepRunParams) (int64, error) {
	result, err := q.db.Exec(ctx, attachWorkflowRunStepRun, arg.ID, arg.RunID)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const markWorkflowRunStepSuccess = `-- name: MarkWorkflowRunStepSuccess :one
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
          created_at, updated_at, attempt, source`

type MarkWorkflowRunStepSuccessParams struct {
	ID     uuid.UUID  `db:"id" json:"id"`
	RunID  *uuid.UUID `db:"run_id" json:"run_id"`
	Output []byte     `db:"output" json:"output"`
}

func (q *Queries) MarkWorkflowRunStepSuccess(ctx context.Context, arg MarkWorkflowRunStepSuccessParams) (WorkflowRunStep, error) {
	row := q.db.QueryRow(ctx, markWorkflowRunStepSuccess, arg.ID, arg.RunID, arg.Output)
	var s WorkflowRunStep
	err := scanWorkflowRunStep(row, &s)
	return s, err
}

const markWorkflowRunStepFailed = `-- name: MarkWorkflowRunStepFailed :one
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
          created_at, updated_at, attempt, source`

type MarkWorkflowRunStepFailedParams struct {
	ID           uuid.UUID  `db:"id" json:"id"`
	RunID        *uuid.UUID `db:"run_id" json:"run_id"`
	ErrorMessage *string    `db:"error_message" json:"error_message"`
}

func (q *Queries) MarkWorkflowRunStepFailed(ctx context.Context, arg MarkWorkflowRunStepFailedParams) (WorkflowRunStep, error) {
	row := q.db.QueryRow(ctx, markWorkflowRunStepFailed, arg.ID, arg.RunID, arg.ErrorMessage)
	var s WorkflowRunStep
	err := scanWorkflowRunStep(row, &s)
	return s, err
}

const listWorkflowRunSteps = `-- name: ListWorkflowRunSteps :many
SELECT id, workflow_run_id, workflow_node_id, node_key, agent_id, run_id,
       status, input, output, error_message, sequence, started_at, finished_at,
       created_at, updated_at, attempt, source
FROM workflow_run_steps
WHERE workflow_run_id = $1
  -- Attempts that never started (pending, or canceled before starting) are
  -- scheduling data, not execution records.
  AND status <> 'pending'
  AND NOT (status = 'canceled' AND deadline_at IS NULL)
ORDER BY sequence ASC, attempt ASC, created_at ASC, id ASC`

func (q *Queries) ListWorkflowRunSteps(ctx context.Context, workflowRunID uuid.UUID) ([]WorkflowRunStep, error) {
	rows, err := q.db.Query(ctx, listWorkflowRunSteps, workflowRunID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var items []WorkflowRunStep
	for rows.Next() {
		var s WorkflowRunStep
		if err := scanWorkflowRunStep(rows, &s); err != nil {
			return nil, err
		}
		items = append(items, s)
	}
	return items, rows.Err()
}

const listWorkflowRunStepsByRunIDs = `-- name: ListWorkflowRunStepsByRunIDs :many
SELECT id, workflow_run_id, workflow_node_id, node_key, agent_id, run_id,
       status, input, output, error_message, sequence, started_at, finished_at,
       created_at, updated_at, attempt, source
FROM workflow_run_steps
WHERE workflow_run_id = ANY($1::uuid[])
  -- Attempts that never started (pending, or canceled before starting) are
  -- scheduling data, not execution records.
  AND status <> 'pending'
  AND NOT (status = 'canceled' AND deadline_at IS NULL)
ORDER BY workflow_run_id ASC, sequence ASC, attempt ASC, created_at ASC, id ASC`

func (q *Queries) ListWorkflowRunStepsByRunIDs(ctx context.Context, workflowRunIds []uuid.UUID) ([]WorkflowRunStep, error) {
	rows, err := q.db.Query(ctx, listWorkflowRunStepsByRunIDs, workflowRunIds)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var items []WorkflowRunStep
	for rows.Next() {
		var s WorkflowRunStep
		if err := scanWorkflowRunStep(rows, &s); err != nil {
			return nil, err
		}
		items = append(items, s)
	}
	return items, rows.Err()
}

const getWorkflowAdmission = `-- name: GetWorkflowAdmission :one
SELECT state, reason, changed_by, changed_at
FROM workflow_admission
WHERE singleton`

type WorkflowAdmission struct {
	State     string     `db:"state" json:"state"`
	Reason    *string    `db:"reason" json:"reason"`
	ChangedBy *uuid.UUID `db:"changed_by" json:"changed_by"`
	ChangedAt time.Time  `db:"changed_at" json:"changed_at"`
}

func (q *Queries) GetWorkflowAdmission(ctx context.Context) (WorkflowAdmission, error) {
	row := q.db.QueryRow(ctx, getWorkflowAdmission)
	var i WorkflowAdmission
	err := row.Scan(&i.State, &i.Reason, &i.ChangedBy, &i.ChangedAt)
	return i, err
}

const setWorkflowAdmission = `-- name: SetWorkflowAdmission :one
UPDATE workflow_admission
SET state = $1, reason = $2, changed_by = $3, changed_at = clock_timestamp()
WHERE singleton
RETURNING state, reason, changed_by, changed_at`

type SetWorkflowAdmissionParams struct {
	State     string     `db:"state" json:"state"`
	Reason    *string    `db:"reason" json:"reason"`
	ChangedBy *uuid.UUID `db:"changed_by" json:"changed_by"`
}

// SetWorkflowAdmission takes the admission row lock. It waits for every run
// creation or claim that already read the row FOR SHARE, so once it commits as
// 'draining' nothing created or claimed afterwards saw 'open'.
func (q *Queries) SetWorkflowAdmission(ctx context.Context, arg SetWorkflowAdmissionParams) (WorkflowAdmission, error) {
	row := q.db.QueryRow(ctx, setWorkflowAdmission, arg.State, arg.Reason, arg.ChangedBy)
	var i WorkflowAdmission
	err := row.Scan(&i.State, &i.Reason, &i.ChangedBy, &i.ChangedAt)
	return i, err
}

func (q *Queries) WorkflowPrivateChild(ctx context.Context, runID uuid.UUID) (bool, error) {
	var private bool
	err := q.db.QueryRow(ctx, "SELECT EXISTS(SELECT FROM workflow_private_children WHERE run_id=$1)", runID).Scan(&private)
	return private, err
}

func (q *Queries) WorkflowPrivateRun(ctx context.Context, runID uuid.UUID) (bool, error) {
	var private bool
	err := q.db.QueryRow(ctx, "SELECT EXISTS(SELECT FROM workflow_private_runs WHERE run_id=$1)", runID).Scan(&private)
	return private, err
}

type OrdinaryRunQueries struct{ *Queries }

func (q OrdinaryRunQueries) GetRunByID(ctx context.Context, id uuid.UUID) (Run, error) {
	return q.GetOrdinaryRunByID(ctx, id)
}

func (q *Queries) GetOrdinaryRunByID(ctx context.Context, id uuid.UUID) (Run, error) {
	row := q.db.QueryRow(ctx, getRunByID+" AND NOT EXISTS (SELECT FROM workflow_private_children k WHERE k.run_id=runs.id)", id)
	var run Run
	err := scanRun(row, &run)
	return run, err
}

func (q *Queries) GetOrdinaryWorkflowRunByID(ctx context.Context, id uuid.UUID) (WorkflowRun, error) {
	row := q.db.QueryRow(ctx, getWorkflowRunByID+" AND NOT EXISTS (SELECT FROM workflow_private_runs p WHERE p.run_id=workflow_runs.id)", id)
	var run WorkflowRun
	err := scanWorkflowRun(row, &run)
	return run, err
}

const listForeignWorkflowSources = `-- name: ListForeignWorkflowSources :many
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
WHERE agent.creator_id IS DISTINCT FROM $2::uuid`

type ListForeignWorkflowSourcesParams struct {
	RunID    uuid.UUID `db:"run_id" json:"run_id"`
	ViewerID uuid.UUID `db:"viewer_id" json:"viewer_id"`
}

type ListForeignWorkflowSourcesRow struct {
	EndpointAuthHeader *string `db:"endpoint_auth_header" json:"-"`
	Output             []byte  `db:"output" json:"output"`
	FromHistory        bool    `db:"from_history" json:"from_history"`
}

func (q *Queries) ListForeignWorkflowSources(ctx context.Context, arg ListForeignWorkflowSourcesParams) ([]ListForeignWorkflowSourcesRow, error) {
	rows, err := q.db.Query(ctx, listForeignWorkflowSources, arg.RunID, arg.ViewerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []ListForeignWorkflowSourcesRow{}
	for rows.Next() {
		var i ListForeignWorkflowSourcesRow
		if err := rows.Scan(&i.EndpointAuthHeader, &i.Output, &i.FromHistory); err != nil {
			return nil, err
		}
		items = append(items, i)
	}
	return items, rows.Err()
}
