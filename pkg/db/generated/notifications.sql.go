package db

import (
	"context"
	"time"

	"github.com/google/uuid"
)

type Notification struct {
	ID              uuid.UUID  `db:"id" json:"id"`
	UserID          uuid.UUID  `db:"user_id" json:"user_id"`
	Kind            string     `db:"kind" json:"kind"`
	ResourceType    string     `db:"resource_type" json:"resource_type"`
	ResourceID      uuid.UUID  `db:"resource_id" json:"resource_id"`
	MergeKey        string     `db:"merge_key" json:"merge_key"`
	Payload         []byte     `db:"payload" json:"payload"`
	OccurrenceCount int32      `db:"occurrence_count" json:"occurrence_count"`
	LastOccurredAt  time.Time  `db:"last_occurred_at" json:"last_occurred_at"`
	ReadAt          *time.Time `db:"read_at" json:"read_at"`
	SourceAlertID   *uuid.UUID `db:"source_alert_id" json:"source_alert_id"`
	CreatedAt       time.Time  `db:"created_at" json:"created_at"`
}

type NotificationWithResource struct {
	Notification
	AgentSlug string `db:"agent_slug" json:"agent_slug"`
	AgentName string `db:"agent_name" json:"agent_name"`
}

func scanNotificationWithResource(row interface {
	Scan(dest ...any) error
}, item *NotificationWithResource) error {
	return row.Scan(
		&item.ID,
		&item.UserID,
		&item.Kind,
		&item.ResourceType,
		&item.ResourceID,
		&item.MergeKey,
		&item.Payload,
		&item.OccurrenceCount,
		&item.LastOccurredAt,
		&item.ReadAt,
		&item.SourceAlertID,
		&item.CreatedAt,
		&item.AgentSlug,
		&item.AgentName,
	)
}

const lockNotificationMergeKey = `-- name: LockNotificationMergeKey :exec
SELECT pg_advisory_xact_lock(
    hashtextextended(
        'notification-merge:' || ($1::uuid)::text || ':' || $2::text || ':' || $3::text,
        0
    )
)`

type NotificationMergeKeyParams struct {
	UserID   uuid.UUID `db:"user_id" json:"user_id"`
	Kind     string    `db:"kind" json:"kind"`
	MergeKey string    `db:"merge_key" json:"merge_key"`
}

func (q *Queries) LockNotificationMergeKey(ctx context.Context, arg NotificationMergeKeyParams) error {
	_, err := q.db.Exec(ctx, lockNotificationMergeKey, arg.UserID, arg.Kind, arg.MergeKey)
	return err
}

const mergeNotificationOccurrence = `-- name: MergeNotificationOccurrence :one
UPDATE notifications
SET occurrence_count = occurrence_count + 1,
    last_occurred_at = clock_timestamp()
WHERE id = (
    SELECT candidate.id
    FROM notifications candidate
    WHERE candidate.user_id = $1
      AND candidate.kind = $2
      AND candidate.merge_key = $3
      AND candidate.source_alert_id IS NULL
      AND candidate.created_at > clock_timestamp() - ($4::bigint * INTERVAL '1 second')
    ORDER BY candidate.created_at DESC, candidate.id DESC
    LIMIT 1
)
RETURNING id`

type MergeNotificationOccurrenceParams struct {
	UserID        uuid.UUID `db:"user_id" json:"user_id"`
	Kind          string    `db:"kind" json:"kind"`
	MergeKey      string    `db:"merge_key" json:"merge_key"`
	WindowSeconds int64     `db:"window_seconds" json:"window_seconds"`
}

func (q *Queries) MergeNotificationOccurrence(ctx context.Context, arg MergeNotificationOccurrenceParams) (uuid.UUID, error) {
	var id uuid.UUID
	err := q.db.QueryRow(ctx, mergeNotificationOccurrence, arg.UserID, arg.Kind, arg.MergeKey, arg.WindowSeconds).Scan(&id)
	return id, err
}

const insertNotification = `-- name: InsertNotification :one
INSERT INTO notifications (user_id, kind, resource_type, resource_id, merge_key, payload)
VALUES ($1, $2, $3, $4, $5, $6)
RETURNING id`

type InsertNotificationParams struct {
	UserID       uuid.UUID `db:"user_id" json:"user_id"`
	Kind         string    `db:"kind" json:"kind"`
	ResourceType string    `db:"resource_type" json:"resource_type"`
	ResourceID   uuid.UUID `db:"resource_id" json:"resource_id"`
	MergeKey     string    `db:"merge_key" json:"merge_key"`
	Payload      []byte    `db:"payload" json:"payload"`
}

func (q *Queries) InsertNotification(ctx context.Context, arg InsertNotificationParams) (uuid.UUID, error) {
	var id uuid.UUID
	err := q.db.QueryRow(ctx, insertNotification,
		arg.UserID, arg.Kind, arg.ResourceType, arg.ResourceID, arg.MergeKey, arg.Payload,
	).Scan(&id)
	return id, err
}

const listNotificationsByUser = `-- name: ListNotificationsByUser :many
SELECT n.id, n.user_id, n.kind, n.resource_type, n.resource_id, n.merge_key, n.payload,
       n.occurrence_count, n.last_occurred_at, n.read_at, n.source_alert_id, n.created_at,
       COALESCE(a.slug, '')::text AS agent_slug, COALESCE(a.name, '')::text AS agent_name
FROM notifications n
LEFT JOIN agents a ON n.resource_type = 'agent' AND a.id = n.resource_id
WHERE n.user_id = $1
  AND (
      NOT $2::boolean
      OR (n.last_occurred_at, n.id) < ($3::timestamptz, $4::uuid)
  )
ORDER BY n.last_occurred_at DESC, n.id DESC
LIMIT $5`

type ListNotificationsByUserParams struct {
	UserID           uuid.UUID `db:"user_id" json:"user_id"`
	HasCursor        bool      `db:"has_cursor" json:"has_cursor"`
	CursorOccurredAt time.Time `db:"cursor_occurred_at" json:"cursor_occurred_at"`
	CursorID         uuid.UUID `db:"cursor_id" json:"cursor_id"`
	PageLimit        int32     `db:"page_limit" json:"page_limit"`
}

func (q *Queries) ListNotificationsByUser(ctx context.Context, arg ListNotificationsByUserParams) ([]NotificationWithResource, error) {
	rows, err := q.db.Query(ctx, listNotificationsByUser,
		arg.UserID, arg.HasCursor, arg.CursorOccurredAt, arg.CursorID, arg.PageLimit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]NotificationWithResource, 0, arg.PageLimit)
	for rows.Next() {
		var item NotificationWithResource
		if err := scanNotificationWithResource(rows, &item); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

const countUnreadNotificationsByUser = `-- name: CountUnreadNotificationsByUser :one
SELECT COUNT(*)::int
FROM notifications
WHERE user_id = $1 AND read_at IS NULL`

func (q *Queries) CountUnreadNotificationsByUser(ctx context.Context, userID uuid.UUID) (int32, error) {
	var count int32
	err := q.db.QueryRow(ctx, countUnreadNotificationsByUser, userID).Scan(&count)
	return count, err
}

const getNotificationForUser = `-- name: GetNotificationForUser :one
SELECT n.id, n.user_id, n.kind, n.resource_type, n.resource_id, n.merge_key, n.payload,
       n.occurrence_count, n.last_occurred_at, n.read_at, n.source_alert_id, n.created_at,
       COALESCE(a.slug, '')::text AS agent_slug, COALESCE(a.name, '')::text AS agent_name
FROM notifications n
LEFT JOIN agents a ON n.resource_type = 'agent' AND a.id = n.resource_id
WHERE n.id = $1 AND n.user_id = $2`

type NotificationForUserParams struct {
	ID     uuid.UUID `db:"id" json:"id"`
	UserID uuid.UUID `db:"user_id" json:"user_id"`
}

func (q *Queries) GetNotificationForUser(ctx context.Context, arg NotificationForUserParams) (NotificationWithResource, error) {
	var item NotificationWithResource
	err := scanNotificationWithResource(q.db.QueryRow(ctx, getNotificationForUser, arg.ID, arg.UserID), &item)
	return item, err
}

const markNotificationRead = `-- name: MarkNotificationRead :execrows
UPDATE notifications
SET read_at = COALESCE(read_at, clock_timestamp())
WHERE id = $1 AND user_id = $2 AND source_alert_id IS NULL`

func (q *Queries) MarkNotificationRead(ctx context.Context, arg NotificationForUserParams) (int64, error) {
	tag, err := q.db.Exec(ctx, markNotificationRead, arg.ID, arg.UserID)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}
