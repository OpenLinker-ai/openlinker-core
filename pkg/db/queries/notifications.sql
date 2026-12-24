-- name: LockNotificationMergeKey :exec
SELECT pg_advisory_xact_lock(
    hashtextextended(
        'notification-merge:' || (sqlc.arg(user_id)::uuid)::text || ':' || sqlc.arg(kind)::text || ':' || sqlc.arg(merge_key)::text,
        0
    )
);

-- name: MergeNotificationOccurrence :one
UPDATE notifications
SET occurrence_count = occurrence_count + 1,
    last_occurred_at = clock_timestamp()
WHERE id = (
    SELECT candidate.id
    FROM notifications candidate
    WHERE candidate.user_id = sqlc.arg(user_id)
      AND candidate.kind = sqlc.arg(kind)
      AND candidate.merge_key = sqlc.arg(merge_key)
      AND candidate.source_alert_id IS NULL
      AND candidate.created_at > clock_timestamp() - (sqlc.arg(window_seconds)::bigint * INTERVAL '1 second')
    ORDER BY candidate.created_at DESC, candidate.id DESC
    LIMIT 1
)
RETURNING id;

-- name: InsertNotification :one
INSERT INTO notifications (user_id, kind, resource_type, resource_id, merge_key, payload)
VALUES ($1, $2, $3, $4, $5, $6)
RETURNING id;

-- name: ListNotificationsByUser :many
SELECT n.id, n.user_id, n.kind, n.resource_type, n.resource_id, n.merge_key, n.payload,
       n.occurrence_count, n.last_occurred_at, n.read_at, n.source_alert_id, n.created_at,
       COALESCE(a.slug, '')::text AS agent_slug, COALESCE(a.name, '')::text AS agent_name
FROM notifications n
LEFT JOIN agents a ON n.resource_type = 'agent' AND a.id = n.resource_id
WHERE n.user_id = sqlc.arg(user_id)
  AND (
      NOT sqlc.arg(has_cursor)::boolean
      OR (n.last_occurred_at, n.id) < (sqlc.arg(cursor_occurred_at)::timestamptz, sqlc.arg(cursor_id)::uuid)
  )
ORDER BY n.last_occurred_at DESC, n.id DESC
LIMIT sqlc.arg(page_limit);

-- name: CountUnreadNotificationsByUser :one
SELECT COUNT(*)::int
FROM notifications
WHERE user_id = $1 AND read_at IS NULL;

-- name: GetNotificationForUser :one
SELECT n.id, n.user_id, n.kind, n.resource_type, n.resource_id, n.merge_key, n.payload,
       n.occurrence_count, n.last_occurred_at, n.read_at, n.source_alert_id, n.created_at,
       COALESCE(a.slug, '')::text AS agent_slug, COALESCE(a.name, '')::text AS agent_name
FROM notifications n
LEFT JOIN agents a ON n.resource_type = 'agent' AND a.id = n.resource_id
WHERE n.id = $1 AND n.user_id = $2;

-- name: MarkNotificationRead :execrows
UPDATE notifications
SET read_at = COALESCE(read_at, clock_timestamp())
WHERE id = $1 AND user_id = $2 AND source_alert_id IS NULL;
