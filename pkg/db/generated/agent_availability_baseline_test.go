package db

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

const baselineUpsertAgentAvailabilityAlert = `-- name: UpsertAgentAvailabilityAlert :one
INSERT INTO agent_availability_alerts (
    agent_id, creator_id, alert_type, severity, availability_status,
    consecutive_failures, title, message, last_error, repair_hints
) VALUES (
    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10
)
ON CONFLICT (agent_id, alert_type) WHERE read_at IS NULL DO UPDATE
SET severity = EXCLUDED.severity,
    availability_status = EXCLUDED.availability_status,
    consecutive_failures = EXCLUDED.consecutive_failures,
    title = EXCLUDED.title,
    message = EXCLUDED.message,
    last_error = EXCLUDED.last_error,
    repair_hints = EXCLUDED.repair_hints,
    updated_at = NOW()
RETURNING id, agent_id, creator_id, alert_type, severity, availability_status,
          consecutive_failures, title, message, last_error, repair_hints,
          read_at, created_at, updated_at`

const baselineMarkAgentAvailabilityAlertRead = `-- name: MarkAgentAvailabilityAlertRead :one
UPDATE agent_availability_alerts
SET read_at = COALESCE(read_at, NOW()),
    updated_at = NOW()
WHERE id = $1 AND creator_id = $2
RETURNING id, agent_id, creator_id, alert_type, severity, availability_status,
          consecutive_failures, title, message, last_error, repair_hints,
          read_at, created_at, updated_at`

const baselineListAgentAvailabilityAlertsByCreator = `-- name: ListAgentAvailabilityAlertsByCreator :many
SELECT aa.id, aa.agent_id, a.slug AS agent_slug, a.name AS agent_name,
       aa.creator_id, aa.alert_type, aa.severity, aa.availability_status,
       aa.consecutive_failures, aa.title, aa.message, aa.last_error,
       aa.repair_hints, aa.read_at, aa.created_at, aa.updated_at
FROM agent_availability_alerts aa
JOIN agents a ON a.id = aa.agent_id
WHERE aa.creator_id = $1
ORDER BY (aa.read_at IS NULL) DESC, aa.created_at DESC
LIMIT $2`

const baselineCountUnreadAgentAvailabilityAlertsByCreator = `-- name: CountUnreadAgentAvailabilityAlertsByCreator :one
SELECT COUNT(*)::int
FROM agent_availability_alerts
WHERE creator_id = $1 AND read_at IS NULL`

func TestAvailabilityAlertStatementsMatchTheBaselineProgram(t *testing.T) {
	for name, pair := range map[string][2]string{
		"upsert":       {baselineUpsertAgentAvailabilityAlert, upsertAgentAvailabilityAlert},
		"mark read":    {baselineMarkAgentAvailabilityAlertRead, markAgentAvailabilityAlertRead},
		"list":         {baselineListAgentAvailabilityAlertsByCreator, listAgentAvailabilityAlertsByCreator},
		"count unread": {baselineCountUnreadAgentAvailabilityAlertsByCreator, countUnreadAgentAvailabilityAlertsByCreator},
	} {
		if pair[0] != pair[1] {
			t.Fatalf("%s statement no longer matches the baseline program; the original alert endpoints must not change", name)
		}
	}
}

func TestBaselineAlertStatementsProduceNotifications(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	ownerID, agentID := uuid.New(), uuid.New()
	suffix := ownerID.String()[:8]
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		for _, cleanup := range []struct {
			statement string
			id        uuid.UUID
		}{
			{`DELETE FROM agents WHERE id = $1`, agentID},
			{`DELETE FROM users WHERE id = $1`, ownerID},
		} {
			if _, err := pool.Exec(cleanupCtx, cleanup.statement, cleanup.id); err != nil {
				t.Errorf("cleanup %q: %v", cleanup.statement, err)
			}
		}
		var left int
		if err := pool.QueryRow(cleanupCtx, `
SELECT (SELECT count(*) FROM notifications WHERE user_id = $1)
     + (SELECT count(*) FROM agent_availability_alerts WHERE creator_id = $1)
     + (SELECT count(*) FROM agents WHERE creator_id = $1)
     + (SELECT count(*) FROM users WHERE id = $1)`, ownerID).Scan(&left); err != nil || left != 0 {
			t.Errorf("cleanup left %d rows behind: %v", left, err)
		}
	})
	if _, err := pool.Exec(ctx, `INSERT INTO users (id, email, password_hash, display_name, is_creator)
VALUES ($1, $2, 'hash', 'Baseline alert owner', TRUE)`, ownerID, "baseline-alert-"+suffix+"@example.test"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO agents (id, creator_id, slug, name, description, endpoint_url, price_per_call_cents)
VALUES ($1, $2, $3, 'Baseline alert agent', 'fixture', 'https://example.test/baseline-alert', 0)`,
		agentID, ownerID, "baseline-alert-"+suffix); err != nil {
		t.Fatal(err)
	}

	type notification struct {
		count        int
		read         bool
		lastOccurred time.Time
	}
	mirrored := func(alertID uuid.UUID) (notification, bool) {
		t.Helper()
		var item notification
		rows, err := pool.Query(ctx, `
SELECT occurrence_count, read_at IS NOT NULL, last_occurred_at
FROM notifications
WHERE source_alert_id = $1 AND user_id = $2 AND kind = 'agent_availability_failed'`, alertID, ownerID)
		if err != nil {
			t.Fatalf("read mirrored notification: %v", err)
		}
		defer rows.Close()
		found := 0
		for rows.Next() {
			found++
			if err := rows.Scan(&item.count, &item.read, &item.lastOccurred); err != nil {
				t.Fatal(err)
			}
		}
		if found > 1 {
			t.Fatalf("alert %s has %d notifications", alertID, found)
		}
		return item, found == 1
	}
	write := func(failures int32) AgentAvailabilityAlert {
		t.Helper()
		var alert AgentAvailabilityAlert
		if err := scanAgentAvailabilityAlert(pool.QueryRow(ctx, baselineUpsertAgentAvailabilityAlert,
			agentID, ownerID, "availability_failed", "warning", "degraded", failures,
			"baseline title", "baseline message", (*string)(nil), []string{}), &alert); err != nil {
			t.Fatalf("baseline upsert: %v", err)
		}
		return alert
	}
	markRead := func(alertID uuid.UUID) AgentAvailabilityAlert {
		t.Helper()
		var alert AgentAvailabilityAlert
		if err := scanAgentAvailabilityAlert(pool.QueryRow(ctx, baselineMarkAgentAvailabilityAlertRead, alertID, ownerID), &alert); err != nil {
			t.Fatalf("baseline mark read: %v", err)
		}
		return alert
	}

	first := write(1)
	created, ok := mirrored(first.ID)
	if !ok || created.count != 1 || created.read {
		t.Fatalf("a new alert must have one unread notification: %+v found=%t", created, ok)
	}
	time.Sleep(15 * time.Millisecond)
	if again := write(2); again.ID != first.ID {
		t.Fatalf("an unread alert must keep its id")
	}
	recurred, _ := mirrored(first.ID)
	if recurred.count != 2 || !recurred.lastOccurred.After(created.lastOccurred) {
		t.Fatalf("a recurrence must add one occurrence and refresh last-occurred: %+v", recurred)
	}

	time.Sleep(15 * time.Millisecond)
	read := markRead(first.ID)
	if read.ReadAt == nil {
		t.Fatal("baseline mark read did not set read_at")
	}
	afterRead, _ := mirrored(first.ID)
	if !afterRead.read || afterRead.count != 2 || !afterRead.lastOccurred.Equal(recurred.lastOccurred) {
		t.Fatalf("mark read must only mark the notification read: %+v", afterRead)
	}
	time.Sleep(15 * time.Millisecond)
	repeated := markRead(first.ID)
	if !repeated.UpdatedAt.After(read.UpdatedAt) || !repeated.ReadAt.Equal(*read.ReadAt) {
		t.Fatalf("the baseline statement bumps updated_at and keeps read_at on a repeated call")
	}
	afterRepeat, _ := mirrored(first.ID)
	if afterRepeat != afterRead {
		t.Fatalf("a repeated mark read changed the notification: %+v -> %+v", afterRead, afterRepeat)
	}

	second := write(3)
	if second.ID == first.ID {
		t.Fatal("a read alert must be followed by a new alert")
	}
	next, ok := mirrored(second.ID)
	if !ok || next.count != 1 || next.read {
		t.Fatalf("the alert after a read must have its own unread notification: %+v found=%t", next, ok)
	}

	rows, err := pool.Query(ctx, baselineListAgentAvailabilityAlertsByCreator, ownerID, int32(50))
	if err != nil {
		t.Fatalf("baseline list: %v", err)
	}
	listed := 0
	for rows.Next() {
		var row ListAgentAvailabilityAlertsByCreatorRow
		if err := rows.Scan(
			&row.ID, &row.AgentID, &row.AgentSlug, &row.AgentName, &row.CreatorID, &row.AlertType,
			&row.Severity, &row.AvailabilityStatus, &row.ConsecutiveFailures, &row.Title, &row.Message,
			&row.LastError, &row.RepairHints, &row.ReadAt, &row.CreatedAt, &row.UpdatedAt,
		); err != nil {
			rows.Close()
			t.Fatalf("baseline list scan: %v", err)
		}
		listed++
	}
	rows.Close()
	if err := rows.Err(); err != nil || listed != 2 {
		t.Fatalf("baseline list returned %d alerts: %v", listed, err)
	}
	var unread int32
	if err := pool.QueryRow(ctx, baselineCountUnreadAgentAvailabilityAlertsByCreator, ownerID).Scan(&unread); err != nil || unread != 1 {
		t.Fatalf("baseline unread count = %d, %v", unread, err)
	}
}
