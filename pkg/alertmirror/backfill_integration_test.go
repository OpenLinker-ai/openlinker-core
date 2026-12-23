package alertmirror_test

import (
	"context"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	_ "github.com/golang-migrate/migrate/v4/source/file"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/OpenLinker-ai/openlinker-core/pkg/alertmirror"
)

func newMirrorDatabase(t *testing.T) *pgxpool.Pool {
	t.Helper()
	base := os.Getenv("TEST_DATABASE_URL")
	if base == "" {
		t.Skip("TEST_DATABASE_URL is required")
	}
	parsed, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	name := "openlinker_alert_mirror_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	adminURL := *parsed
	adminURL.Path = "/postgres"
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, adminURL.String())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		_ = admin.Close(ctx)
		t.Fatal(err)
	}
	_ = admin.Close(ctx)
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cleanupCancel()
		cleanup, err := pgx.Connect(cleanupCtx, adminURL.String())
		if err != nil {
			t.Errorf("connect to drop %s: %v", name, err)
			return
		}
		defer cleanup.Close(context.Background())
		if _, err := cleanup.Exec(cleanupCtx, "DROP DATABASE "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)"); err != nil {
			t.Errorf("drop %s: %v", name, err)
		}
	})
	parsed.Path = "/" + name
	databaseURL := parsed.String()
	migrations, err := filepath.Abs(filepath.Join("..", "..", "migrations"))
	if err != nil {
		t.Fatal(err)
	}
	migrator, err := migrate.New("file://"+migrations, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	if err := migrator.Up(); err != nil {
		_, _ = migrator.Close()
		t.Fatal(err)
	}
	if sourceErr, databaseErr := migrator.Close(); sourceErr != nil || databaseErr != nil {
		t.Fatalf("close migrator source=%v database=%v", sourceErr, databaseErr)
	}
	pool, err := pgxpool.New(context.Background(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func mustExec(t *testing.T, pool *pgxpool.Pool, statement string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), statement, args...); err != nil {
		t.Fatalf("%s: %v", strings.Join(strings.Fields(statement), " "), err)
	}
}

func mustCount(t *testing.T, pool *pgxpool.Pool, statement string, args ...any) int {
	t.Helper()
	var count int
	if err := pool.QueryRow(context.Background(), statement, args...).Scan(&count); err != nil {
		t.Fatalf("%s: %v", strings.Join(strings.Fields(statement), " "), err)
	}
	return count
}

func insertMirrorOwner(t *testing.T, pool *pgxpool.Pool) uuid.UUID {
	t.Helper()
	ownerID := uuid.New()
	mustExec(t, pool, `INSERT INTO users (id, email, password_hash, display_name, is_creator)
VALUES ($1, $2, 'synthetic', 'Mirror owner', TRUE)`, ownerID, ownerID.String()+"@example.invalid")
	return ownerID
}

func insertMirrorAgents(t *testing.T, pool *pgxpool.Pool, ownerID uuid.UUID, count int) []uuid.UUID {
	t.Helper()
	agents := make([]uuid.UUID, 0, count)
	for i := 0; i < count; i++ {
		agentID := uuid.New()
		mustExec(t, pool, `INSERT INTO agents (id, creator_id, slug, name, description, endpoint_url, price_per_call_cents)
VALUES ($1, $2, $3, 'Mirror agent', 'fixture', 'https://example.invalid/agent', 0)`,
			agentID, ownerID, "mirror-"+strings.ReplaceAll(agentID.String(), "-", "")[:20])
		agents = append(agents, agentID)
	}
	return agents
}

func insertReadAlerts(t *testing.T, pool *pgxpool.Pool, ownerID, agentID uuid.UUID, count int) {
	t.Helper()
	mustExec(t, pool, `
INSERT INTO agent_availability_alerts (
    agent_id, creator_id, alert_type, severity, availability_status, consecutive_failures,
    title, message, read_at, created_at, updated_at
)
SELECT $1, $2, 'availability_failed', 'warning', 'degraded', 1, 'history', 'history',
       TIMESTAMPTZ '2026-11-01 00:00:00+00' + (n * INTERVAL '1 minute') + INTERVAL '30 seconds',
       TIMESTAMPTZ '2026-11-01 00:00:00+00' + (n * INTERVAL '1 minute'),
       TIMESTAMPTZ '2026-11-01 00:00:00+00' + (n * INTERVAL '1 minute') + INTERVAL '45 seconds'
FROM generate_series(1, $3::int) AS n`, agentID, ownerID, count)
}

func insertUnreadAlert(t *testing.T, pool *pgxpool.Pool, ownerID, agentID uuid.UUID) uuid.UUID {
	t.Helper()
	var alertID uuid.UUID
	if err := pool.QueryRow(context.Background(), `
INSERT INTO agent_availability_alerts (agent_id, creator_id, alert_type, severity, availability_status, consecutive_failures, title, message)
VALUES ($1, $2, 'availability_failed', 'warning', 'degraded', 1, 'unread', 'unread')
RETURNING id`, agentID, ownerID).Scan(&alertID); err != nil {
		t.Fatal(err)
	}
	return alertID
}

func forgetMirror(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	mustExec(t, pool, `DELETE FROM notifications WHERE source_alert_id IS NOT NULL`)
}

func mirrorContent(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	var content *string
	if err := pool.QueryRow(context.Background(), `
SELECT string_agg(concat_ws('|', source_alert_id, user_id, kind, resource_type, resource_id, merge_key,
                            payload::text, occurrence_count, last_occurred_at,
                            coalesce(read_at::text, 'unread'), created_at), E'\n' ORDER BY source_alert_id)
FROM notifications
WHERE source_alert_id IS NOT NULL`).Scan(&content); err != nil {
		t.Fatal(err)
	}
	if content == nil {
		t.Fatal("no alert is mirrored")
	}
	return *content
}

func requireCompleteMirror(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	if missing := mustCount(t, pool, `
SELECT count(*) FROM agent_availability_alerts alert
WHERE NOT EXISTS (SELECT 1 FROM notifications mirrored WHERE mirrored.source_alert_id = alert.id)`); missing != 0 {
		t.Fatalf("%d alerts have no notification", missing)
	}
	if extra := mustCount(t, pool, `
SELECT count(*) FROM (
    SELECT source_alert_id FROM notifications WHERE source_alert_id IS NOT NULL
    GROUP BY source_alert_id HAVING count(*) > 1
) duplicated`); extra != 0 {
		t.Fatalf("%d alerts have more than one notification", extra)
	}
	if mismatched := mustCount(t, pool, `
SELECT count(*) FROM agent_availability_alerts alert
JOIN notifications mirrored ON mirrored.source_alert_id = alert.id
WHERE mirrored.read_at IS DISTINCT FROM alert.read_at
   OR mirrored.user_id <> alert.creator_id
   OR mirrored.resource_id <> alert.agent_id
   OR mirrored.kind <> 'agent_' || alert.alert_type`); mismatched != 0 {
		t.Fatalf("%d notifications disagree with their alert", mismatched)
	}
}

func TestBackfillMirrorsMissingAlertsWithTheTriggerRules(t *testing.T) {
	pool := newMirrorDatabase(t)
	ctx := context.Background()
	ownerID := insertMirrorOwner(t, pool)
	otherOwnerID := insertMirrorOwner(t, pool)
	agents := insertMirrorAgents(t, pool, ownerID, 1)
	otherAgents := insertMirrorAgents(t, pool, otherOwnerID, 1)
	created := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)
	readAt := created.Add(3 * time.Hour)
	unreadAlert, readAlert, recoveredAlert := uuid.New(), uuid.New(), uuid.New()
	insert := func(id, agentID, owner uuid.UUID, alertType string, read *time.Time, createdAt, updatedAt time.Time) {
		mustExec(t, pool, `
INSERT INTO agent_availability_alerts (
    id, agent_id, creator_id, alert_type, severity, availability_status, consecutive_failures,
    title, message, last_error, repair_hints, read_at, created_at, updated_at
) VALUES ($1,$2,$3,$4,'warning','degraded',2,'EXISTING-TITLE','EXISTING-MESSAGE','EXISTING-SENSITIVE-ERROR',ARRAY['EXISTING-HINT'],$5,$6,$7)`,
			id, agentID, owner, alertType, read, createdAt, updatedAt)
	}
	insert(readAlert, agents[0], ownerID, "availability_failed", &readAt, created, created.Add(5*time.Hour))
	insert(unreadAlert, agents[0], ownerID, "availability_failed", nil, created.Add(6*time.Hour), created.Add(7*time.Hour))
	insert(recoveredAlert, otherAgents[0], otherOwnerID, "availability_recovered", nil, created.Add(time.Hour), created.Add(time.Hour))
	writtenByTrigger := mirrorContent(t, pool)
	forgetMirror(t, pool)

	result, err := alertmirror.Backfill(ctx, pool, alertmirror.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if result.Inserted != 3 {
		t.Fatalf("inserted %d notifications, want 3", result.Inserted)
	}
	requireCompleteMirror(t, pool)
	if writtenByBackfill := mirrorContent(t, pool); writtenByBackfill != writtenByTrigger {
		t.Fatalf("the backfill must write what the trigger writes for the same alerts\ntrigger:\n%s\nbackfill:\n%s", writtenByTrigger, writtenByBackfill)
	}

	type mirrored struct {
		userID       uuid.UUID
		kind         string
		resourceType string
		mergeKey     string
		count        int
		readAt       *time.Time
		createdAt    time.Time
		lastOccurred time.Time
		payload      string
	}
	read := func(alertID uuid.UUID) mirrored {
		t.Helper()
		var item mirrored
		if err := pool.QueryRow(ctx, `
SELECT user_id, kind, resource_type, merge_key, occurrence_count, read_at, created_at, last_occurred_at, payload::text
FROM notifications WHERE source_alert_id = $1`, alertID).Scan(
			&item.userID, &item.kind, &item.resourceType, &item.mergeKey, &item.count,
			&item.readAt, &item.createdAt, &item.lastOccurred, &item.payload); err != nil {
			t.Fatalf("alert %s was not mirrored: %v", alertID, err)
		}
		return item
	}
	unread := read(unreadAlert)
	if unread.userID != ownerID || unread.kind != "agent_availability_failed" || unread.resourceType != "agent" ||
		unread.mergeKey != "alert:"+unreadAlert.String() || unread.count != 1 || unread.readAt != nil ||
		!unread.createdAt.Equal(created.Add(6*time.Hour)) || !unread.lastOccurred.Equal(created.Add(7*time.Hour)) {
		t.Fatalf("unread alert mirror = %+v", unread)
	}
	alreadyRead := read(readAlert)
	if alreadyRead.readAt == nil || !alreadyRead.readAt.Equal(readAt) || alreadyRead.count != 1 ||
		!alreadyRead.createdAt.Equal(created) || !alreadyRead.lastOccurred.Equal(created) {
		t.Fatalf("read alert mirror = %+v", alreadyRead)
	}
	recovered := read(recoveredAlert)
	if recovered.userID != otherOwnerID || recovered.kind != "agent_availability_recovered" {
		t.Fatalf("recovered alert mirror = %+v", recovered)
	}
	for _, item := range []mirrored{unread, alreadyRead, recovered} {
		if !strings.Contains(item.payload, `"consecutive_failures": 2`) || !strings.Contains(item.payload, `"severity": "warning"`) {
			t.Fatalf("payload = %s", item.payload)
		}
		for _, marker := range []string{"EXISTING-TITLE", "EXISTING-MESSAGE", "EXISTING-SENSITIVE-ERROR", "EXISTING-HINT"} {
			if strings.Contains(item.payload, marker) {
				t.Fatalf("payload carries %s: %s", marker, item.payload)
			}
		}
	}

	again, err := alertmirror.Backfill(ctx, pool, alertmirror.Options{})
	if err != nil || again.Inserted != 0 {
		t.Fatalf("a second run must be a no-op: %+v %v", again, err)
	}
	if total := mustCount(t, pool, `SELECT count(*) FROM notifications`); total != 3 {
		t.Fatalf("%d notifications after the second run, want 3", total)
	}

	mustExec(t, pool, `UPDATE agent_availability_alerts SET consecutive_failures = 3, updated_at = NOW() WHERE id = $1`, unreadAlert)
	if recurred := read(unreadAlert); recurred.count != 2 || !recurred.lastOccurred.After(unread.lastOccurred) {
		t.Fatalf("the trigger must keep maintaining a backfilled notification: %+v", recurred)
	}
}

func TestBackfillResumesAfterAnInterruption(t *testing.T) {
	pool := newMirrorDatabase(t)
	ownerID := insertMirrorOwner(t, pool)
	agents := insertMirrorAgents(t, pool, ownerID, 1)
	insertReadAlerts(t, pool, ownerID, agents[0], 23)
	forgetMirror(t, pool)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	batches := 0
	interrupted, err := alertmirror.Backfill(ctx, pool, alertmirror.Options{
		BatchSize: 5,
		Progress: func(alertmirror.Result) {
			batches++
			cancel()
		},
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("an interrupted run must report the interruption, got %+v %v", interrupted, err)
	}
	if batches != 1 || interrupted.Inserted != 5 {
		t.Fatalf("interrupted after %d batches with %+v, want one batch of 5", batches, interrupted)
	}
	if kept := mustCount(t, pool, `SELECT count(*) FROM notifications WHERE source_alert_id IS NOT NULL`); kept != 5 {
		t.Fatalf("%d notifications survived the interruption, want the 5 committed by the first batch", kept)
	}

	resumed, err := alertmirror.Backfill(context.Background(), pool, alertmirror.Options{BatchSize: 5})
	if err != nil {
		t.Fatal(err)
	}
	if resumed.Inserted != 18 {
		t.Fatalf("the resumed run inserted %d, want the remaining 18", resumed.Inserted)
	}
	requireCompleteMirror(t, pool)
}

func TestBackfillIsSafeWhenSeveralReplicasRunIt(t *testing.T) {
	pool := newMirrorDatabase(t)
	ownerID := insertMirrorOwner(t, pool)
	agents := insertMirrorAgents(t, pool, ownerID, 3)
	for _, agentID := range agents {
		insertReadAlerts(t, pool, ownerID, agentID, 100)
	}
	forgetMirror(t, pool)

	const replicas = 6
	var inserted atomic.Int64
	start := make(chan struct{})
	failures := make(chan error, replicas)
	var group sync.WaitGroup
	for i := 0; i < replicas; i++ {
		group.Add(1)
		go func() {
			defer group.Done()
			<-start
			result, err := alertmirror.Backfill(context.Background(), pool, alertmirror.Options{BatchSize: 7})
			inserted.Add(result.Inserted)
			if err != nil {
				failures <- err
			}
		}()
	}
	close(start)
	group.Wait()
	close(failures)
	for err := range failures {
		t.Fatalf("a concurrent run failed: %v", err)
	}
	if inserted.Load() != 300 {
		t.Fatalf("replicas reported %d inserts in total, want exactly 300", inserted.Load())
	}
	if total := mustCount(t, pool, `SELECT count(*) FROM notifications WHERE source_alert_id IS NOT NULL`); total != 300 {
		t.Fatalf("%d notifications, want 300", total)
	}
	requireCompleteMirror(t, pool)
}

func TestBackfillToleratesAlertWritersAndDeletes(t *testing.T) {
	pool := newMirrorDatabase(t)
	ctx := context.Background()
	ownerID := insertMirrorOwner(t, pool)
	agents := insertMirrorAgents(t, pool, ownerID, 120)
	alerts := make([]uuid.UUID, 0, len(agents))
	for _, agentID := range agents {
		insertReadAlerts(t, pool, ownerID, agentID, 3)
		alerts = append(alerts, insertUnreadAlert(t, pool, ownerID, agentID))
	}
	forgetMirror(t, pool)

	writer, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Release()
	if _, err := writer.Exec(ctx, `SET lock_timeout = '3s'`); err != nil {
		t.Fatal(err)
	}
	live, doomed := agents[:80], agents[80:]
	stop := make(chan struct{})
	writerDone := make(chan error, 1)
	var written atomic.Int64
	go func() {
		step := 0
		for {
			select {
			case <-stop:
				writerDone <- nil
				return
			default:
			}
			var err error
			switch step % 3 {
			case 0:
				_, err = writer.Exec(ctx, `
INSERT INTO agent_availability_alerts (agent_id, creator_id, alert_type, severity, availability_status, consecutive_failures, title, message)
VALUES ($1, $2, 'availability_failed', 'critical', 'unreachable', 4, 'again', 'again')
ON CONFLICT (agent_id, alert_type) WHERE read_at IS NULL DO UPDATE
SET consecutive_failures = EXCLUDED.consecutive_failures, updated_at = NOW()`, live[step%len(live)], ownerID)
			case 1:
				_, err = writer.Exec(ctx, `
UPDATE agent_availability_alerts SET read_at = COALESCE(read_at, NOW()), updated_at = NOW()
WHERE id = $1 AND creator_id = $2`, alerts[(step/3)%len(live)], ownerID)
			default:
				_, err = writer.Exec(ctx, `DELETE FROM agents WHERE id = $1`, doomed[(step/3)%len(doomed)])
			}
			if err != nil {
				writerDone <- err
				return
			}
			step++
			written.Add(1)
		}
	}()
	for deadline := time.Now().Add(10 * time.Second); written.Load() < 9; {
		if time.Now().After(deadline) {
			t.Fatal("the alert writer did not start")
		}
		time.Sleep(time.Millisecond)
	}
	writtenBefore := written.Load()

	result, backfillErr := alertmirror.Backfill(ctx, pool, alertmirror.Options{BatchSize: 3})
	writtenDuring := written.Load() - writtenBefore
	close(stop)
	if err := <-writerDone; err != nil {
		t.Fatalf("an alert writer failed while the backfill was running: %v", err)
	}
	if backfillErr != nil {
		t.Fatalf("the backfill failed while alerts were written and deleted: %+v %v", result, backfillErr)
	}
	if writtenDuring < 3 {
		t.Fatalf("only %d alert writes overlapped the backfill; the test did not exercise concurrency", writtenDuring)
	}
	if result.Batches < 20 {
		t.Fatalf("the backfill ran %d batches; the fixture is too small to overlap writers", result.Batches)
	}
	if _, err := alertmirror.Backfill(ctx, pool, alertmirror.Options{BatchSize: 50}); err != nil {
		t.Fatal(err)
	}
	requireCompleteMirror(t, pool)
	if orphaned := mustCount(t, pool, `
SELECT count(*) FROM notifications mirrored
WHERE mirrored.source_alert_id IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM agent_availability_alerts alert WHERE alert.id = mirrored.source_alert_id)`); orphaned != 0 {
		t.Fatalf("%d notifications outlived their alert", orphaned)
	}
}

func TestBackfillRejectsAnUnusableBatchSize(t *testing.T) {
	pool := newMirrorDatabase(t)
	for _, size := range []int{-1, 100001} {
		if _, err := alertmirror.Backfill(context.Background(), pool, alertmirror.Options{BatchSize: size}); err == nil {
			t.Fatalf("batch size %d must be rejected", size)
		}
	}
}
