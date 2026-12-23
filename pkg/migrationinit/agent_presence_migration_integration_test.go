package migrationinit

import (
	"context"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const agentPresencePredecessorVersion = 108

func readPublicCatalogDefinitions(t *testing.T, ctx context.Context, conn *pgx.Conn) map[string]string {
	t.Helper()
	rows, err := conn.Query(ctx, `
WITH public_tables AS (
    SELECT c.oid, c.relname
    FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p')
      AND c.relname NOT IN ('schema_migrations', 'schema_migrations_cloud')
)
SELECT 'column:' || t.relname || '/' || lpad(a.attnum::text, 5, '0'),
       concat_ws('|', a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod), a.attnotnull::text,
                 coalesce(pg_catalog.pg_get_expr(d.adbin, d.adrelid, true), ''))
FROM public_tables t
JOIN pg_catalog.pg_attribute a ON a.attrelid = t.oid
LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
WHERE a.attnum > 0 AND NOT a.attisdropped
UNION ALL
SELECT 'constraint:' || t.relname || '/' || c.conname, pg_catalog.pg_get_constraintdef(c.oid, true)
FROM public_tables t JOIN pg_catalog.pg_constraint c ON c.conrelid = t.oid
UNION ALL
SELECT 'index:' || t.relname || '/' || i.relname, pg_catalog.pg_get_indexdef(i.oid, 0, true)
FROM public_tables t
JOIN pg_catalog.pg_index x ON x.indrelid = t.oid
JOIN pg_catalog.pg_class i ON i.oid = x.indexrelid
UNION ALL
SELECT 'trigger:' || t.relname || '/' || g.tgname, pg_catalog.pg_get_triggerdef(g.oid, true)
FROM public_tables t JOIN pg_catalog.pg_trigger g ON g.tgrelid = t.oid
WHERE NOT g.tgisinternal
UNION ALL
SELECT 'function:' || p.proname || '(' || pg_catalog.pg_get_function_identity_arguments(p.oid) || ')',
       pg_catalog.pg_get_functiondef(p.oid)
FROM pg_catalog.pg_proc p
JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
WHERE n.nspname = 'public'`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	definitions := map[string]string{}
	for rows.Next() {
		var key, definition string
		if err := rows.Scan(&key, &definition); err != nil {
			t.Fatal(err)
		}
		definitions[key] = definition
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return definitions
}

func catalogObjectOwners(definitions map[string]string, kind string) []string {
	owners := map[string]bool{}
	for key := range definitions {
		if !strings.HasPrefix(key, kind+":") {
			continue
		}
		owner := strings.TrimPrefix(key, kind+":")
		if slash := strings.Index(owner, "/"); slash >= 0 {
			owner = owner[:slash]
		}
		owners[owner] = true
	}
	out := make([]string, 0, len(owners))
	for owner := range owners {
		out = append(out, owner)
	}
	sort.Strings(out)
	return out
}

func TestAgentPresenceMigrationBackfillsAlertsAndKeepsExistingObjects(t *testing.T) {
	baseURL := os.Getenv("TEST_DATABASE_URL")
	if baseURL == "" {
		t.Skip("TEST_DATABASE_URL is required")
	}
	databaseURL := createMigrationTestDatabase(t, baseURL)
	migrateTestDatabaseToVersion(t, databaseURL, agentPresencePredecessorVersion)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	predecessor, err := Inspect(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	if noop, err := predecessor.ValidateCoreUp(); err != nil || noop {
		t.Fatalf("exact 108 must be an upgradeable predecessor: noop=%t err=%v", noop, err)
	}

	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	before := readPublicCatalogDefinitions(t, ctx, conn)

	firstOwner, secondOwner := uuid.New(), uuid.New()
	firstAgent, secondAgent := uuid.New(), uuid.New()
	unreadAlert, readAlert, recoveredAlert := uuid.New(), uuid.New(), uuid.New()
	for _, owner := range []uuid.UUID{firstOwner, secondOwner} {
		if _, err := conn.Exec(ctx, `INSERT INTO users(id,email,password_hash,display_name,is_creator) VALUES($1,$2,'synthetic','Alert owner',TRUE)`,
			owner, owner.String()+"@example.invalid"); err != nil {
			t.Fatal(err)
		}
	}
	for agent, owner := range map[uuid.UUID]uuid.UUID{firstAgent: firstOwner, secondAgent: secondOwner} {
		if _, err := conn.Exec(ctx, `INSERT INTO agents(id,creator_id,slug,name,description,endpoint_url,price_per_call_cents)
VALUES($1,$2,$3,'Alert agent','fixture','https://example.invalid/agent',0)`, agent, owner, "alert-"+agent.String()[:8]); err != nil {
			t.Fatal(err)
		}
	}
	created := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)
	insertAlert := func(id, agent, owner uuid.UUID, alertType string, readAt *time.Time, createdAt, updatedAt time.Time) {
		t.Helper()
		if _, err := conn.Exec(ctx, `
INSERT INTO agent_availability_alerts (
    id, agent_id, creator_id, alert_type, severity, availability_status, consecutive_failures,
    title, message, last_error, repair_hints, read_at, created_at, updated_at
) VALUES ($1,$2,$3,$4,'warning','degraded',2,'EXISTING-TITLE','EXISTING-MESSAGE','EXISTING-SENSITIVE-ERROR',ARRAY['EXISTING-HINT'],$5,$6,$7)`,
			id, agent, owner, alertType, readAt, createdAt, updatedAt); err != nil {
			t.Fatal(err)
		}
	}
	readAt := created.Add(3 * time.Hour)
	insertAlert(readAlert, firstAgent, firstOwner, "availability_failed", &readAt, created, created.Add(5*time.Hour))
	insertAlert(unreadAlert, firstAgent, firstOwner, "availability_failed", nil, created.Add(6*time.Hour), created.Add(7*time.Hour))
	insertAlert(recoveredAlert, secondAgent, secondOwner, "availability_recovered", nil, created.Add(time.Hour), created.Add(time.Hour))

	migrateTestDatabaseToCurrent(t, databaseURL)
	if CoreVersion != 109 {
		t.Fatalf("CoreVersion = %d, want 109", CoreVersion)
	}
	snapshot, err := Inspect(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	if current, err := snapshot.ValidateCoreUp(); err != nil || !current {
		t.Fatalf("populated upgrade failed fingerprint validation: current=%v err=%v", current, err)
	}
	if snapshot.CoreShape.RuntimeSchemas != 13 || snapshot.CoreShape.CurrentRuntime != 1 {
		t.Fatalf("Runtime schema contract changed: %s current=%d", formatShape(snapshot.CoreShape), snapshot.CoreShape.CurrentRuntime)
	}
	var runtimeSchemaVersion int
	var runtimeMigration string
	if err := conn.QueryRow(ctx, `SELECT schema_version, migration_name FROM runtime_schema_contracts WHERE is_current`).Scan(&runtimeSchemaVersion, &runtimeMigration); err != nil {
		t.Fatal(err)
	}
	if runtimeSchemaVersion != 100 || runtimeMigration != "100_runtime_mtls_transition" {
		t.Fatalf("current Runtime schema contract = %d %s", runtimeSchemaVersion, runtimeMigration)
	}

	after := readPublicCatalogDefinitions(t, ctx, conn)
	for key, definition := range before {
		if after[key] != definition {
			t.Fatalf("migration 109 changed an existing object %s:\nbefore: %s\nafter:  %s", key, definition, after[key])
		}
	}
	var added []string
	for key := range after {
		if _, existed := before[key]; !existed {
			added = append(added, key)
		}
	}
	addedDefinitions := map[string]string{}
	for _, key := range added {
		addedDefinitions[key] = after[key]
	}
	if got := catalogObjectOwners(addedDefinitions, "column"); strings.Join(got, ",") != "agent_owner_settings,notifications" {
		t.Fatalf("new columns belong to %v, want only the two new tables", got)
	}
	if got := catalogObjectOwners(addedDefinitions, "constraint"); strings.Join(got, ",") != "agent_owner_settings,notifications" {
		t.Fatalf("new constraints belong to %v, want only the two new tables", got)
	}
	if got := catalogObjectOwners(addedDefinitions, "index"); strings.Join(got, ",") != "agent_owner_settings,notifications" {
		t.Fatalf("new indexes belong to %v, want only the two new tables", got)
	}
	if got := catalogObjectOwners(addedDefinitions, "trigger"); strings.Join(got, ",") != "agent_availability_alerts" {
		t.Fatalf("new triggers belong to %v, want one new trigger on agent_availability_alerts", got)
	}
	newTriggers, newFunctions := 0, 0
	for _, key := range added {
		if strings.HasPrefix(key, "trigger:") {
			newTriggers++
		}
		if strings.HasPrefix(key, "function:") {
			newFunctions++
		}
	}
	if newTriggers != 1 || newFunctions != 1 {
		t.Fatalf("migration 109 added %d triggers and %d functions, want one each: %v", newTriggers, newFunctions, added)
	}

	type backfilled struct {
		userID       uuid.UUID
		kind         string
		resourceType string
		resourceID   uuid.UUID
		count        int
		readAt       *time.Time
		createdAt    time.Time
		lastOccurred time.Time
		payload      string
	}
	read := func(alertID uuid.UUID) backfilled {
		t.Helper()
		var item backfilled
		if err := conn.QueryRow(ctx, `
SELECT user_id, kind, resource_type, resource_id, occurrence_count, read_at, created_at, last_occurred_at, payload::text
FROM notifications WHERE source_alert_id = $1`, alertID).Scan(
			&item.userID, &item.kind, &item.resourceType, &item.resourceID, &item.count,
			&item.readAt, &item.createdAt, &item.lastOccurred, &item.payload); err != nil {
			t.Fatalf("alert %s was not backfilled: %v", alertID, err)
		}
		return item
	}
	var total int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM notifications`).Scan(&total); err != nil || total != 3 {
		t.Fatalf("backfilled %d notifications, want 3: %v", total, err)
	}
	unread := read(unreadAlert)
	if unread.userID != firstOwner || unread.kind != "agent_availability_failed" || unread.resourceType != "agent" ||
		unread.resourceID != firstAgent || unread.count != 1 || unread.readAt != nil ||
		!unread.createdAt.Equal(created.Add(6*time.Hour)) || !unread.lastOccurred.Equal(created.Add(7*time.Hour)) {
		t.Fatalf("unread alert backfill = %+v", unread)
	}
	alreadyRead := read(readAlert)
	if alreadyRead.readAt == nil || !alreadyRead.readAt.Equal(readAt) || alreadyRead.count != 1 ||
		!alreadyRead.createdAt.Equal(created) || !alreadyRead.lastOccurred.Equal(created) {
		t.Fatalf("read alert backfill = %+v", alreadyRead)
	}
	recovered := read(recoveredAlert)
	if recovered.userID != secondOwner || recovered.kind != "agent_availability_recovered" || recovered.resourceID != secondAgent {
		t.Fatalf("recovered alert backfill = %+v", recovered)
	}
	for _, item := range []backfilled{unread, alreadyRead, recovered} {
		for _, marker := range []string{"EXISTING-TITLE", "EXISTING-MESSAGE", "EXISTING-SENSITIVE-ERROR", "EXISTING-HINT"} {
			if strings.Contains(item.payload, marker) {
				t.Fatalf("backfilled payload carries %s: %s", marker, item.payload)
			}
		}
	}

	if _, err := conn.Exec(ctx, `
INSERT INTO agent_availability_alerts (agent_id, creator_id, alert_type, severity, availability_status, consecutive_failures, title, message)
VALUES ($1, $2, 'availability_failed', 'critical', 'unreachable', 3, 'again', 'again')
ON CONFLICT (agent_id, alert_type) WHERE read_at IS NULL DO UPDATE
SET consecutive_failures = EXCLUDED.consecutive_failures, updated_at = NOW()`, firstAgent, firstOwner); err != nil {
		t.Fatal(err)
	}
	if again := read(unreadAlert); again.count != 2 || !again.lastOccurred.After(unread.lastOccurred) {
		t.Fatalf("a backfilled alert that recurs must update its notification: %+v", again)
	}
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM notifications`).Scan(&total); err != nil || total != 3 {
		t.Fatalf("recurrence created a duplicate: %d %v", total, err)
	}
}

func TestAgentPresenceMigrationRollbackAndReapply(t *testing.T) {
	base := os.Getenv("TEST_DATABASE_URL")
	if base == "" {
		t.Skip("TEST_DATABASE_URL is required")
	}
	databaseURL := createMigrationTestDatabase(t, base)
	migrateTestDatabaseToCurrent(t, databaseURL)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	snapshot, err := Inspect(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	if noop, err := snapshot.ValidateCoreUp(); err != nil || !noop {
		t.Fatalf("fresh 109 preflight: noop=%t err=%v", noop, err)
	}

	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	ownerID, agentID := uuid.New(), uuid.New()
	if _, err := conn.Exec(ctx, `INSERT INTO users(id,email,password_hash,display_name,is_creator) VALUES($1,$2,'synthetic','Rollback owner',TRUE)`,
		ownerID, ownerID.String()+"@example.invalid"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `INSERT INTO agents(id,creator_id,slug,name,description,endpoint_url,price_per_call_cents)
VALUES($1,$2,$3,'Rollback agent','fixture','https://example.invalid/agent',0)`, agentID, ownerID, "rollback-"+agentID.String()[:8]); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `
INSERT INTO agent_availability_alerts (agent_id, creator_id, alert_type, severity, availability_status, title, message)
VALUES ($1, $2, 'availability_failed', 'warning', 'degraded', 'alert', 'alert')`, agentID, ownerID); err != nil {
		t.Fatal(err)
	}
	down, err := os.ReadFile("../../migrations/109_agent_presence_notifications.down.sql")
	if err != nil {
		t.Fatal(err)
	}

	if _, err := conn.Exec(ctx, `INSERT INTO agent_owner_settings (agent_id, offline_wait_seconds) VALUES ($1, 900)`, agentID); err != nil {
		t.Fatal(err)
	}
	refused := func(reason string) {
		t.Helper()
		if _, err := conn.Exec(ctx, string(down)); err == nil || !strings.Contains(err.Error(), reason) {
			t.Fatalf("down migration must refuse because %s: %v", reason, err)
		}
		if _, err := conn.Exec(ctx, `ROLLBACK`); err != nil {
			t.Fatal(err)
		}
	}
	refused("owner settings exist")
	if _, err := conn.Exec(ctx, `DELETE FROM agent_owner_settings`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `
INSERT INTO notifications (user_id, kind, resource_type, resource_id, merge_key, payload)
VALUES ($1, 'agent_run_waiting', 'agent', $2::uuid, 'agent:' || $3::text || ':offline', '{"waiting_reason":"offline"}'::jsonb)`, ownerID, agentID, agentID.String()); err != nil {
		t.Fatal(err)
	}
	refused("notifications exist")
	if _, err := conn.Exec(ctx, `DELETE FROM notifications WHERE source_alert_id IS NULL`); err != nil {
		t.Fatal(err)
	}

	if _, err := conn.Exec(ctx, string(down)); err != nil {
		t.Fatalf("down migration with only alert-derived notifications: %v", err)
	}
	if _, err := conn.Exec(ctx, `UPDATE schema_migrations SET version=108,dirty=false`); err != nil {
		t.Fatal(err)
	}
	snapshot, err = Inspect(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	if noop, err := snapshot.ValidateCoreUp(); err != nil || noop {
		t.Fatalf("rollback must restore the exact 108 fingerprint: noop=%t err=%v", noop, err)
	}
	var alerts int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM agent_availability_alerts`).Scan(&alerts); err != nil || alerts != 1 {
		t.Fatalf("rollback must keep alerts: %d %v", alerts, err)
	}

	migrateTestDatabaseToCurrent(t, databaseURL)
	snapshot, err = Inspect(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	if noop, err := snapshot.ValidateCoreUp(); err != nil || !noop {
		t.Fatalf("reapply preflight: noop=%t err=%v", noop, err)
	}
	var mirrored int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM notifications WHERE source_alert_id IS NOT NULL`).Scan(&mirrored); err != nil || mirrored != 1 {
		t.Fatalf("reapply must backfill the alert exactly once: %d %v", mirrored, err)
	}
}
