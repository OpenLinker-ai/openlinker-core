package main

import (
	"bytes"
	"context"
	"errors"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	migratecmd "github.com/golang-migrate/migrate/v4"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/OpenLinker-ai/openlinker-core/pkg/migrationinit"
)

const migrateHelperEnv = "OPENLINKER_MIGRATE_HELPER_ARGS"

func TestMigrateCommandHelperProcess(t *testing.T) {
	args := os.Getenv(migrateHelperEnv)
	if args == "" {
		return
	}
	runMigrate(strings.Fields(args))
	os.Exit(0)
}

func runMigrateCommandProcess(t *testing.T, databaseURL string, args ...string) (string, string, int) {
	t.Helper()
	migrations, err := filepath.Abs(filepath.Join("..", "..", "migrations"))
	if err != nil {
		t.Fatal(err)
	}
	return runMigrateCommandIn(t, databaseURL, migrations, args...)
}

func runMigrateCommandIn(t *testing.T, databaseURL, migrations string, args ...string) (string, string, int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMigrateCommandHelperProcess$")
	command.Env = append(os.Environ(),
		migrateHelperEnv+"="+strings.Join(args, " "),
		"DATABASE_URL="+databaseURL,
		"MIGRATIONS_DIR="+migrations,
	)
	var stdout, stderr bytes.Buffer
	command.Stdout, command.Stderr = &stdout, &stderr
	err := command.Run()
	code := 0
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		code = exit.ExitCode()
	} else if err != nil {
		t.Fatalf("run migrate %v: %v", args, err)
	}
	return stdout.String(), stderr.String(), code
}

func newMigrateCommandDatabase(t *testing.T) (string, *pgx.Conn, string) {
	t.Helper()
	base := os.Getenv("TEST_DATABASE_URL")
	if base == "" {
		t.Skip("TEST_DATABASE_URL is required")
	}
	parsed, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	name := "openlinker_migrate_command_" + strings.ReplaceAll(uuid.NewString(), "-", "")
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
	conn, err := pgx.Connect(context.Background(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return databaseURL, conn, name
}

func migrateCommandDatabaseTo(t *testing.T, databaseURL string, version uint) {
	t.Helper()
	migrations, err := filepath.Abs(filepath.Join("..", "..", "migrations"))
	if err != nil {
		t.Fatal(err)
	}
	migrator, err := migratecmd.New("file://"+migrations, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	if err := migrator.Migrate(version); err != nil {
		_, _ = migrator.Close()
		t.Fatal(err)
	}
	if sourceErr, databaseErr := migrator.Close(); sourceErr != nil || databaseErr != nil {
		t.Fatalf("close migrator source=%v database=%v", sourceErr, databaseErr)
	}
}

func seedMigrateCommandAlerts(t *testing.T, conn *pgx.Conn) {
	t.Helper()
	ctx := context.Background()
	ownerID, agentID := uuid.New(), uuid.New()
	if _, err := conn.Exec(ctx, `INSERT INTO users(id,email,password_hash,display_name,is_creator) VALUES($1,$2,'synthetic','Alert owner',TRUE)`,
		ownerID, ownerID.String()+"@example.invalid"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `INSERT INTO agents(id,creator_id,slug,name,description,endpoint_url,price_per_call_cents)
VALUES($1,$2,$3,'Alert agent','fixture','https://example.invalid/agent',0)`, agentID, ownerID, "alert-"+agentID.String()[:8]); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `
INSERT INTO agent_availability_alerts (agent_id, creator_id, alert_type, severity, availability_status, consecutive_failures, title, message, read_at)
SELECT $1, $2, 'availability_failed', 'warning', 'degraded', 1, 'history', 'history', NOW()
FROM generate_series(1, 4)`, agentID, ownerID); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `
INSERT INTO agent_availability_alerts (agent_id, creator_id, alert_type, severity, availability_status, consecutive_failures, title, message)
VALUES ($1, $2, 'availability_failed', 'critical', 'unreachable', 3, 'open', 'open')`, agentID, ownerID); err != nil {
		t.Fatal(err)
	}
}

func countMirroredAlerts(t *testing.T, conn *pgx.Conn) (alerts, mirrored int) {
	t.Helper()
	if err := conn.QueryRow(context.Background(), `
SELECT (SELECT count(*) FROM agent_availability_alerts),
       (SELECT count(*) FROM notifications WHERE source_alert_id IS NOT NULL)`).Scan(&alerts, &mirrored); err != nil {
		t.Fatal(err)
	}
	return alerts, mirrored
}

func TestMigrateUpCompletesTheAlertMirrorOnEveryInvocation(t *testing.T) {
	databaseURL, conn, _ := newMigrateCommandDatabase(t)
	migrateCommandDatabaseTo(t, databaseURL, 108)
	seedMigrateCommandAlerts(t, conn)

	stdout, stderr, code := runMigrateCommandProcess(t, databaseURL, "up")
	if code != 0 || !strings.Contains(stdout, "migrate up: ok") {
		t.Fatalf("migrate up from 108: code=%d stdout=%s stderr=%s", code, stdout, stderr)
	}
	if alerts, mirrored := countMirroredAlerts(t, conn); alerts != 5 || mirrored != 5 {
		t.Fatalf("after the upgrade %d of %d alerts are mirrored", mirrored, alerts)
	}
	snapshot, err := migrationinit.Inspect(context.Background(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	if current, err := snapshot.ValidateCoreUp(); err != nil || !current {
		t.Fatalf("schema after the upgrade: current=%t err=%v", current, err)
	}

	if _, err := conn.Exec(context.Background(), `
DELETE FROM notifications WHERE id IN (SELECT id FROM notifications WHERE source_alert_id IS NOT NULL ORDER BY id LIMIT 3)`); err != nil {
		t.Fatal(err)
	}
	stdout, stderr, code = runMigrateCommandProcess(t, databaseURL, "check")
	if code != 0 || !strings.Contains(stdout, "state=current") {
		t.Fatalf("migrate check with an incomplete mirror: code=%d stdout=%s stderr=%s", code, stdout, stderr)
	}
	if _, mirrored := countMirroredAlerts(t, conn); mirrored != 2 {
		t.Fatalf("migrate check must not write: %d alerts mirrored, want 2", mirrored)
	}

	stdout, stderr, code = runMigrateCommandProcess(t, databaseURL, "up")
	if code != 0 || !strings.Contains(stdout, "migrate up: ok") {
		t.Fatalf("migrate up on a current schema: code=%d stdout=%s stderr=%s", code, stdout, stderr)
	}
	if alerts, mirrored := countMirroredAlerts(t, conn); alerts != 5 || mirrored != 5 {
		t.Fatalf("a repeated migrate up must finish the mirror: %d of %d", mirrored, alerts)
	}
	stdout, stderr, code = runMigrateCommandProcess(t, databaseURL, "up")
	if code != 0 || !strings.Contains(stdout, "migrate up: ok") {
		t.Fatalf("migrate up with a complete mirror: code=%d stdout=%s stderr=%s", code, stdout, stderr)
	}
	if _, mirrored := countMirroredAlerts(t, conn); mirrored != 5 {
		t.Fatalf("a no-op run changed the mirror: %d", mirrored)
	}
}

func TestMigrateUpFailsWhenTheAlertMirrorCannotBeCompleted(t *testing.T) {
	databaseURL, conn, name := newMigrateCommandDatabase(t)
	migrateCommandDatabaseTo(t, databaseURL, uint(migrationinit.CoreVersion))
	seedMigrateCommandAlerts(t, conn)
	ctx := context.Background()
	role := "mirror_reader_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:16]
	for _, statement := range []string{
		"CREATE ROLE " + role + " LOGIN PASSWORD 'reader'",
		"GRANT CONNECT ON DATABASE " + pgx.Identifier{name}.Sanitize() + " TO " + role,
		"GRANT USAGE ON SCHEMA public TO " + role,
		"GRANT SELECT ON ALL TABLES IN SCHEMA public TO " + role,
		`DELETE FROM notifications WHERE source_alert_id IS NOT NULL`,
	} {
		if _, err := conn.Exec(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	t.Cleanup(func() {
		for _, statement := range []string{
			"REVOKE ALL ON ALL TABLES IN SCHEMA public FROM " + role,
			"REVOKE ALL ON SCHEMA public FROM " + role,
			"REVOKE ALL ON DATABASE " + pgx.Identifier{name}.Sanitize() + " FROM " + role,
			"DROP ROLE " + role,
		} {
			if _, err := conn.Exec(context.Background(), statement); err != nil {
				t.Errorf("%s: %v", statement, err)
			}
		}
	})
	readerURL, err := url.Parse(databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	readerURL.User = url.UserPassword(role, "reader")

	stdout, stderr, code := runMigrateCommandProcess(t, readerURL.String(), "up")
	if code == 0 || strings.Contains(stdout, "migrate up: ok") {
		t.Fatalf("migrate up must fail when the mirror cannot be written: code=%d stdout=%s stderr=%s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, "alert notification mirror") {
		t.Fatalf("the failure must name the mirror step: %s", stderr)
	}
	if _, mirrored := countMirroredAlerts(t, conn); mirrored != 0 {
		t.Fatalf("a failed run wrote %d notifications", mirrored)
	}
}
