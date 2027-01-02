package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/OpenLinker-ai/openlinker-core/pkg/migrationinit"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func assertCoreMigrationCommand(t *testing.T, url, command, want string, success bool) {
	t.Helper()
	out, stderr, exit := runMigrateCommandProcess(t, url, command)
	t.Logf("migrate %s exit=%d expected=%q", command, exit, want)
	if (exit == 0) != success || !strings.Contains(out+stderr, want) || (!success && strings.Contains(out, "migrate up: ok")) {
		t.Fatalf("migrate %s exit=%d stdout=%s stderr=%s, expected success=%t with %q", command, exit, out, stderr, success, want)
	}
}

func migrationProbeRow(t *testing.T, conn *pgx.Conn, query string) string {
	t.Helper()
	var value string
	if err := conn.QueryRow(t.Context(), query).Scan(&value); err != nil {
		t.Fatal(err)
	}
	return value
}

func seedPreCollaborationRecords(t *testing.T, conn *pgx.Conn) {
	t.Helper()
	seedMigrateCommandAlerts(t, conn)
	_, err := conn.Exec(t.Context(), `
        INSERT INTO user_tokens (user_id,name,prefix,token_hash) SELECT id,'migration','ol_user_abcd','synthetic' FROM users;
        INSERT INTO user_token_core_grants (token_id,permission,resource_type) SELECT id,'agents:read','agent' FROM user_tokens;
        INSERT INTO runs (user_id,agent_id,input,cost_cents,platform_fee_cents,creator_revenue_cents,
                          connection_mode_snapshot,endpoint_idempotency_snapshot,idempotency_key_hash,
                          idempotency_fingerprint,dispatch_deadline_at,run_deadline_at)
        SELECT creator_id,id,'{}',0,0,0,'direct_http',false,decode(repeat('01',32),'hex'),decode(repeat('02',32),'hex'),
               now()+interval '1 hour', now()+interval '2 hours' FROM agents;
        INSERT INTO runtime_signal_outbox(event_type,agent_id,run_id) SELECT 'run.pending',agent_id,id FROM runs;
        INSERT INTO agent_owner_settings(agent_id,offline_wait_seconds) SELECT id,810 FROM agents;
        INSERT INTO users(email,password_hash,display_name,disabled_at)
        SELECT 'migration-'||i||'@example.invalid','synthetic','migration',CASE WHEN i%2=0 THEN now() END FROM generate_series(1,1001) i;`)
	if err != nil {
		t.Fatal(err)
	}
}

const migrationPreservedRows = `
    SELECT jsonb_build_array(
        (SELECT jsonb_agg(u ORDER BY u.id) FROM users u),
        (SELECT jsonb_agg(g ORDER BY g.id) FROM user_token_core_grants g),
        (SELECT jsonb_agg(u ORDER BY u.id) FROM user_tokens u),
        (SELECT jsonb_agg(a ORDER BY a.id) FROM agents a),
        (SELECT jsonb_agg(r ORDER BY r.id) FROM runs r),
        (SELECT jsonb_agg(q ORDER BY q.id) FROM runtime_signal_outbox q),
        (SELECT jsonb_agg(n ORDER BY n.id) FROM notifications n),
        (SELECT jsonb_agg(jsonb_build_array(agent_id,offline_wait_seconds,created_at,updated_at) ORDER BY agent_id) FROM agent_owner_settings),
        (SELECT jsonb_agg(i) FROM core_instance_identity i)
    )::text`

func TestCollaborationMigrationCommands(t *testing.T) {
	if migrationinit.CoreVersion < 111 {
		t.Fatalf("collaboration migration chain missing from version %d", migrationinit.CoreVersion)
	}
	versions := []int64{0}
	for version := int64(109); version < migrationinit.CoreVersion; version++ {
		versions = append(versions, version)
	}
	for _, version := range versions {
		t.Run(fmt.Sprintf("from-%d", version), func(t *testing.T) {
			databaseURL, conn, _ := newMigrateCommandDatabase(t)
			state := "fresh"
			preserved := ""
			if version != 0 {
				migrateCommandDatabaseTo(t, databaseURL, uint(version))
				seedPreCollaborationRecords(t, conn)
				preserved = migrationProbeRow(t, conn, migrationPreservedRows)
				state = "upgradeable"
			}
			assertCoreMigrationCommand(t, databaseURL, "check", "state="+state, true)
			assertCoreMigrationCommand(t, databaseURL, "up", "migrate up: ok", true)
			assertCoreMigrationCommand(t, databaseURL, "check", "state=current", true)
			snapshot, err := migrationinit.Inspect(t.Context(), databaseURL)
			if err != nil {
				t.Fatal(err)
			}
			if snapshot.Core.Version != migrationinit.CoreVersion || snapshot.Core.Dirty || snapshot.InvalidCoreIndexes != 0 {
				t.Fatalf("bad final state %+v", snapshot)
			}
			verify, err := os.ReadFile(filepath.Join("..", "..", "migrations", "086_current_schema_init_verify.sql"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := conn.Exec(t.Context(), string(verify)); err != nil {
				t.Fatal(err)
			}
			if version != 0 && migrationProbeRow(t, conn, migrationPreservedRows) != preserved {
				t.Fatal("upgrade changed persisted identity, grants, runs, signals or alerts")
			}
			checks := []string{
				"SELECT count(*)::text FROM work_mode WHERE singleton AND mode='off' AND ready AND NOT sources_enabled AND NOT p1_sources_enabled AND NOT notices_enabled",
				"SELECT count(*)::text FROM users u LEFT JOIN work_accounts a ON a.user_id=u.id WHERE a.user_id IS NULL OR a.eligible IS DISTINCT FROM (u.disabled_at IS NULL AND u.deleted_at IS NULL)",
				"SELECT count(*)::text FROM run_authorization_basis",
				"SELECT count(*)::text FROM work_items",
				"SELECT count(*)::text FROM work_sources",
			}
			for index, query := range checks {
				expected := []string{"1", "0", "0", "0", "0"}[index]
				if got := migrationProbeRow(t, conn, query); got != expected {
					t.Fatalf("query %s got %s, expected %s", query, got, expected)
				}
			}
			rows := `SELECT jsonb_build_array(
                (SELECT jsonb_agg(a ORDER BY user_id) FROM work_accounts a),
                (SELECT jsonb_agg(m) FROM work_mode m),
                (SELECT jsonb_agg(c ORDER BY schema_version) FROM runtime_schema_contracts c))::text`
			before := migrationProbeRow(t, conn, rows)
			assertCoreMigrationCommand(t, databaseURL, "up", "migrate up: ok", true)
			if migrationProbeRow(t, conn, rows) != before || (version != 0 && migrationProbeRow(t, conn, migrationPreservedRows) != preserved) {
				t.Fatal("second migration changed durable records")
			}
			after, err := migrationinit.Inspect(t.Context(), databaseURL)
			if err != nil || after != snapshot {
				t.Fatalf("second migration changed catalog %+v %v", after, err)
			}
		})
	}
}

func TestCollaborationMigrationRejectsCorruptDatabaseBeforeWriting(t *testing.T) {
	type corruption struct{ name, sql, want string }
	tests := []corruption{
		{"dirty", "UPDATE schema_migrations SET dirty=true", "dirty"},
		{"unknown", "UPDATE schema_migrations SET version=900", "unsupported"},
		{"catalog", "ALTER TABLE notifications ALTER COLUMN occurrence_count SET DEFAULT 2", "fingerprint mismatch"},
		{"constraint", "ALTER TABLE users DROP CONSTRAINT users_token_version_nonnegative", "fingerprint mismatch"},
		{"unfinished-index", "CREATE UNIQUE INDEX CONCURRENTLY unfinished_index ON public.skills ((1))", "invalid indexes"},
		{"disabled-guard", "ALTER TABLE agent_availability_alerts DISABLE TRIGGER agent_availability_alerts_mirror_notification", "trigger"},
		{"wrong-runtime-seed", "UPDATE runtime_schema_contracts SET migration_name='wrong' WHERE is_current", "fingerprint mismatch"},
		{"wrong-historical-seed", "UPDATE runtime_schema_contracts SET migration_name='wrong' WHERE schema_version=99", "fingerprint mismatch"},
		{"unknown-owner", "CREATE TABLE unexpected_relation(id integer)", "ownership mismatch"},
		{"absent-cloud", "CREATE TABLE schema_migrations_cloud(version bigint,dirty boolean); INSERT INTO schema_migrations_cloud VALUES(56,false)", "partial or legacy Cloud"},
		{"partial-cloud", "CREATE TABLE schema_migrations_cloud(version bigint,dirty boolean); INSERT INTO schema_migrations_cloud VALUES(55,false); CREATE TABLE wallets(id integer)", "partial or legacy Cloud"},
		{"obsolete-cloud", "CREATE TABLE schema_migrations_cloud(version bigint,dirty boolean); INSERT INTO schema_migrations_cloud VALUES(55,false); CREATE TABLE user_token_credentials(id integer)", "partial or legacy Cloud"},
	}
	for _, version := range []int64{109, migrationinit.CoreVersion} {
		versionTests := tests
		if version >= 111 {
			versionTests = append(versionTests, corruption{"missing-mode", "DELETE FROM work_mode", "fingerprint mismatch"})
		}
		if version >= 116 {
			versionTests = append(versionTests,
				corruption{"missing-file-limits", "DELETE FROM work_file_limits", "fingerprint mismatch"},
				corruption{"file-storage", "ALTER TABLE work_file_chunks ALTER COLUMN content SET STORAGE EXTENDED", "fingerprint mismatch"})
		}
		if version >= 118 {
			versionTests = append(versionTests,
				corruption{"missing-inbox-state", "DELETE FROM work_inbox_state", "fingerprint mismatch"},
				corruption{"missing-wait-metrics", "DROP TABLE work_metric_waits", "fingerprint mismatch"},
				corruption{"metric-pilot-generation", "ALTER TABLE work_inbox_state ALTER COLUMN pilot_generation SET DEFAULT 2", "fingerprint mismatch"},
				corruption{"disabled-metric-cleanup", "ALTER TABLE work_items DISABLE TRIGGER work_metric_clear", "trigger"})
		}
		for _, tt := range versionTests {
			t.Run(fmt.Sprintf("%d-%s", version, tt.name), func(t *testing.T) {
				databaseURL, conn, _ := newMigrateCommandDatabase(t)
				migrateCommandDatabaseTo(t, databaseURL, uint(version))
				_, err := conn.Exec(t.Context(), tt.sql)
				if tt.name == "unfinished-index" {
					var postgresErr *pgconn.PgError
					if !errors.As(err, &postgresErr) || postgresErr.Code != "23505" {
						t.Fatalf("expected interrupted concurrent index, got %v", err)
					}
				} else if err != nil {
					t.Fatal(err)
				}
				before, err := migrationinit.Inspect(t.Context(), databaseURL)
				if err != nil {
					t.Fatal(err)
				}
				for _, command := range []string{"check", "up"} {
					assertCoreMigrationCommand(t, databaseURL, command, tt.want, false)
					after, err := migrationinit.Inspect(t.Context(), databaseURL)
					if err != nil || before != after {
						t.Fatalf("failed command mutated state %+v %v", after, err)
					}
				}
			})
		}
	}
}

func TestCollaborationMissingMigrationFailsBeforeInitializing(t *testing.T) {
	databaseURL, conn, _ := newMigrateCommandDatabase(t)
	dir := t.TempDir()
	migrations, err := filepath.Glob("../../migrations/*.up.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, migration := range migrations {
		if strings.HasPrefix(filepath.Base(migration), "109_") {
			continue
		}
		contents, err := os.ReadFile(migration)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, filepath.Base(migration)), contents, 0600); err != nil {
			t.Fatal(err)
		}
	}
	stdout, stderr, code := runMigrateCommandIn(t, databaseURL, dir, "up")
	if code == 0 || !strings.Contains(stderr, "109") {
		t.Fatalf("missing 109 accepted or misdiagnosed: exit=%d stdout=%s stderr=%s", code, stdout, stderr)
	}
	if got := migrationProbeRow(t, conn, `SELECT count(*)::text FROM pg_catalog.pg_tables WHERE schemaname='public'`); got != "0" {
		t.Fatalf("migrator created %s tables before checking the source", got)
	}
}

func TestCollaborationMigrationRejectsStandaloneFunctions(t *testing.T) {
	for _, sql := range []string{
		"CREATE FUNCTION public.unowned() RETURNS integer LANGUAGE sql AS 'SELECT 1'",
		"CREATE FUNCTION public.service_listings_guard_slug() RETURNS integer LANGUAGE sql AS 'SELECT 1'",
	} {
		databaseURL, conn, _ := newMigrateCommandDatabase(t)
		if _, err := conn.Exec(t.Context(), sql); err != nil {
			t.Fatal(err)
		}
		for _, command := range []string{"check", "up"} {
			assertCoreMigrationCommand(t, databaseURL, command, "empty database", false)
			if got := migrationProbeRow(t, conn, `SELECT count(*)::text FROM pg_catalog.pg_tables WHERE schemaname='public'`); got != "0" {
				t.Fatalf("created %s tables", got)
			}
		}
	}
}

func TestCollaborationMigrationRecoversInterruptedBackfill(t *testing.T) {
	databaseURL, conn, _ := newMigrateCommandDatabase(t)
	migrateCommandDatabaseTo(t, databaseURL, 109)
	if _, err := conn.Exec(t.Context(), `
        INSERT INTO users(id,email,password_hash,display_name)
        SELECT lpad(i::text,32,'0')::uuid, 'partial-'||i||'@example.invalid', 'fixture', 'Before'
        FROM generate_series(1,1002) i
    `); err != nil {
		t.Fatal(err)
	}
	migrateCommandDatabaseTo(t, databaseURL, uint(migrationinit.CoreVersion))
	if _, err := conn.Exec(t.Context(), `
        INSERT INTO work_accounts(user_id,eligible) SELECT id,true FROM users ORDER BY id LIMIT 500;
        UPDATE users SET disabled_at=now() WHERE email='partial-2@example.invalid';
        UPDATE users SET disabled_at=NULL WHERE email='partial-2@example.invalid';
        UPDATE users SET display_name='Updated' WHERE email='partial-1002@example.invalid';
        DELETE FROM users WHERE email IN ('partial-1@example.invalid','partial-1001@example.invalid')
    `); err != nil {
		t.Fatal(err)
	}
	saved := `SELECT jsonb_agg(a ORDER BY user_id)::text FROM work_accounts a
             WHERE user_id<=lpad('500',32,'0')::uuid OR user_id>=lpad('1001',32,'0')::uuid`
	partial := migrationProbeRow(t, conn, saved)
	if got := migrationProbeRow(t, conn, "SELECT count(*)::text FROM work_accounts"); got != "502" {
		t.Fatalf("partial account set: %s", got)
	}
	if got := migrationProbeRow(t, conn, "SELECT ready::text FROM work_mode WHERE singleton"); got != "false" {
		t.Fatal("incomplete backfill claimed readiness")
	}
	assertCoreMigrationCommand(t, databaseURL, "check", "state=current", true)
	if migrationProbeRow(t, conn, saved) != partial {
		t.Fatal("read-only check changed the partial account set")
	}
	t.Run("resume", func(t *testing.T) {
		for i := range 2 {
			t.Run(fmt.Sprintf("writer-%d", i), func(t *testing.T) {
				t.Parallel()
				assertCoreMigrationCommand(t, databaseURL, "up", "migrate up: ok", true)
			})
		}
	})
	if migrationProbeRow(t, conn, saved) != partial {
		t.Fatal("resuming changed existing epochs, account updates, or deletion tombstones")
	}
	if got := migrationProbeRow(t, conn, `
        SELECT (m.ready AND m.mode='off' AND (SELECT count(*) FROM work_accounts)=1002
          AND (SELECT count(*) FROM work_accounts WHERE erased AND NOT eligible)=2
          AND (SELECT count(*) FROM work_accounts WHERE eligible)=1000
          AND EXISTS(SELECT 1 FROM work_accounts WHERE user_id=lpad('2',32,'0')::uuid AND epoch=2 AND eligible))::text
        FROM work_mode m WHERE singleton
    `); got != "true" {
		t.Fatal("account backfill exposed stale authority or an incomplete account set")
	}
}

func TestCollaborationMigrationReconciliationFailureKeepsModeClosed(t *testing.T) {
	databaseURL, conn, _ := newMigrateCommandDatabase(t)
	migrateCommandDatabaseTo(t, databaseURL, uint(migrationinit.CoreVersion))
	if _, err := conn.Exec(t.Context(), `INSERT INTO work_accounts(user_id,eligible) VALUES('11c8e814-89da-4a7f-9cea-c3ac43e5c712',true)`); err != nil {
		t.Fatal(err)
	}
	assertCoreMigrationCommand(t, databaseURL, "up", "work account reconciliation failed", false)
	if got := migrationProbeRow(t, conn, "SELECT (NOT ready AND mode='off')::text FROM work_mode WHERE singleton"); got != "true" {
		t.Fatal("an orphan account was marked ready")
	}
	if _, err := conn.Exec(t.Context(), `DELETE FROM work_accounts WHERE user_id='11c8e814-89da-4a7f-9cea-c3ac43e5c712'`); err != nil {
		t.Fatal(err)
	}
	assertCoreMigrationCommand(t, databaseURL, "up", "migrate up: ok", true)
	if got := migrationProbeRow(t, conn, "SELECT (ready AND mode='off')::text FROM work_mode WHERE singleton"); got != "true" {
		t.Fatal("repaired backfill did not reconcile")
	}
}
