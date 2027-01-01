package migrationinit

import (
	"context"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	_ "github.com/golang-migrate/migrate/v4/source/file"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Prove every supported predecessor against its own immutable fingerprint,
// then run the production migrator and verify the current PostgreSQL catalog.
func TestBrowserObservationMigrationConvergesFromFreshReviewedBridgeAndVersion91(t *testing.T) {
	baseURL := os.Getenv("TEST_DATABASE_URL")
	if baseURL == "" {
		t.Skip("TEST_DATABASE_URL is required")
	}
	for _, mode := range []string{"fresh", "version-86", "version-88", "version-91", "version-92", "version-93", "version-94", "version-95", "version-96", "version-97", "version-98", "version-99", "version-100"} {
		t.Run(mode, func(t *testing.T) {
			databaseURL := createMigrationTestDatabase(t, baseURL)
			ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()
			if mode != "fresh" {
				conn, err := pgx.Connect(ctx, databaseURL)
				if err != nil {
					t.Fatal(err)
				}
				version := map[string]int64{"version-86": 86, "version-88": 88, "version-91": 91, "version-92": 92, "version-93": 93, "version-94": 94, "version-95": 95, "version-96": 96, "version-97": 97, "version-98": 98, "version-99": 99, "version-100": 100}[mode]
				for _, migration := range []struct {
					version int64
					file    string
				}{
					{86, "086_current_schema_init.up.sql"}, {87, "087_browser_agent_execution_profile.up.sql"},
					{88, "088_browser_human_control.up.sql"}, {89, "089_user_jwt_token_version.up.sql"},
					{90, "090_task_callback_owner_index.up.sql"}, {91, "091_browser_interaction_policy.up.sql"},
					{92, "092_browser_observation_audit.up.sql"}, {93, "093_skill_packages.up.sql"}, {94, "094_cli_login.up.sql"},
					{95, "095_runtime_node_upgrade.up.sql"},
					{96, "096_skill_package_publication.up.sql"},
					{97, "097_resource_metadata.up.sql"},
					{98, "098_agent_mcp_bindings.up.sql"},
					{99, "099_runtime_node_upgrade_features.up.sql"},
					{100, "100_runtime_mtls_transition.up.sql"},
				} {
					if migration.version <= version {
						applyMigrationFile(t, ctx, conn, migration.file)
					}
				}

				if _, err := conn.Exec(ctx, `CREATE TABLE public.schema_migrations (version bigint NOT NULL, dirty boolean NOT NULL)`); err != nil {
					conn.Close(context.Background())
					t.Fatal(err)
				}
				if _, err := conn.Exec(ctx, `INSERT INTO public.schema_migrations VALUES ($1, false)`, version); err != nil {
					conn.Close(context.Background())
					t.Fatal(err)
				}
				conn.Close(context.Background())
				snapshot, err := Inspect(ctx, databaseURL)
				if err != nil {
					t.Fatal(err)
				}
				noop, err := snapshot.ValidateCoreUp()
				if err != nil || noop {
					t.Fatalf("version %d preflight noop=%t err=%v", version, noop, err)
				}
			}

			migrateTestDatabaseToCurrent(t, databaseURL)

			conn, err := pgx.Connect(ctx, databaseURL)
			if err != nil {
				t.Fatal(err)
			}
			applyMigrationFile(t, ctx, conn, "086_current_schema_init_verify.sql")
			conn.Close(context.Background())

			snapshot, err := Inspect(ctx, databaseURL)
			if err != nil {
				t.Fatal(err)
			}
			noop, err := snapshot.ValidateCoreUp()
			if err != nil || !noop {
				t.Fatalf("version 91 postflight noop=%t err=%v", noop, err)
			}
		})
	}
}

func TestCurrentSchemaVerifierRejectsInvalidCallbackOwnerIndex(t *testing.T) {
	baseURL := os.Getenv("TEST_DATABASE_URL")
	if baseURL == "" {
		t.Skip("TEST_DATABASE_URL is required")
	}
	databaseURL := createMigrationTestDatabase(t, baseURL)
	migrateTestDatabaseToCurrent(t, databaseURL)

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())

	if _, err := conn.Exec(ctx, `SET allow_system_table_mods = on`); err != nil {
		t.Fatal(err)
	}
	result, err := conn.Exec(ctx, `
UPDATE pg_catalog.pg_index
SET indisvalid = false
WHERE indexrelid = 'public.idx_task_callback_subscriptions_owner'::regclass
`)
	if err != nil {
		t.Fatal(err)
	}
	if result.RowsAffected() != 1 {
		t.Fatalf("invalidated index rows = %d, want 1", result.RowsAffected())
	}
	if _, err := conn.Exec(ctx, `SET allow_system_table_mods = off`); err != nil {
		t.Fatal(err)
	}

	var valid bool
	if err := conn.QueryRow(ctx, `
SELECT i.indisvalid
FROM pg_catalog.pg_index i
JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'public'
  AND c.relname = 'idx_task_callback_subscriptions_owner'
`).Scan(&valid); err != nil {
		t.Fatal(err)
	}
	if valid {
		t.Fatal("catalog fixture unexpectedly retained a valid index")
	}

	snapshot, err := Inspect(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.CoreShape.Digest != CoreSchemaDigest {
		t.Fatalf("invalidity fixture changed index definition digest: got %s want %s", snapshot.CoreShape.Digest, CoreSchemaDigest)
	}
	current, validationErr := snapshot.ValidateCoreUp()
	if validationErr == nil || current {
		t.Errorf("migration preflight accepted invalid callback owner index: current=%t err=%v", current, validationErr)
	} else if !strings.Contains(validationErr.Error(), "idx_task_callback_subscriptions_owner is missing or invalid") {
		t.Errorf("migration preflight returned the wrong error: %v", validationErr)
	}

	verifySQL, err := os.ReadFile(filepath.Join("..", "..", "migrations", "086_current_schema_init_verify.sql"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, string(verifySQL)); err == nil {
		t.Error("current-schema verifier accepted an invalid callback owner index")
	} else if !strings.Contains(err.Error(), "idx_task_callback_subscriptions_owner is missing or invalid") {
		t.Errorf("current-schema verifier returned the wrong error: %v", err)
	}
	if t.Failed() {
		return
	}

	if _, err := conn.Exec(ctx, `DROP INDEX CONCURRENTLY public.idx_task_callback_subscriptions_owner`); err != nil {
		t.Fatal(err)
	}
	applyMigrationFile(t, ctx, conn, "090_task_callback_owner_index.up.sql")
	applyMigrationFile(t, ctx, conn, "086_current_schema_init_verify.sql")
	recoveredSnapshot, err := Inspect(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	current, err = recoveredSnapshot.ValidateCoreUp()
	if err != nil || !current {
		t.Fatalf("recovered migration state current=%t err=%v", current, err)
	}
}

func migrateTestDatabaseToCurrent(t *testing.T, databaseURL string) {
	migrateTestDatabaseToVersion(t, databaseURL, uint(CoreVersion))
}

func migrateTestDatabaseToVersion(t *testing.T, databaseURL string, version uint) {
	t.Helper()
	migrationDir, err := filepath.Abs(filepath.Join("..", "..", "migrations"))
	if err != nil {
		t.Fatal(err)
	}
	migrator, err := migrate.New("file://"+migrationDir, databaseURL)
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

func migrationTestDatabaseName(id uuid.UUID) string {
	return "openlinker_migration_" + strings.ReplaceAll(id.String(), "-", "")
}

func reserveMigrationTestDatabase(ctx context.Context, conn *pgx.Conn, id uuid.UUID) error {
	name := migrationTestDatabaseName(id)
	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock(hashtextextended($1,0))", name); err != nil {
		return err
	}
	var exists bool
	if err := conn.QueryRow(ctx, "SELECT EXISTS (SELECT FROM pg_database WHERE datname=$1)", name).Scan(&exists); err != nil {
		return err
	}
	if exists {
		return errors.New("migration test database name already occupied")
	}
	return nil
}

func removeMigrationTestDatabase(ctx context.Context, conn *pgx.Conn, id uuid.UUID) error {
	name := migrationTestDatabaseName(id)
	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock(hashtextextended($1,0))", name); err != nil {
		return err
	}
	var owned bool
	err := conn.QueryRow(ctx, "SELECT datdba=current_user::regrole FROM pg_database WHERE datname=$1", name).Scan(&owned)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if !owned {
		return errors.New("migration test database has a different owner")
	}
	if _, err := conn.Exec(ctx, "DROP DATABASE "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)"); err != nil {
		return err
	}
	var remains bool
	if err := conn.QueryRow(ctx, "SELECT EXISTS (SELECT FROM pg_database WHERE datname=$1)", name).Scan(&remains); err != nil {
		return err
	}
	if remains {
		return errors.New("migration test database still present after cleanup")
	}
	return nil
}

func createMigrationTestDatabase(t *testing.T, baseURL string) string {
	t.Helper()
	parsed, err := url.Parse(baseURL)
	if err != nil {
		t.Fatal(err)
	}
	id := uuid.New()
	databaseName := migrationTestDatabaseName(id)
	adminURL := *parsed
	adminURL.Path = "/postgres"
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, adminURL.String())
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	if err := reserveMigrationTestDatabase(ctx, admin, id); err != nil {
		t.Fatal(err)
	}
	duplicate := false
	t.Cleanup(func() {
		if duplicate {
			return
		}
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cleanupCancel()
		cleanup, err := pgx.Connect(cleanupCtx, adminURL.String())
		if err != nil {
			t.Errorf("connect cleanup database: %v", err)
			return
		}
		defer cleanup.Close(context.Background())
		if err := removeMigrationTestDatabase(cleanupCtx, cleanup, id); err != nil {
			t.Errorf("drop migration database: %v", err)
		}
	})
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{databaseName}.Sanitize()); err != nil {
		var pgErr *pgconn.PgError
		duplicate = errors.As(err, &pgErr) && pgErr.Code == "42P04"
		t.Fatal(err)
	}
	parsed.Path = "/" + databaseName
	return parsed.String()
}

func applyMigrationFile(t *testing.T, ctx context.Context, conn *pgx.Conn, name string) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "migrations", name))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, string(raw)); err != nil {
		t.Fatalf("apply %s: %v", name, err)
	}
}

func TestCLILoginRollbackAndReapplyIntegration(t *testing.T) {
	base := os.Getenv("TEST_DATABASE_URL")
	if base == "" {
		t.Skip("TEST_DATABASE_URL is required")
	}
	databaseURL := createMigrationTestDatabase(t, base)
	migrateTestDatabaseToVersion(t, databaseURL, 94)
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	applyMigrationFile(t, ctx, conn, "094_cli_login.down.sql")
	if _, err := conn.Exec(ctx, `UPDATE schema_migrations SET version=93,dirty=false`); err != nil {
		t.Fatal(err)
	}
	conn.Close(ctx)
	snapshot, err := Inspect(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	if noop, err := snapshot.ValidateCoreUp(); err != nil || noop {
		t.Fatalf("exact rollback fingerprint: noop=%t err=%v", noop, err)
	}
	migrateTestDatabaseToCurrent(t, databaseURL)
	snapshot, err = Inspect(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	if noop, err := snapshot.ValidateCoreUp(); err != nil || !noop {
		t.Fatalf("reapply fingerprint: noop=%t err=%v", noop, err)
	}
}

func TestRuntimeMTLSTransitionRollbackBeforeAuthorization(t *testing.T) {
	base := os.Getenv("TEST_DATABASE_URL")
	if base == "" {
		t.Skip("TEST_DATABASE_URL is required")
	}
	databaseURL := createMigrationTestDatabase(t, base)
	migrateTestDatabaseToVersion(t, databaseURL, 100)
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	applyMigrationFile(t, ctx, conn, "100_runtime_mtls_transition.down.sql")
	if _, err = conn.Exec(ctx, `UPDATE schema_migrations SET version=99,dirty=false`); err != nil {
		t.Fatal(err)
	}
	conn.Close(ctx)
	snapshot, err := Inspect(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.CoreShape.Digest != CoreAuthenticationPredecessorDigest {
		t.Fatalf("rollback changed schema 099 fingerprint: %s", snapshot.CoreShape.Digest)
	}
	if noop, err := snapshot.ValidateCoreUp(); err != nil || noop {
		t.Fatalf("rollback preflight: noop=%t err=%v", noop, err)
	}
	migrateTestDatabaseToCurrent(t, databaseURL)
	snapshot, err = Inspect(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	if noop, err := snapshot.ValidateCoreUp(); err != nil || !noop {
		t.Fatalf("reapply preflight: noop=%t err=%v", noop, err)
	}
}
