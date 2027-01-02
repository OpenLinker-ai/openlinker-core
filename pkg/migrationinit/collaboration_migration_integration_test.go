package migrationinit

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestCollaborationMigrationSourceRequiresTheWholeChain(t *testing.T) {
	if CoreVersion < 118 {
		t.Fatalf("Core target %d omits collaboration migrations", CoreVersion)
	}
	migrations, err := filepath.Abs("../../migrations")
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateCoreSource("file://" + migrations); err != nil {
		t.Fatal(err)
	}
	for _, mutation := range []string{"missing", "empty", "duplicate", "future", "down-only", "changed", "renamed"} {
		t.Run(mutation, func(t *testing.T) {
			dir := t.TempDir()
			for version := CoreLegacyBridgeVersion; version <= CoreVersion; version++ {
				paths, err := filepath.Glob(filepath.Join(migrations, fmt.Sprintf("%03d_*.up.sql", version)))
				if err != nil || len(paths) != 1 {
					t.Fatalf("migration v%d files %v %v", version, paths, err)
				}
				data, err := os.ReadFile(paths[0])
				if err != nil {
					t.Fatal(err)
				}
				file, payload := filepath.Base(paths[0]), string(data)
				if version == 110 {
					switch mutation {
					case "renamed":
						file = "110_unexpected.up.sql"
					case "changed":
						payload += "SELECT 1;"
					case "missing":
						continue
					case "empty":
						payload = "   \n"
					case "down-only":
						file = "110_test.down.sql"
					}
				}
				if err := os.WriteFile(filepath.Join(dir, file), []byte(payload), 0600); err != nil {
					t.Fatal(err)
				}
			}
			extra := map[string]string{"duplicate": "110_second.up.sql", "future": "999_not_deployed.up.sql"}[mutation]
			if extra != "" {
				if err := os.WriteFile(filepath.Join(dir, extra), []byte("SELECT 1;"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if err := ValidateCoreSource("file://" + dir); err == nil {
				t.Fatalf("accepted source with %s migration", mutation)
			}
		})
	}
}

func TestCollaborationMigrationCatalogs(t *testing.T) {
	base := os.Getenv("TEST_DATABASE_URL")
	if base == "" {
		t.Skip("TEST_DATABASE_URL is required")
	}
	databaseURL := createMigrationTestDatabase(t, base)
	ctx := t.Context()
	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	var server string
	if err := conn.QueryRow(ctx, "SELECT version()").Scan(&server); err != nil {
		t.Fatal(err)
	}
	t.Logf("measurement server: %s", server)
	paths, err := filepath.Glob("../../migrations/*.up.sql")
	if err != nil {
		t.Fatal(err)
	}
	versions := make([]int64, 0, len(paths))
	for _, path := range paths {
		prefix, _, _ := strings.Cut(filepath.Base(path), "_")
		number, err := strconv.ParseInt(prefix, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		versions = append(versions, number)
	}
	slices.Sort(versions)
	for i, version := range versions {
		if version != CoreLegacyBridgeVersion+int64(i) {
			t.Fatalf("missing or duplicate version before %d", version)
		}
		migrateTestDatabaseToVersion(t, databaseURL, uint(version))
		if version == 87 || version == 89 || version == 90 {
			continue
		}
		t.Run(fmt.Sprintf("version-%03d", version), func(t *testing.T) {
			var names []string
			var functions, columns, activeSchema, runtimeSchemas, invalidIndexes, disabledTriggers int64
			err := conn.QueryRow(ctx, `
                SELECT
                    ARRAY(SELECT tablename::text FROM pg_catalog.pg_tables WHERE schemaname='public' AND tablename <> 'schema_migrations' ORDER BY 1),
                    (SELECT count(*) FROM pg_catalog.pg_proc WHERE pronamespace='public'::regnamespace),
                    (SELECT count(*) FROM information_schema.columns WHERE table_schema='public' AND table_name <> 'schema_migrations'),
                    (SELECT schema_version FROM runtime_schema_contracts WHERE is_current),
                    (SELECT count(*) FROM runtime_schema_contracts),
                    (SELECT count(*) FROM pg_catalog.pg_index WHERE NOT (indisvalid AND indisready)),
                    (SELECT count(*) FROM pg_catalog.pg_trigger WHERE tgenabled <> 'O')`).Scan(&names, &functions, &columns, &activeSchema, &runtimeSchemas, &invalidIndexes, &disabledTriggers)
			if err != nil {
				t.Fatal(err)
			}
			shape, err := inspectShape(ctx, conn, names, false)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("catalog v%d tables=%d columns=%d constraints=%d indexes=%d triggers=%d functions=%d runtime=%d records=%d digest=%s", version, shape.Tables, columns, shape.Constraints, shape.Indexes, shape.Triggers, functions, activeSchema, runtimeSchemas, shape.Digest)
			if invalidIndexes != 0 || disabledTriggers != 0 {
				t.Errorf("invalid indexes %d, nonstandard triggers %d", invalidIndexes, disabledTriggers)
			}
			for _, table := range names {
				if !slices.Contains(coreTables, table) {
					t.Errorf("missing Core owner for %s", table)
				}
			}
			if version >= 108 && version <= 109 && (activeSchema != 100 || runtimeSchemas != 13) {
				t.Errorf("unexpected pre-grant contract %d (%d records)", activeSchema, runtimeSchemas)
			}
			if (version == 110 || version == 111) && (activeSchema != 110 || runtimeSchemas != 14) {
				t.Errorf("unexpected grant contract %d (%d records)", activeSchema, runtimeSchemas)
			}
			if version >= 112 && (activeSchema != 112 || runtimeSchemas != 15) {
				t.Errorf("unexpected interaction contract %d (%d records)", activeSchema, runtimeSchemas)
			}
			if version == 111 || version == CoreVersion {
				fixture, err := os.ReadFile("testdata/restricted_user_writer.sql")
				if err != nil {
					t.Fatal(err)
				}
				role := "migration_writer_" + strings.ReplaceAll(uuid.NewString(), "-", "")
				if _, err := conn.Exec(ctx, strings.ReplaceAll(string(fixture), "ol_v3_users_writer", role)); err != nil {
					t.Fatalf("restricted account writer: %v", err)
				}
			}
			snapshot, err := Inspect(ctx, databaseURL)
			if err != nil {
				t.Fatal(err)
			}
			if snapshot.CoreShape.Columns != columns || snapshot.CoreShape.GuardFunctions != functions || snapshot.CoreShape.Digest != shape.Digest || snapshot.CoreShape.RuntimeSchemas != runtimeSchemas || snapshot.CoreShape.CurrentRuntime != 1 {
				t.Errorf("catalog evidence mismatch %s", formatShape(snapshot.CoreShape))
			}
			if current, err := snapshot.ValidateCoreUp(); err != nil || current != (version == CoreVersion) {
				t.Errorf("Core current=%t, err=%v", current, err)
			}
			if current, err := snapshot.ValidateCloudUp(); current || (version == CoreVersion) != (err == nil) {
				t.Errorf("fresh Cloud current=%t, err=%v", current, err)
			}
			snapshot.CloudShape = currentCloudShape()
			snapshot.Cloud = MigrationTableState{Exists: true, Rows: 1, Version: CloudVersion}
			snapshot.NonBookkeepingObjects += snapshot.CloudShape.Tables
			if current, err := snapshot.ValidateCloudUp(); !current || err != nil {
				t.Errorf("matched Cloud current=%t, err=%v", current, err)
			}
			for _, mutate := range []func(*Snapshot){
				func(s *Snapshot) { s.Core.Dirty = true },
				func(s *Snapshot) { s.CoreShape.Digest = "wrong" },
				func(s *Snapshot) { s.CoreShape.Constraints-- },
				func(s *Snapshot) { s.CoreShape.Columns-- },
				func(s *Snapshot) { s.CoreShape.GuardFunctions-- },
				func(s *Snapshot) { s.InactiveCoreTriggers = 1 },
				func(s *Snapshot) { s.InvalidCloudIndexes = 1 },
				func(s *Snapshot) { s.InactiveCloudTriggers = 1 },
				func(s *Snapshot) { s.CoreShape.Triggers-- },
				func(s *Snapshot) { s.CoreShape.RuntimeSchemas-- },
				func(s *Snapshot) { s.CoreShape.CurrentRuntime = 0 },
				func(s *Snapshot) { s.InvalidCoreIndexes = 1 },
			} {
				invalid := snapshot
				mutate(&invalid)
				if current, err := invalid.ValidateCoreUp(); current || err == nil {
					t.Errorf("Core accepted altered v%d %+v", version, invalid)
				}
				if current, err := invalid.ValidateCloudUp(); current || err == nil {
					t.Errorf("Cloud accepted altered v%d %+v", version, invalid)
				}
			}
		})
	}
	if len(versions) == 0 || versions[len(versions)-1] != CoreVersion || CoreVersion < 118 {
		t.Fatalf("unexpected migration chain %v (target %d)", versions, CoreVersion)
	}
}

func TestCollaborationMigrationDisposableDownChain(t *testing.T) {
	base := os.Getenv("TEST_DATABASE_URL")
	if base == "" {
		t.Skip("TEST_DATABASE_URL is required")
	}
	databaseURL := createMigrationTestDatabase(t, base)
	migrateTestDatabaseToCurrent(t, databaseURL)
	for version := CoreVersion - 1; version >= CoreCollaborationPredecessorVersion; version-- {
		migrateTestDatabaseToVersion(t, databaseURL, uint(version))
		snapshot, err := Inspect(t.Context(), databaseURL)
		if err != nil {
			t.Fatal(err)
		}
		if current, err := snapshot.ValidateCoreUp(); err != nil || current || snapshot.Core.Version != version {
			t.Fatalf("disposable down to %d returned version=%d current=%t err=%v", version, snapshot.Core.Version, current, err)
		}
		t.Logf("empty down to %d %s", version, snapshot.CoreShape.Digest)
	}
}
