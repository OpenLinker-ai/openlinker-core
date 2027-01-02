package migrationinit

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5"
)

type measurementSource struct {
	Name       string
	UpSHA256   string
	DownSHA256 string
}

var measurementFilename = regexp.MustCompile(`^([0-9]{3})_([a-z][a-z0-9]*(?:_[a-z0-9]+)*)\.(up|down)\.sql$`)
var measurementThrough = flag.Int64("migration-measure-through", 135, "last Core migration to measure on a disposable PostgreSQL 16 database")

func measurementSources(dir string, through int64) (map[int64]measurementSource, error) {
	if through < 118 || through > 135 {
		return nil, fmt.Errorf("expected an inclusive migration endpoint from 118 through 135")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	sources := make(map[int64]measurementSource)
	frozen := sha256.New()
	for _, entry := range entries {
		file := entry.Name()
		if !strings.HasSuffix(file, ".sql") || file == "086_current_schema_init_verify.sql" {
			continue
		}
		parts := measurementFilename.FindStringSubmatch(file)
		if parts == nil || !entry.Type().IsRegular() {
			return nil, fmt.Errorf("invalid migration file %s", file)
		}
		version, _ := strconv.ParseInt(parts[1], 10, 64)
		if version < CoreLegacyBridgeVersion || version > 135 {
			return nil, fmt.Errorf("unexpected migration %s", file)
		}
		if version > through {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, file))
		if err != nil {
			return nil, err
		}
		if len(bytes.TrimSpace(data)) == 0 {
			return nil, fmt.Errorf("empty migration %s", file)
		}
		source := sources[version]
		if source.Name != "" && source.Name != parts[2] {
			return nil, fmt.Errorf("mismatched migration names at %d", version)
		}
		source.Name = parts[2]
		digest := fmt.Sprintf("%x", sha256.Sum256(data))
		if parts[3] == "up" {
			source.UpSHA256 = digest
		} else {
			source.DownSHA256 = digest
		}
		if version >= 110 && version <= 118 {
			fmt.Fprintf(frozen, "%s:%s\n", file, digest)
		}
		sources[version] = source
	}
	for version := CoreLegacyBridgeVersion; version <= through; version++ {
		source := sources[version]
		if source.UpSHA256 == "" || (source.DownSHA256 != "") != (version >= 94) {
			return nil, fmt.Errorf("incomplete migration %03d", version)
		}
		if version <= 118 && (SourceFile{source.Name, source.UpSHA256}) != coreMigrationSources[version] {
			return nil, fmt.Errorf("changed legacy migration %03d", version)
		}
	}
	if fmt.Sprintf("%x", frozen.Sum(nil)) != frozenCollaborationSQL {
		return nil, fmt.Errorf("changed registered 110–118 migration pair")
	}
	return sources, nil
}

func measurementDrift(want, got map[int64]measurementSource) error {
	for _, version := range slices.Sorted(maps.Keys(want)) {
		before := want[version]
		after, ok := got[version]
		switch {
		case !ok:
			return fmt.Errorf("%03d missing", version)
		case before.Name != after.Name:
			return fmt.Errorf("%03d name changed", version)
		case before.UpSHA256 != after.UpSHA256:
			return fmt.Errorf("%03d up changed", version)
		case before.DownSHA256 != after.DownSHA256:
			return fmt.Errorf("%03d down changed", version)
		}
	}
	if len(got) > len(want) {
		return fmt.Errorf("unexpected migration input")
	}
	return nil
}

func verifyMeasurementInputs(t *testing.T, dir string, through int64, sources map[int64]measurementSource, phase string) {
	t.Helper()
	again, err := measurementSources(dir, through)
	if err == nil {
		err = measurementDrift(sources, again)
	}
	if err != nil {
		t.Fatalf("migration inputs changed during %s: %v", phase, err)
	}
}

func stageMeasurements(t *testing.T, dir string, through int64) (string, map[int64]measurementSource) {
	t.Helper()
	sources, err := measurementSources(dir, through)
	if err != nil {
		t.Fatal(err)
	}
	staged := t.TempDir()
	for version, source := range sources {
		for _, direction := range []string{"up", "down"} {
			if direction == "down" && source.DownSHA256 == "" {
				continue
			}
			file := fmt.Sprintf("%03d_%s.%s.sql", version, source.Name, direction)
			body, err := os.ReadFile(filepath.Join(dir, file))
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(staged, file), body, 0400); err != nil {
				t.Fatal(err)
			}
		}
	}
	verifyMeasurementInputs(t, staged, through, sources, "staging")
	return staged, sources
}

type catalogMeasurement struct {
	Version int64
	Source  measurementSource
	Shape   SchemaShape
	Added   []string
}

func measuredCatalog(t *testing.T, conn *pgx.Conn, version int64) (SchemaShape, []string) {
	t.Helper()
	ctx := t.Context()
	state, err := readMigrationTable(ctx, conn, "schema_migrations")
	if err != nil {
		t.Fatal(err)
	}
	if err := validateMigrationTable("Core", state, version); err != nil {
		t.Fatal(err)
	}
	var names []string
	var invalid, inactive, unexpected, functions int
	if err := conn.QueryRow(ctx, `
		SELECT ARRAY(SELECT tablename::text FROM pg_catalog.pg_tables WHERE schemaname='public'
			AND tablename <> 'schema_migrations' ORDER BY tablename::text COLLATE "C"),
			(SELECT count(*) FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class c ON c.oid=i.indrelid
				WHERE c.relnamespace='public'::regnamespace AND NOT (i.indisvalid AND i.indisready)),
			(SELECT count(*) FROM pg_catalog.pg_trigger t JOIN pg_catalog.pg_class c ON c.oid=t.tgrelid
				WHERE c.relnamespace='public'::regnamespace AND t.tgenabled <> 'O'),
			(SELECT count(*) FROM pg_catalog.pg_class WHERE relnamespace='public'::regnamespace AND relkind IN ('v','m','S','f')),
			(SELECT count(*) FROM pg_catalog.pg_proc WHERE pronamespace='public'::regnamespace)
	`).Scan(&names, &invalid, &inactive, &unexpected, &functions); err != nil {
		t.Fatal(err)
	}
	shape, err := inspectShape(ctx, conn, names, false)
	if err != nil {
		t.Fatal(err)
	}
	if invalid != 0 || inactive != 0 || unexpected != 0 || shape.GuardFunctions != int64(functions) || shape.Tables != int64(len(names)) {
		t.Fatalf("Core %d invalid indexes=%d inactive triggers=%d unexpected relations=%d functions=%d shape=%s",
			version, invalid, inactive, unexpected, functions, formatShape(shape))
	}
	if err := inspectCoreSeeds(ctx, conn, &shape, 118); err != nil {
		t.Fatal(err)
	}
	if err := inspectNextSeeds(ctx, conn, &shape, version); err != nil {
		t.Fatal(err)
	}
	expected, ok := expectedCoreShape(118)
	expected.Digest, expected.Tables, expected.Columns = shape.Digest, shape.Tables, shape.Columns
	expected.Constraints, expected.Indexes = shape.Constraints, shape.Indexes
	expected.Triggers, expected.GuardFunctions = shape.Triggers, shape.GuardFunctions
	if !ok || shape != expected {
		t.Fatalf("Core %d changed the Runtime or collaboration seed contract: %s", version, formatShape(shape))
	}
	return shape, names
}

func TestMeasureCoreMigrationCandidates(t *testing.T) {
	const dir = "../../migrations"
	through := *measurementThrough
	if os.Getenv("TEST_DATABASE_URL") == "" {
		t.Skip("TEST_DATABASE_URL is required")
	}
	staged, sources := stageMeasurements(t, dir, through)
	database, conn := nextMigrationFixture(t)
	ctx := t.Context()
	var versionNumber int
	var server string
	if err := conn.QueryRow(ctx, "SELECT current_setting('server_version_num')::integer, version()").Scan(&versionNumber, &server); err != nil {
		t.Fatal(err)
	}
	if versionNumber/10000 != 16 {
		t.Fatalf("PostgreSQL 16 is required, got %d", versionNumber)
	}
	migrator, err := migrate.New("file://"+staged, database)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := errors.Join(migrator.Close()); err != nil {
			t.Errorf("close measurement driver: %v", err)
		}
	}()
	steps := make([]catalogMeasurement, 0, through-117)
	var previous []string
	for version := int64(118); version <= through; version++ {
		if err := migrator.Migrate(uint(version)); err != nil {
			t.Fatalf("Core %d up: %v", version, err)
		}
		shape, tables := measuredCatalog(t, conn, version)
		step := catalogMeasurement{Version: version, Source: sources[version], Shape: shape}
		if version == 118 {
			if expected, ok := expectedCoreShape(118); !ok || shape != expected || shape.Digest != inboxCatalogDigest {
				t.Fatalf("baseline is not the registered 118 catalog: %s", formatShape(shape))
			}
		} else {
			for _, table := range tables {
				if !slices.Contains(previous, table) {
					step.Added = append(step.Added, table)
				}
			}
			if len(step.Added) == 0 || len(tables) != len(previous)+len(step.Added) {
				t.Fatalf("Core %d did not add a private table or removed a previous relation", version)
			}
		}
		steps = append(steps, step)
		previous = tables
	}
	for version := through - 1; version >= 118; version-- {
		if err := migrator.Migrate(uint(version)); err != nil {
			t.Fatalf("Core %d empty down: %v", version+1, err)
		}
		shape, _ := measuredCatalog(t, conn, version)
		if shape != steps[version-118].Shape {
			t.Fatalf("Core %d down did not restore %d: %s", version+1, version, formatShape(shape))
		}
	}
	verifyMeasurementInputs(t, dir, through, sources, "measurement")
	t.Logf("MEASURED_SERVER %s", server)
	for _, step := range steps {
		encoded, err := json.Marshal(step)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("MEASURED_CORE %s", encoded)
	}
}
