package migrationinit

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCollaborationMigrationMeasurementSources(t *testing.T) {
	const up = "119_next_probe.up.sql"
	const down = "119_next_probe.down.sql"
	for _, mutation := range []string{"valid", "old-change", "old-down-change", "blank", "orphan", "missing", "renamed", "duplicate", "bad-number", "symlink", "unknown", "partial"} {
		t.Run(mutation, func(t *testing.T) {
			dir := t.TempDir()
			write := func(name, body string) {
				t.Helper()
				if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0600); err != nil {
					t.Fatal(err)
				}
			}
			for version := int64(86); version <= 118; version++ {
				for _, direction := range []string{"up", "down"} {
					if version < 94 && direction == "down" {
						continue
					}
					file := fmt.Sprintf("%03d_%s.%s.sql", version, coreMigrationSources[version].Name, direction)
					body, err := os.ReadFile(filepath.Join("../../migrations", file))
					if err != nil {
						t.Fatal(err)
					}
					write(file, string(body))
				}
			}
			if mutation != "missing" && mutation != "orphan" {
				write(up, "CREATE TABLE public.next_probe(id integer PRIMARY KEY);")
			}
			if mutation != "missing" && mutation != "renamed" && mutation != "symlink" {
				write(down, "DROP TABLE public.next_probe;")
			}
			switch mutation {
			case "old-change":
				write("118_work_inbox.up.sql", "SELECT 1;")
			case "old-down-change":
				write("118_work_inbox.down.sql", "SELECT 1;")
			case "blank":
				write(down, " \n\t")
			case "renamed":
				write("119_wrong.down.sql", "DROP TABLE public.next_probe;")
			case "duplicate":
				write("119_second.up.sql", "SELECT 1;")
			case "bad-number":
				write("0119_wrong.up.sql", "SELECT 1;")
			case "symlink":
				if err := os.Symlink(up, filepath.Join(dir, down)); err != nil {
					t.Fatal(err)
				}
			case "unknown":
				write("999_future.up.sql", "SELECT 1;")
			case "partial":
				write("121_future.up.sql", "SELECT 1;")
			}
			sources, err := measurementSources(dir, 119)
			if mutation == "valid" || mutation == "partial" {
				if err != nil || len(sources) == 0 || sources[119].Name != "next_probe" || len(sources[119].DownSHA256) != 64 {
					t.Fatalf("cannot measure exact prefix: %v", err)
				}
				if err := ValidateCoreSource("file://" + dir); err == nil {
					t.Fatal("candidate measurements were trusted as production sources")
				}
				if _, err := measurementSources(dir, 135); err == nil || !strings.Contains(err.Error(), "120") {
					t.Fatalf("expected first missing source 120, got %v", err)
				}
			} else if err == nil {
				t.Fatalf("accepted %s migration source", mutation)
			}
		})
	}
}

func TestCollaborationMigrationNextRollbackPins(t *testing.T) {
	sources, err := measurementSources("../../migrations", 135)
	if err != nil {
		t.Fatal(err)
	}
	if len(nextMigrations) != 17 {
		t.Fatalf("want 17 measured migrations, got %d", len(nextMigrations))
	}
	for i, row := range nextMigrations {
		version := int64(119 + i)
		migration := sources[version]
		if row.version != version || row.downSHA256 != migration.DownSHA256 || row.source.Name != migration.Name || row.source.SHA256 != migration.UpSHA256 {
			t.Fatalf("Core %d registered source pair changed", version)
		}
	}
}

func TestCollaborationMigrationMeasurementDrift(t *testing.T) {
	unchanged := measurementSource{Name: "work_next", UpSHA256: "original", DownSHA256: "rollback"}
	want := map[int64]measurementSource{119: unchanged, 120: {Name: "artifact", UpSHA256: "artifact", DownSHA256: "down"}}
	if err := measurementDrift(want, want); err != nil {
		t.Fatalf("an unchanged snapshot was rejected: %v", err)
	}
	for _, test := range []struct {
		label string
		row   measurementSource
	}{
		{"name", measurementSource{Name: "renamed", UpSHA256: "original", DownSHA256: "rollback"}},
		{"up", measurementSource{Name: "work_next", UpSHA256: "changed", DownSHA256: "rollback"}},
		{"down", measurementSource{Name: "work_next", UpSHA256: "original", DownSHA256: "changed"}},
	} {
		got := map[int64]measurementSource{119: test.row, 120: want[120]}
		if err := measurementDrift(want, got); err == nil || !strings.Contains(err.Error(), "119 "+test.label) {
			t.Fatalf("misdiagnosed %s change: %v", test.label, err)
		}
	}
	if err := measurementDrift(want, map[int64]measurementSource{119: unchanged}); err == nil || !strings.Contains(err.Error(), "120") {
		t.Fatalf("missing 120 was not diagnosed: %v", err)
	}
}
