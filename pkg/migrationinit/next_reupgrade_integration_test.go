package migrationinit

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCollaborationMigrationNextReupgrade(t *testing.T) {
	for version := uint(119); version <= 135; version++ {
		t.Run(fmt.Sprintf("version-%d", version), func(t *testing.T) {
			database, conn := nextMigrationFixture(t)
			inspect := func(n uint) Snapshot {
				t.Helper()
				migrateTestDatabaseToVersion(t, database, n)
				snapshot, err := InspectConn(t.Context(), conn)
				if err != nil {
					t.Fatal(err)
				}
				if int64(n) != snapshot.Core.Version {
					t.Fatal("wrong version")
				}
				current, err := snapshot.ValidateCoreUp()
				if err != nil || current != (n == uint(CoreVersion)) {
					t.Errorf("current=%t error=%v", current, err)
				}
				t.Logf("level=%d schema=%s", n, snapshot.CoreShape.Digest)
				return snapshot
			}
			before := inspect(version - 1)
			after := inspect(version)
			if back := inspect(version - 1); back != before {
				t.Fatal("rollback changed existing definitions")
			}
			if again := inspect(version); again != after {
				t.Fatal("reupgrade changed existing definitions")
			}
		})
	}
}

func TestCollaborationMigrationNextPreferenceColumnOrder(t *testing.T) {
	ctx := t.Context()
	database, conn := nextMigrationFixture(t)
	migrateTestDatabaseToVersion(t, database, 122)
	_, err := conn.Exec(ctx, legacyDeskHistory)
	require.NoError(t, err)
	migrateTestDatabaseToVersion(t, database, 123)
	reference, err := InspectConn(ctx, conn)
	require.NoError(t, err)
	_, err = reference.ValidateCoreUp()
	require.NoError(t, err)
	var check string
	require.NoError(t, conn.QueryRow(ctx, "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid='work_inbox_entries'::regclass AND conname='work_preference_snooze_check'").Scan(&check))
	require.True(t, strings.HasPrefix(check, "CHECK ("))
	named := func(t *testing.T) []string {
		t.Helper()
		var columns []string
		require.NoError(t, conn.QueryRow(ctx, "SELECT array_agg(attname::text ORDER BY attnum) FROM pg_attribute WHERE attrelid='work_inbox_entries'::regclass AND NOT attisdropped AND attname IN ('requested_until','preference_policy')").Scan(&columns))
		return columns
	}
	for round := 1; round <= 2; round++ {
		migrateTestDatabaseToVersion(t, database, 122)
		migrateTestDatabaseToVersion(t, database, 123)
		var gaps int
		require.NoError(t, conn.QueryRow(ctx, "SELECT count(*) FROM pg_attribute WHERE attrelid='work_inbox_entries'::regclass AND attnum>0 AND attisdropped").Scan(&gaps))
		require.Equal(t, round*2, gaps)
		require.Equal(t, []string{"requested_until", "preference_policy"}, named(t))
		var kept int
		require.NoError(t, conn.QueryRow(ctx, "SELECT count(*) FROM work_inbox_entries WHERE kind='fill_seat' AND requested_until IS NULL AND preference_policy=1").Scan(&kept))
		require.Equal(t, 1, kept)
		actual, err := InspectConn(ctx, conn)
		require.NoError(t, err)
		current, err := actual.ValidateCoreUp()
		t.Logf("gaps=%d expected=%s actual=%s", gaps, reference.CoreShape.Digest, actual.CoreShape.Digest)
		if err != nil || current || actual != reference {
			t.Errorf("reupgrade changed catalog: %v", err)
		}
	}
	for _, step := range []struct{ name, ddl string }{
		{"order", "ALTER TABLE work_inbox_entries DROP COLUMN requested_until; ALTER TABLE work_inbox_entries ADD COLUMN requested_until timestamptz; ALTER TABLE work_inbox_entries ADD CONSTRAINT work_preference_snooze_check " + check},
		{"type", "ALTER TABLE work_inbox_entries ALTER COLUMN preference_policy TYPE integer"},
		{"default", "ALTER TABLE work_inbox_entries ALTER COLUMN preference_policy SET DEFAULT 2"},
		{"constraint", "ALTER TABLE work_inbox_entries DROP CONSTRAINT work_preference_snooze_check"},
		{"index", "DROP INDEX work_inbox_entries_delayed"},
		{"missing", "ALTER TABLE work_inbox_entries DROP COLUMN requested_until"},
	} {
		t.Run(step.name, func(t *testing.T) {
			tx, err := conn.Begin(ctx)
			require.NoError(t, err)
			defer tx.Rollback(ctx)
			_, err = tx.Exec(ctx, step.ddl)
			require.NoError(t, err)
			if step.name == "order" {
				require.Equal(t, []string{"preference_policy", "requested_until"}, named(t))
			}
			changed, err := InspectConn(ctx, tx.Conn())
			require.NoError(t, err)
			require.NotEqual(t, reference.CoreShape.Digest, changed.CoreShape.Digest)
			current, err := changed.ValidateCoreUp()
			require.False(t, current)
			require.ErrorContains(t, err, "fingerprint mismatch")
		})
	}
}
