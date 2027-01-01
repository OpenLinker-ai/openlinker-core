package migrationinit

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestCollaborationMigrationNextOccupiedDownRace(t *testing.T) {
	for i, fixture := range occupiedDownCases {
		t.Run(fmt.Sprintf("version-%03d-%d", fixture.version, i), func(t *testing.T) {
			database, conn := nextMigrationFixture(t)
			migrateTestDatabaseToVersion(t, database, uint(fixture.version))
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			writer, err := pgx.Connect(ctx, database)
			if err != nil {
				t.Fatal(err)
			}
			defer writer.Close(context.Background())
			if _, err = writer.Exec(ctx, "BEGIN"); err != nil {
				t.Fatal(err)
			}
			if _, err = writer.Exec(ctx, fixture.mutate); err != nil {
				t.Fatal(err)
			}
			result := make(chan error, 1)
			file := fmt.Sprintf("%03d_%s.down.sql", fixture.version, coreMigrationSources[fixture.version].Name)
			pid := conn.PgConn().PID()
			go func() { result <- applyMigrationFileErr(ctx, conn, file) }()
			for blocked := false; !blocked; {
				if err = writer.QueryRow(ctx, "SELECT pg_backend_pid()=ANY(pg_blocking_pids($1::integer))", int32(pid)).Scan(&blocked); err != nil {
					t.Fatal(err)
				}
				select {
				case err = <-result:
					t.Fatalf("rollback did not wait for the open writer: %v", err)
				case <-time.After(10 * time.Millisecond):
				}
			}
			if _, err = writer.Exec(ctx, "COMMIT"); err != nil {
				t.Fatal(err)
			}
			var refused *pgconn.PgError
			if err = <-result; !errors.As(err, &refused) || refused.Code != fixture.code {
				t.Fatalf("expected refusal %s after the writer committed, got %v", fixture.code, err)
			}
			var kept bool
			if err = writer.QueryRow(ctx, fixture.verify).Scan(&kept); err != nil || !kept {
				t.Fatalf("lost data committed while the rollback waited: %v", err)
			}
		})
	}
}
