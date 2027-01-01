package migrationinit

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestCollaborationMigrationDatabaseCleanup(t *testing.T) {
	base := os.Getenv("TEST_DATABASE_URL")
	if base == "" {
		t.Skip("TEST_DATABASE_URL is required")
	}
	config, err := pgx.ParseConfig(base)
	if err != nil {
		t.Fatal(err)
	}
	config.Database = "postgres"
	ctx := t.Context()
	creator, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer creator.Close(context.Background())
	observer, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer observer.Close(context.Background())
	id := uuid.New()
	name := migrationTestDatabaseName(id)
	if err := reserveMigrationTestDatabase(ctx, creator, id); err != nil {
		t.Fatal(err)
	}
	var available bool
	if err := observer.QueryRow(ctx, "SELECT pg_try_advisory_lock(hashtextextended($1,0))", name).Scan(&available); err != nil || available {
		t.Fatalf("cleanup could race the creating session: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		c, err := pgx.ConnectConfig(cleanupCtx, config)
		if err != nil {
			t.Error(err)
			return
		}
		defer c.Close(context.Background())
		if err := removeMigrationTestDatabase(cleanupCtx, c, id); err != nil {
			t.Error(err)
		}
	})
	if _, err := creator.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	if err := creator.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := reserveMigrationTestDatabase(ctx, observer, id); err == nil {
		t.Fatal("an occupied name was offered for reuse")
	}
	role := pgx.Identifier{"migration_unrelated_" + id.String()}.Sanitize()
	if _, err := observer.Exec(ctx, "BEGIN; CREATE ROLE "+role+" NOLOGIN; SET LOCAL ROLE "+role); err != nil {
		t.Fatal(err)
	}
	if err := removeMigrationTestDatabase(ctx, observer, id); err == nil || !strings.Contains(err.Error(), "different owner") {
		t.Fatalf("cleanup did not protect an unrelated owner: %v", err)
	}
	if _, err := observer.Exec(ctx, "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	if err := removeMigrationTestDatabase(ctx, observer, id); err != nil {
		t.Fatal(err)
	}
	var remains bool
	if err := observer.QueryRow(ctx, "SELECT EXISTS(SELECT FROM pg_database WHERE datname=$1)", name).Scan(&remains); err != nil || remains {
		t.Fatalf("orphaned database after cleanup: %v", err)
	}
	if err := removeMigrationTestDatabase(ctx, observer, id); err != nil {
		t.Fatalf("an already absent database failed cleanup: %v", err)
	}
}
