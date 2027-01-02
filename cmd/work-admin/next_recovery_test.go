package main

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

type nextRecoveryFixture struct {
	*adminFixture
	version int
}

func nextRecoveryDatabase(t *testing.T, pool *pgxpool.Pool, dsn string) string {
	t.Helper()
	u, err := url.Parse(dsn)
	require.NoError(t, err)
	require.Contains(t, []string{"postgres", "postgresql"}, u.Scheme)
	db := pool.Config().ConnConfig
	require.True(t, strings.HasPrefix(db.Host, "/") || db.Host == "127.0.0.1" || db.Host == "localhost" || db.Host == "::1")
	require.True(t, strings.HasSuffix(db.Database, "_ops") && strings.Contains(db.Database, "recovery"))
	require.Equal(t, "/"+db.Database, u.Path)
	require.False(t, u.Query().Has("dbname"))
	var name, version string
	require.NoError(t, pool.QueryRow(t.Context(), "SELECT current_database(),current_setting('server_version_num')").Scan(&name, &version))
	require.Equal(t, db.Database, name)
	require.True(t, strings.HasPrefix(version, "16"))
	copyName := "v6_recovery_" + strings.ReplaceAll(uuid.NewString(), "-", "") + "_ops"
	copyIdent := pgx.Identifier{copyName}.Sanitize()
	_, err = pool.Exec(t.Context(), "CREATE DATABASE "+copyIdent+" TEMPLATE "+pgx.Identifier{name}.Sanitize())
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		_, e := pool.Exec(ctx, "DROP DATABASE "+copyIdent)
		require.NoError(t, e)
		var removed bool
		require.NoError(t, pool.QueryRow(ctx, "SELECT NOT EXISTS(SELECT FROM pg_database WHERE datname=$1)", copyName).Scan(&removed))
		require.True(t, removed)
	})
	u.Path = "/" + copyName
	return u.String()
}

func nextRecoverySuite(t *testing.T, cases map[string]func(*nextRecoveryFixture)) {
	t.Helper()
	dsn := os.Getenv("GOVERNANCE_RECOVERY_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires a disposable local PostgreSQL 16 recovery_*_ops template")
	}
	base, err := pgxpool.New(t.Context(), dsn)
	require.NoError(t, err)
	t.Cleanup(base.Close)
	var version int
	var empty bool
	require.NoError(t, base.QueryRow(t.Context(), `SELECT version,NOT EXISTS(SELECT FROM public.users)
		AND NOT EXISTS(SELECT FROM public.work_items) FROM public.schema_migrations WHERE NOT dirty`).Scan(&version, &empty))
	require.True(t, empty)
	require.GreaterOrEqual(t, version, 118)
	bin := filepath.Join(t.TempDir(), "work-admin")
	output, err := exec.CommandContext(t.Context(), "go", "build", "-mod=readonly", "-o", bin, ".").CombinedOutput()
	require.NoError(t, err, string(output))
	for _, name := range slices.Sorted(maps.Keys(cases)) {
		t.Run(name, func(t *testing.T) {
			t.Setenv("GOVERNANCE_TEST_DATABASE_URL", nextRecoveryDatabase(t, base, dsn))
			f := &nextRecoveryFixture{adminFixture: setupAdminFixture(t, bin, true), version: version}
			cases[name](f)
		})
	}
}

func TestNextRecoveryPostgres(t *testing.T) {
	nextRecoverySuite(t, map[string]func(*nextRecoveryFixture){
		"catalog":        testNextRecoveryCatalog,
		"drift":          testNextRecoveryDrift,
		"checkpoint":     testNextRecoveryCheckpoint,
		"old_copy":       testNextRecoveryOldCopy,
		"removed_page":   testNextRecoveryRemovedPage,
		"changed_facts":  testNextRecoveryChangedFacts,
		"missing_record": testNextRecoveryMissingRecord,
		"clone":          testNextRecoveryClone,
	})
}

func testNextRecoveryCatalog(f *nextRecoveryFixture) {
	t := f.t
	report := f.invoke("inventory", nil, true)
	require.Contains(t, report, "next")
	current := report["next"].(doc)
	require.EqualValues(t, f.version, current["version"])
	require.Len(t, current["catalog_sha256"], 64)
	if f.version == 118 {
		require.Equal(t, "legacy", current["state"])
	} else {
		require.Equal(t, "installed", current["state"])
		packages := current["packages"].(doc)
		require.Len(t, packages, f.version-118)
		for v := 119; v <= f.version; v++ {
			row := packages[fmt.Sprint(v)].(doc)
			for _, k := range []string{"package", "state", "incarnation", "rows", "unresolved", "oldest_at", "unknown", "missing_evidence", "byte_difference", "active", "frozen", "pending", "executable", "in_flight", "retained", "reviewer"} {
				require.Contains(t, row, k)
			}
			require.EqualValues(t, f.incarnation, row["incarnation"])
			require.Zero(t, row["missing_evidence"])
			require.Zero(t, row["byte_difference"])
		}
	}
	f.invoke("mode", doc{"mode": "drain"}, true)
	f.invoke("mode", doc{"mode": "off"}, true)
	f.status("off", true)
}

func testNextRecoveryDrift(f *nextRecoveryFixture) {
	t := f.t
	f.invoke("mode", doc{"mode": "drain"}, true)
	for _, tc := range []struct{ damage, repair string }{
		{"UPDATE public.schema_migrations SET version=999", fmt.Sprintf("UPDATE public.schema_migrations SET version=%d", f.version)},
		{"UPDATE public.schema_migrations SET dirty=true", "UPDATE public.schema_migrations SET dirty=false"},
		{"ALTER TABLE public.work_deletion_jobs ADD COLUMN private_raw text", "ALTER TABLE public.work_deletion_jobs DROP COLUMN private_raw"},
		{"ALTER TABLE public.work_operations RENAME CONSTRAINT work_operations_pkey TO damaged_key", "ALTER TABLE public.work_operations RENAME CONSTRAINT damaged_key TO work_operations_pkey"},
		{"ALTER TABLE public.work_mode DISABLE TRIGGER work_mode_guard", "ALTER TABLE public.work_mode ENABLE TRIGGER work_mode_guard"},
		{"ALTER TABLE public.schema_migrations RENAME TO recovery_missing", "ALTER TABLE public.recovery_missing RENAME TO schema_migrations"},
	} {
		f.exec(tc.damage)
		for _, call := range []struct {
			action string
			input  any
		}{{"inventory", nil}, {"mode", doc{"mode": "off"}}, {"restore-checkpoint", nil}} {
			require.Equal(t, "incomplete_inventory", f.invoke(call.action, call.input, false)["error"])
		}
		f.exec(tc.repair)
		f.status("drain", true)
	}
	f.invoke("mode", doc{"mode": "off"}, true)
}

func (f *nextRecoveryFixture) checkpoint() doc {
	t := f.t
	t.Helper()
	checkpoint := f.invoke("restore-checkpoint", nil, true)
	require.Len(t, checkpoint["checkpoint_sha256"], 64)
	require.EqualValues(t, f.incarnation, checkpoint["incarnation"])
	require.EqualValues(t, f.version, checkpoint["version"])
	require.NotEmpty(t, checkpoint["source_lsn"])
	require.NotContains(t, checkpoint, "deployment")
	require.NotContains(t, checkpoint, "tables")
	return checkpoint
}

func (f *nextRecoveryFixture) beginStatement(isolation, checkpoint doc) doc {
	f.t.Helper()
	scope := f.restoreScope(isolation)
	if checkpoint != nil {
		scope["checkpoint_sha256"] = checkpoint["checkpoint_sha256"]
	}
	return f.statement("restore-begin", uuid.NewString(), scope)
}

func (f *nextRecoveryFixture) begin(isolation, checkpoint doc, allowed bool) doc {
	f.t.Helper()
	begin := f.beginStatement(isolation, checkpoint)
	f.invoke("restore-begin", f.signed(begin, "recovery", "reviewer"), allowed)
	f.status("blocked", false)
	return begin
}

func (f *nextRecoveryFixture) finish(begin doc) {
	t := f.t
	t.Helper()
	if f.version >= 127 {
		sync := f.invoke("restore-proof-sync", nil, true)
		require.Equal(t, "blocked", sync["mode"])
		require.False(t, sync["verified"].(bool))
	} else {
		f.invoke("restore-proof-sync", nil, false)
	}
	checks := f.invoke("restore-check", nil, true)
	require.Equal(t, begin["scope"].(doc)["checkpoint_sha256"], checks["checkpoint_sha256"])
	require.Len(t, checks["check_sha256"], 64)
	if f.version >= 119 {
		require.Len(t, checks["next"].(doc)["packages"], f.version-118)
	}
	finish := f.statement("restore-finish", begin["case_ref"].(string), f.finishScope(begin, checks))
	f.invoke("restore-finish", f.signed(finish, "reviewer", "reviewer2"), false)
	f.invoke("restore-finish", f.signed(finish, "recovery", "reviewer"), true)
	f.status("drain", true)
	f.invoke("restore-proof-sync", nil, false)
}

func testNextRecoveryCheckpoint(f *nextRecoveryFixture) {
	t := f.t
	u := f.user()
	op := f.operation(u, "work", "committed")
	older := f.checkpoint()
	f.operation(u, "work", "open")
	current := f.checkpoint()
	require.NotEqual(t, older["checkpoint_sha256"], current["checkpoint_sha256"])
	isolation := f.invoke("restore-isolate", nil, true)
	f.begin(isolation, nil, false)
	f.begin(isolation, older, false)
	for _, bad := range []string{strings.Repeat("0", 64), checksum([]byte("unconfirmed")), "private-raw"} {
		f.begin(isolation, doc{"checkpoint_sha256": bad}, false)
	}
	stmt := f.beginStatement(isolation, current)
	stmt["scope"].(doc)["last_commit_lsn"] = "0/1"
	f.invoke("restore-begin", f.signed(stmt, "recovery", "reviewer"), false)
	before := f.incarnation
	begin := f.begin(isolation, current, true)
	require.Equal(t, before+1, f.incarnation)
	require.Equal(t, 1, f.count("SELECT count(*) FROM public.work_operations WHERE state='committed' AND op_ref=$1", op))
	require.Zero(t, f.count("SELECT count(*) FROM public.work_operations WHERE state='open'"))
	f.finish(begin)
}

func (f *nextRecoveryFixture) switchCopy(dsn string) {
	t := f.t
	t.Helper()
	copyPool, err := pgxpool.New(t.Context(), dsn)
	require.NoError(t, err)
	t.Cleanup(copyPool.Close)
	f.dsn = dsn
	f.db = copyPool
	f.mode()
}

func testNextRecoveryOldCopy(f *nextRecoveryFixture) {
	t := f.t
	u := f.user()
	f.operation(u, "work", "committed")
	old := nextRecoveryDatabase(t, f.db, f.dsn)
	secondOld := nextRecoveryDatabase(t, f.db, f.dsn)
	f.exec("UPDATE public.users SET disabled_at=clock_timestamp() WHERE id=$1", u)
	require.Equal(t, 1, f.count("SELECT count(*) FROM public.work_invalidations WHERE user_id=$1", u))
	source := f.checkpoint()
	var challenge any
	for _, copyDSN := range []string{old, secondOld} {
		f.switchCopy(copyDSN)
		require.Zero(t, f.count("SELECT count(*) FROM public.work_invalidations WHERE user_id=$1", u))
		isolation := f.invoke("restore-isolate", nil, true)
		require.NotEqual(t, challenge, isolation["isolation_ref"])
		challenge = isolation["isolation_ref"]
		require.Equal(t, "unverified", isolation["source_state"])
		f.begin(isolation, source, false)
		f.invoke("restore-check", nil, false)
		f.invoke("mode", doc{"mode": "on"}, false)
		f.status("blocked", false)
		f.db.Close()
	}
}

func testNextRecoveryRemovedPage(f *nextRecoveryFixture) {
	u := f.user()
	f.operation(u, "work", "committed")
	job := f.job("2 days")
	f.exec("UPDATE public.work_deletion_jobs SET completed_at=clock_timestamp(),locator=NULL,receipt='private-raw' WHERE id=$1", job)
	checkpoint := f.checkpoint()
	f.exec("DELETE FROM public.work_deletion_jobs WHERE id=$1", job)
	isolation := f.invoke("restore-isolate", nil, true)
	f.begin(isolation, checkpoint, false)
}

func testNextRecoveryChangedFacts(f *nextRecoveryFixture) {
	t := f.t
	u := f.user()
	op := f.operation(u, "work", "committed")
	checkpoint := f.checkpoint()
	isolation := f.invoke("restore-isolate", nil, true)
	before := f.incarnation
	f.exec(`UPDATE public.work_operations SET result='{"outcome":"different"}' WHERE op_ref=$1`, op)
	f.begin(isolation, checkpoint, false)
	require.Equal(t, before, f.incarnation)
}

func testNextRecoveryMissingRecord(f *nextRecoveryFixture) {
	t := f.t
	checkpoint := f.checkpoint()
	files, err := filepath.Glob(filepath.Join(f.root, "checkpoint-*.json"))
	require.NoError(t, err)
	require.Len(t, files, 1)
	raw, err := os.ReadFile(files[0])
	require.NoError(t, err)
	require.NotContains(t, string(raw), "private-raw")
	isolation := f.invoke("restore-isolate", nil, true)
	require.NoError(t, os.Rename(files[0], files[0]+".absent"))
	f.begin(isolation, checkpoint, false)
	require.NoError(t, os.Rename(files[0]+".absent", files[0]))
	require.NoError(t, os.WriteFile(files[0], encoded(t, doc{"private": "private-raw"}), 0600))
	f.begin(isolation, checkpoint, false)
	require.NoError(t, os.WriteFile(files[0], raw, 0600))
	f.begin(isolation, checkpoint, true)
	f.invoke("restore-check", nil, true)
	require.NoError(t, os.Remove(files[0]))
	f.invoke("restore-check", nil, false)
	f.status("blocked", false)
}

func testNextRecoveryClone(f *nextRecoveryFixture) {
	t := f.t
	u := f.user()
	f.operation(u, "work", "committed")
	f.operation(u, "work", "open")
	f.exec("UPDATE public.users SET disabled_at=clock_timestamp() WHERE id=$1", u)
	source := f.checkpoint()
	old := nextRecoveryDatabase(t, f.db, f.dsn)
	f.switchCopy(old)
	isolation := f.invoke("restore-isolate", nil, true)
	begin := f.begin(isolation, source, true)
	f.finish(begin)
	require.Equal(t, 1, f.count("SELECT count(*) FROM public.work_accounts WHERE user_id=$1 AND NOT eligible", u))
	require.Equal(t, 1, f.count("SELECT count(*) FROM public.work_operations WHERE state='committed'"))
	require.Zero(t, f.count("SELECT count(*) FROM public.work_operations WHERE state='open'"))
}

func TestNextRecoveryCLI(t *testing.T) {
	for _, action := range []string{"restore-checkpoint", "restore-proof-sync", "next-mode", "next-retire", "next-member", "next-custody", "next-delegation", "next-delegation-stop"} {
		t.Run(action, func(t *testing.T) {
			var out, diagnostic strings.Builder
			status := run(t.Context(), []string{action}, strings.NewReader("private-raw"), &out, &diagnostic, func(string) string { return "" })
			require.Equal(t, 2, status)
			require.Empty(t, out.String())
			require.JSONEq(t, `{"error":"configuration_required"}`, diagnostic.String())
			require.True(t, json.Valid([]byte(diagnostic.String())))
			diagnostic.Reset()
			status = run(t.Context(), []string{"--help"}, strings.NewReader(""), &out, &diagnostic, func(string) string { return "" })
			require.Zero(t, status)
			require.Equal(t, 1, strings.Count(out.String(), "\n  "+action+" "))
		})
	}
}
