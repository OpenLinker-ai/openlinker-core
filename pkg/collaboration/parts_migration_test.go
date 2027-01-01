package collaboration

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func TestPartsMigrationAndGuards(t *testing.T) {
	dsn := os.Getenv("PARTS_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires disposable PostgreSQL via PARTS_TEST_DATABASE_URL")
	}
	ctx := t.Context()
	pool, err := pgxpool.New(ctx, dsn)
	require.NoError(t, err)
	defer pool.Close()
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	_, source, _, ok := runtime.Caller(0)
	require.True(t, ok)
	load := func(direction string) string {
		body, err := os.ReadFile(filepath.Join(filepath.Dir(source), "../../migrations/115_work_parts."+direction+".sql"))
		require.NoError(t, err)
		return strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(string(body)), "BEGIN;"), "COMMIT;")
	}
	up, down := load("up"), load("down")
	exec := func(sql string, args ...any) {
		t.Helper()
		_, err := tx.Exec(ctx, sql, args...)
		require.NoError(t, err)
	}
	reject := func(sql string, args ...any) {
		t.Helper()
		sub, err := tx.Begin(ctx)
		require.NoError(t, err)
		_, err = sub.Exec(ctx, sql, args...)
		require.Error(t, err)
		require.NoError(t, sub.Rollback(ctx))
	}
	var installed bool
	require.NoError(t, tx.QueryRow(ctx, "SELECT to_regclass('public.work_parts') IS NOT NULL").Scan(&installed))
	if !installed {
		exec(up)
		exec(down)
		exec(up)
	}
	for _, table := range []string{"work_parts", "part_children", "part_links", "part_candidates", "assembly_drafts", "assembly_selections", "inclusions", "part_delivery_authors", "work_comments", "work_comment_mentions"} {
		var name string
		require.NoError(t, tx.QueryRow(ctx, "SELECT to_regclass($1)::text", table).Scan(&name))
		require.Equal(t, table, name)
	}
	newItem := func() (string, string) {
		t.Helper()
		item, owner, lead := uuid.NewString(), uuid.NewString(), uuid.NewString()
		exec("INSERT INTO work_items(id,item_code,owner_id,state,mode,policy,brief,brief_ref) VALUES($1,$2,$3,'working','request','assignable','{}',$2)", item, uuid.NewString(), owner)
		for _, term := range []struct{ id, user, slot string }{{uuid.NewString(), owner, "O"}, {lead, uuid.NewString(), "L"}} {
			exec("INSERT INTO work_terms(id,item_id,user_id,epoch,slot,term_code,person_ref,from_seq) VALUES($1,$2,$3,1,$4,$5,$6,1)", term.id, item, term.user, term.slot, uuid.NewString(), uuid.NewString())
		}
		return item, lead
	}
	parent, lead := newItem()
	other, wrongLead := newItem()
	part := uuid.NewString()
	const slot = "INSERT INTO work_parts(id,item_id,position,required,criterion_ids,requirement) VALUES($1,$2,$3,true,$4,'checked')"
	exec(slot, part, parent, 1, `["K1"]`)
	reject(slot, uuid.NewString(), parent, 1, `["K2"]`)
	reject(slot, uuid.NewString(), parent, 2, `[]`)
	reject(slot, uuid.NewString(), parent, 11, `["K1"]`)
	reject("UPDATE work_parts SET generation=0 WHERE id=$1", part)
	reject("INSERT INTO part_links(parent_id,part_id,generation,coordinator_term,child_id,incarnation,invite_epoch) VALUES($1,$2,1,$3,$4,1,1)", parent, part, wrongLead, other)
	reject("INSERT INTO part_links(parent_id,part_id,generation,coordinator_term,child_id,incarnation,invite_epoch) VALUES($1,$2,1,$3,$1,1,1)", parent, part, lead)
	reject(down)
	require.NoError(t, tx.QueryRow(ctx, "SELECT id::text FROM work_parts WHERE id=$1", part).Scan(&part))
	require.NoError(t, tx.Rollback(ctx))
	require.ErrorIs(t, tx.Rollback(ctx), pgx.ErrTxClosed)
}
