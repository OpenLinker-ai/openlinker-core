package collaboration

import (
	"bytes"
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func filesPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("FILES_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires an isolated PostgreSQL database migrated through 116 via FILES_TEST_DATABASE_URL")
	}
	pool, err := pgxpool.New(t.Context(), dsn)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	var name string
	require.NoError(t, pool.QueryRow(t.Context(), "SELECT current_database()").Scan(&name))
	require.True(t, strings.HasSuffix(name, "_files") || strings.HasSuffix(name, "_test"), "use an isolated files database")
	return pool
}

func filesTx(t *testing.T, pool *pgxpool.Pool) pgx.Tx {
	t.Helper()
	tx, err := pool.Begin(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	return tx
}

func filesExec(t *testing.T, tx pgx.Tx, sql string, args ...any) {
	t.Helper()
	_, err := tx.Exec(t.Context(), sql, args...)
	require.NoError(t, err)
}

func filesRejectSQL(t *testing.T, tx pgx.Tx, sql string, args ...any) {
	t.Helper()
	sub, err := tx.Begin(t.Context())
	require.NoError(t, err)
	_, err = sub.Exec(t.Context(), sql, args...)
	if err == nil {
		_, err = sub.Exec(t.Context(), "SET CONSTRAINTS ALL IMMEDIATE")
	}
	require.Error(t, err, "invalid database write succeeded")
	require.NoError(t, sub.Rollback(t.Context()))
}

func filesSeedItem(t *testing.T, tx pgx.Tx) (string, string, string, string, string) {
	t.Helper()
	owner, actor, reviewer := workTestUser(t, tx), workTestUser(t, tx), workTestUser(t, tx)
	itemID, lead := uuid.NewString(), uuid.NewString()
	filesExec(t, tx, `INSERT INTO work_items(id,item_code,owner_id,brief,brief_ref)
	VALUES ($1,$2,$3,'{"title":"synthetic","criteria":[{"id":"K1","text":"evidence"},{"id":"K2","text":"optional"}]}',$2)`, itemID, "I"+itemID, owner)
	for _, seat := range []struct{ slot, term, user string }{{"O", uuid.NewString(), owner}, {"L", lead, actor}, {"R1", uuid.NewString(), reviewer}} {
		filesExec(t, tx, `INSERT INTO work_terms(id,item_id,slot,user_id,epoch,term_code,person_ref,from_seq)
		VALUES ($1,$2,$3,$4,1,$5,$6,1)`, seat.term, itemID, seat.slot, seat.user, uuid.NewString(), uuid.NewString())
	}
	filesExec(t, tx, `UPDATE work_items SET state='working',mode='request',policy='assignable',published_at=clock_timestamp(),
	extensions='{"file_requirements":[{"criterion_id":"K1","min_count":1}]}' WHERE id=$1`, itemID)
	return itemID, lead, actor, reviewer, owner
}

const filesTestInsert = `INSERT INTO work_files(id,item_id,lead_term,target_version,criterion_id,name,media_type,byte_size,sha256,expires_at,upload_until,object_id)
	VALUES($1,$2,$3,1,'K1','test.txt','text/plain',$4,$5,clock_timestamp()+interval '10 days',clock_timestamp()+interval '50 minutes',$6)`

func TestFilesDatabaseInvariants(t *testing.T) {
	pool := filesPool(t)
	tx := filesTx(t, pool)
	itemID, lead, _, _, _ := filesSeedItem(t, tx)
	_, anotherLead, _, _, _ := filesSeedItem(t, tx)
	payload := bytes.Repeat([]byte{'z'}, (1<<20)+1)
	sum := filesTestHash(payload)
	const addChunk = `INSERT INTO work_file_chunks(object_id,upload_generation,chunk_index,content) VALUES ($1,1,$2,$3)`
	fileID, objectID := uuid.NewString(), uuid.NewString()
	filesRejectSQL(t, tx, filesTestInsert, fileID, itemID, anotherLead, len(payload), sum, objectID)
	for _, size := range []int{0, -1, (10 << 20) + 1} {
		filesRejectSQL(t, tx, filesTestInsert, fileID, itemID, lead, size, sum, objectID)
	}
	filesExec(t, tx, filesTestInsert, fileID, itemID, lead, len(payload), sum, objectID)
	filesRejectSQL(t, tx, `UPDATE work_items SET extensions='{}' WHERE id=$1`, itemID)
	filesRejectSQL(t, tx, `UPDATE work_files SET name='other.txt' WHERE id=$1`, fileID)
	filesRejectSQL(t, tx, `UPDATE work_files SET expires_at=expires_at+interval '1 day' WHERE id=$1`, fileID)
	filesRejectSQL(t, tx, `UPDATE work_files SET status='ready' WHERE id=$1`, fileID)
	filesRejectSQL(t, tx, `UPDATE work_files SET status='uploaded',version=version+1 WHERE id=$1`, fileID)
	filesRejectSQL(t, tx, addChunk, objectID, 1, payload[1<<20:])
	filesRejectSQL(t, tx, addChunk, objectID, 0, payload[:1])
	filesRejectSQL(t, tx, addChunk, objectID, 0, payload)
	filesExec(t, tx, addChunk, objectID, 0, payload[:1<<20])
	filesRejectSQL(t, tx, addChunk, objectID, 0, payload[:1<<20])
	filesRejectSQL(t, tx, `UPDATE work_file_chunks SET content='changed' WHERE object_id=$1`, objectID)
	filesRejectSQL(t, tx, `DELETE FROM work_file_chunks WHERE object_id=$1`, objectID)
	filesRejectSQL(t, tx, `DELETE FROM work_files WHERE id=$1`, fileID)
	filesExec(t, tx, addChunk, objectID, 1, payload[1<<20:])
	filesExec(t, tx, `UPDATE work_files SET status='uploaded',version=version+1 WHERE id=$1`, fileID)
	var count int
	require.NoError(t, tx.QueryRow(t.Context(), `SELECT count(*) FROM work_file_chunks WHERE object_id=$1`, objectID).Scan(&count))
	require.Equal(t, 2, count)
	filesRejectSQL(t, tx, `UPDATE work_files SET status='reserved',version=version+1 WHERE id=$1`, fileID)
	filesRejectSQL(t, tx, `UPDATE work_files SET target_version=2 WHERE id=$1`, fileID)
}

func TestFilesMigrationHasUsableIndexesAndGuards(t *testing.T) {
	pool := filesPool(t)
	tx := filesTx(t, pool)
	for _, name := range []string{"work_files", "work_file_chunks", "work_delivery_files", "work_file_erasure", "work_file_limits"} {
		var table *string
		require.NoError(t, tx.QueryRow(t.Context(), "SELECT to_regclass($1)::text", name).Scan(&table))
		require.NotNil(t, table, "missing %s", name)
		var invalid int
		require.NoError(t, tx.QueryRow(t.Context(), `SELECT count(*) FROM pg_index WHERE indrelid=to_regclass($1) AND NOT (indisready AND indisvalid)`, name).Scan(&invalid))
		require.Zero(t, invalid)
	}
	var count int
	require.NoError(t, tx.QueryRow(t.Context(), `SELECT count(*) FROM pg_trigger WHERE tgrelid='work_files'::regclass AND NOT tgisinternal AND tgenabled='O'`).Scan(&count))
	require.Positive(t, count)
}

func TestFilesReservationRollbackAndCleanup(t *testing.T) {
	pool := filesPool(t)
	tx := filesTx(t, pool)
	ctx := t.Context()
	itemID, lead, _, _, _ := filesSeedItem(t, tx)
	const mb = 1 << 20
	for idx := 0; idx < 5; idx++ {
		filesExec(t, tx, filesTestInsert, uuid.NewString(), itemID, lead, 5*mb, filesTestHash([]byte{byte(idx)}), uuid.NewString())
	}
	filesRejectSQL(t, tx, filesTestInsert, uuid.NewString(), itemID, lead, 1, filesTestHash([]byte("x")), uuid.NewString())
	var fID, objectID string
	require.NoError(t, tx.QueryRow(ctx, `SELECT id::text,object_id::text FROM work_files WHERE item_id=$1 ORDER BY id LIMIT 1`, itemID).Scan(&fID, &objectID))
	filesExec(t, tx, `INSERT INTO work_file_chunks(object_id,upload_generation,chunk_index,content) VALUES($1,1,0,$2)`, objectID, bytes.Repeat([]byte{'a'}, mb))
	var now time.Time
	require.NoError(t, tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now))
	filesExec(t, tx, `UPDATE work_files SET status='canceled',version=version+1,closed_at=$2 WHERE id=$1`, fID, now)
	filesRejectSQL(t, tx, `UPDATE work_files SET status='reserved',version=version+1,closed_at=NULL WHERE id=$1`, fID)
	var waiting int
	require.NoError(t, tx.QueryRow(ctx, `SELECT count(*) FROM work_file_erasure WHERE locator=$1 AND completed_at IS NULL`, objectID).Scan(&waiting))
	require.Equal(t, 1, waiting)
}

func TestFilesMandatoryRequirementIsDeferred(t *testing.T) {
	pool := filesPool(t)
	tx := filesTx(t, pool)
	itemID, lead, _, _, _ := filesSeedItem(t, tx)
	sub, err := tx.Begin(t.Context())
	require.NoError(t, err)
	filesExec(t, sub, `INSERT INTO work_deliveries(id,item_id,lead_term,version,summary,findings,manifest_ref,brief_ref,receipt_ref,files)
	SELECT $1,id,$2,next_version,'empty','[]','manifest',brief_ref,$3,'[]' FROM work_items WHERE id=$4`, uuid.NewString(), lead, uuid.NewString(), itemID)
	_, err = sub.Exec(t.Context(), `SET CONSTRAINTS work_delivery_files_required IMMEDIATE`)
	require.ErrorContains(t, err, "file requirement")
	require.NoError(t, sub.Rollback(t.Context()))
}
