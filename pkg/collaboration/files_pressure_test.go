package collaboration

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

func TestFilesBoundedDiskPressure(t *testing.T) {
	if os.Getenv("WORK_TEST_BOUNDED_STORAGE") != "1" {
		t.Skip("requires the disposable storage fixture in make collaboration-backend-check")
	}
	f := filesNewFixture(t)
	require.Equal(t, 1, f.count(`SELECT count(*) FROM pg_catalog.pg_tablespace WHERE current_database()='ol_v3_files'
        AND spcname='ol_v3_pressure' AND pg_catalog.pg_tablespace_location(oid)='/var/lib/postgresql/pressure'`))
	payload := []byte("synthetic-pressure-data")
	fid := f.upload(payload)
	require.NoError(t, RunFileScans(t.Context(), f.pool))
	f.submit(fid)
	c := f.command(f.owner)
	defer c.tx.Rollback(context.Background())
	item, err := c.item(f.itemID)
	require.NoError(t, err)
	var object, job string
	require.NoError(t, c.tx.QueryRow(c.ctx, `SELECT e.locator::text,e.id::text FROM work_file_erasure e
        JOIN work_files f ON f.object_id=e.locator WHERE f.id=$1`, fid).Scan(&object, &job))
	inventory := func() governanceInventory {
		t.Helper()
		totals, _, err := governanceCounts(c.ctx, c.tx)
		require.NoError(t, err)
		return totals
	}
	initial := inventory()
	filesExec(t, c.tx, `CREATE UNLOGGED TABLE public.ol_v3_erasure_pad(payload text NOT NULL)
        WITH(autovacuum_enabled=false) TABLESPACE ol_v3_pressure`)
	filesExec(t, c.tx, `ALTER TABLE public.ol_v3_erasure_pad ALTER COLUMN payload SET STORAGE PLAIN`)
	const fill = `INSERT INTO public.ol_v3_erasure_pad SELECT repeat('x',6000) FROM generate_series(1,1024)`
	err = pgx.BeginFunc(c.ctx, c.tx, func(tx pgx.Tx) error {
		_, e := tx.Exec(c.ctx, fill)
		return e
	})
	var full *pgconn.PgError
	require.ErrorAs(t, err, &full)
	require.Equal(t, "53100", full.Code)
	filesExec(t, c.tx, `CREATE FUNCTION pg_temp.erase_pressure() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN `+fill+`; RETURN OLD; END; $$`)
	filesExec(t, c.tx, fmt.Sprintf(`CREATE TRIGGER ol_v3_erasure_probe BEFORE DELETE ON public.work_file_chunks
        FOR EACH ROW WHEN (OLD.object_id='%s') EXECUTE FUNCTION pg_temp.erase_pressure()`, object))
	for i, delay := range []time.Duration{time.Minute, 5 * time.Minute, 30 * time.Minute, 6 * time.Hour} {
		var start, next, end time.Time
		require.NoError(t, c.tx.QueryRow(c.ctx, "SELECT clock_timestamp()").Scan(&start))
		if i == 0 {
			require.NoError(t, c.governanceClose(item, true))
		} else {
			filesExec(t, c.tx, `UPDATE work_file_erasure SET next_at=clock_timestamp() WHERE id=$1`, job)
			require.NoError(t, fileErase(c, object))
		}
		var pending bool
		require.NoError(t, c.tx.QueryRow(c.ctx, `SELECT next_at,clock_timestamp(),
            locator=$2 AND reserved_bytes=$3 AND attempts=$4 AND requested_at IS NOT NULL
            AND completed_at IS NULL AND removed_bytes IS NULL AND removed_chunks IS NULL
            AND NOT EXISTS (SELECT 1 FROM work_items WHERE id=$5)
            AND NOT EXISTS (SELECT 1 FROM work_files WHERE id=$6)
            AND NOT EXISTS (SELECT 1 FROM work_delivery_files WHERE file_id=$6)
            AND EXISTS (SELECT 1 FROM work_file_chunks WHERE object_id=$2)
            FROM work_file_erasure WHERE id=$1`, job, object, len(payload), i+1, f.itemID, fid).Scan(&next, &end, &pending))
		require.True(t, pending)
		require.False(t, next.Before(start.Add(delay)))
		require.False(t, next.After(end.Add(delay)))
	}
	pending := inventory()
	require.Equal(t, initial["overdue_deletions"].Count, pending["overdue_deletions"].Count)
	filesExec(t, c.tx, `UPDATE work_file_erasure SET requested_at=clock_timestamp()-interval '25 hours' WHERE id=$1`, job)
	overdue := inventory()
	require.Equal(t, pending["overdue_deletions"].Count+1, overdue["overdue_deletions"].Count)
	require.GreaterOrEqual(t, overdue["overdue_deletions"].OldestSeconds, int64(25*3600))
	filesExec(t, c.tx, `DROP TRIGGER ol_v3_erasure_probe ON public.work_file_chunks`)
	filesExec(t, c.tx, `UPDATE work_file_erasure SET next_at=clock_timestamp() WHERE id=$1`, job)
	require.NoError(t, fileErase(c, object))
	require.NoError(t, fileErase(c, object))
	gone := inventory()
	require.Equal(t, pending["overdue_deletions"].Count, gone["overdue_deletions"].Count)
	require.Equal(t, pending["deletion_receipts"].Count+1, gone["deletion_receipts"].Count)
	var erased bool
	require.NoError(t, c.tx.QueryRow(c.ctx, `SELECT NOT EXISTS(SELECT 1 FROM work_file_chunks WHERE object_id=$1)
        AND EXISTS (SELECT 1 FROM work_file_erasure WHERE id=$2 AND locator IS NULL AND attempts=5
        AND removed_bytes=$3 AND removed_chunks=1 AND completed_at IS NOT NULL)`, object, job, len(payload)).Scan(&erased))
	require.True(t, erased)
	t.Log("Y18-b pressure_mib=4 sqlstate=53100 retry_seconds=60,300,1800,21600 overdue_delta=1 removed_chunks=1 receipts_delta=1")
}
