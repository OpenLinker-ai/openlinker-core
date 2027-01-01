package collaboration

import (
	"bytes"
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func (f *filesFixture) upload(data []byte) string {
	f.t.Helper()
	fid := f.reserve(data, "text/plain", filesTestHash(data))
	for off := 0; off < len(data); off += fileChunkBytes {
		f.put(fid, off/fileChunkBytes, data[off:min(len(data), off+fileChunkBytes)], true)
	}
	require.Equal(f.t, "scanning", str(f.finish(fid, false, true), "status"))
	return fid
}

func TestFilesFileGuardRequiresOriginalTerm(t *testing.T) {
	f := filesNewFixture(t)
	c := f.command(f.user)
	c.kind = "file.reserve"
	c.opRef = id()
	c.itemID = f.itemID
	c.termID = id()
	require.Error(t, fileGuard(c, nil))
	c.termID = f.lead
	c.itemID = id()
	require.Error(t, fileGuard(c, nil))
	c.itemID = f.itemID
	require.NoError(t, fileGuard(c, nil))
}

func TestFilesCallbackIdentityAndCancellation(t *testing.T) {
	f := filesNewFixture(t)
	ctx := t.Context()
	require.NoError(t, RunFileScans(ctx, f.pool))
	fid := f.upload([]byte("claim"))
	job, err := fileClaimScan(ctx, f.pool)
	require.NoError(t, err)
	require.NotNil(t, job)
	require.Equal(t, fid, job.fileID)
	verdict, err := fileInspectObject(ctx, f.pool, job)
	require.NoError(t, err)
	require.True(t, verdict)
	for _, change := range []func(*fileScanJob){
		func(j *fileScanJob) { j.claim = id() },
		func(j *fileScanJob) { j.fileID = id() },
		func(j *fileScanJob) { j.objectID = id() },
		func(j *fileScanJob) { j.hash = filesTestHash([]byte("other")) },
		func(j *fileScanJob) { j.version++ },
		func(j *fileScanJob) { j.generation++ },
		func(j *fileScanJob) { j.modeEpoch++ },
		func(j *fileScanJob) { j.incarnation++ },
		func(j *fileScanJob) { j.size++ },
		func(j *fileScanJob) { j.mediaType = "image/png" },
	} {
		copy := *job
		change(&copy)
		require.NoError(t, fileApplyScan(ctx, f.pool, &copy, true))
		require.Equal(t, "scanning", str(f.getFile(fid), "status"))
	}
	f.finish(fid, true, true)
	require.NoError(t, fileApplyScan(ctx, f.pool, job, verdict))
	require.Equal(t, "canceled", str(f.getFile(fid), "status"))
	fid = f.upload([]byte("new claim"))
	job, err = fileClaimScan(ctx, f.pool)
	require.NoError(t, err)
	require.NotNil(t, job)
	require.Equal(t, fid, job.fileID)
	_, err = f.pool.Exec(ctx, "UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", f.user)
	require.NoError(t, err)
	require.NoError(t, fileApplyScan(ctx, f.pool, job, true))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_files WHERE id=$1 AND status='canceled' AND released_at IS NOT NULL", fid))
}

func TestFilesCleanupFailureDoesNotReleaseQuota(t *testing.T) {
	f := filesNewFixture(t)
	p := []byte("pending erasure")
	fid := f.reserve(p, "text/plain", filesTestHash(p))
	f.put(fid, 0, p, true)
	c := f.command(f.user)
	defer c.tx.Rollback(context.Background())
	i, err := c.item(f.itemID)
	require.NoError(t, err)
	r, err := fileOwned(c, i, i.seat("L"), fid, true)
	require.NoError(t, err)
	var jobID string
	require.NoError(t, c.tx.QueryRow(c.ctx, "SELECT id::text FROM work_file_erasure WHERE locator=$1", r.ObjectID).Scan(&jobID))
	filesExec(t, c.tx, `CREATE FUNCTION pg_temp.fail_file_removal() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'synthetic removal failure'; END; $$`)
	filesExec(t, c.tx, fmt.Sprintf(`CREATE TRIGGER test_work_file_removal BEFORE DELETE ON work_file_chunks
		FOR EACH ROW WHEN (OLD.object_id='%s') EXECUTE FUNCTION pg_temp.fail_file_removal()`, r.ObjectID))
	for n, delay := range []time.Duration{time.Minute, 5 * time.Minute, 30 * time.Minute, 6 * time.Hour, 6 * time.Hour} {
		if n == 0 {
			require.NoError(t, fileCloseUpload(c, r, "canceled"))
		} else {
			filesExec(t, c.tx, "UPDATE work_file_erasure SET next_at=clock_timestamp() WHERE id=$1", jobID)
			require.NoError(t, fileTick(c))
		}
		var seconds float64
		var attempts int
		require.NoError(t, c.tx.QueryRow(c.ctx, `SELECT e.attempts,extract(epoch from e.next_at-clock_timestamp())::float8
			FROM work_file_erasure e JOIN work_files f ON f.object_id=e.locator JOIN work_file_chunks ch ON ch.object_id=e.locator
			WHERE e.id=$1 AND f.status='canceled' AND f.released_at IS NULL AND e.completed_at IS NULL`, jobID).Scan(&attempts, &seconds))
		require.Equal(t, n+1, attempts)
		require.InDelta(t, delay.Seconds(), seconds, 3)
		require.NoError(t, fileTick(c))
	}
	filesExec(t, c.tx, "DROP TRIGGER test_work_file_removal ON work_file_chunks")
	filesExec(t, c.tx, "UPDATE work_file_erasure SET next_at=clock_timestamp() WHERE id=$1", jobID)
	require.NoError(t, fileTick(c))
	require.NoError(t, fileTick(c))
	var done bool
	require.NoError(t, c.tx.QueryRow(c.ctx, `SELECT e.locator IS NULL AND e.completed_at IS NOT NULL AND e.attempts=6
		AND e.removed_bytes=$2 AND e.removed_chunks=1 AND f.released_at IS NOT NULL
		AND NOT EXISTS (SELECT 1 FROM work_file_chunks WHERE object_id=f.object_id)
		FROM work_file_erasure e,work_files f WHERE e.id=$1 AND f.id=$3`, jobID, len(p), fid).Scan(&done))
	require.True(t, done)
}

func TestFilesConcurrentChunkIdentity(t *testing.T) {
	for _, same := range []bool{true, false} {
		t.Run(strconv.FormatBool(same), func(t *testing.T) {
			f := filesNewFixture(t)
			a, b := []byte("part1"), []byte("part2")
			if same {
				b = a
			}
			fid := f.reserve(a, "text/plain", filesTestHash(a))
			start, out := make(chan struct{}), make(chan error, 2)
			for _, body := range [][]byte{a, b} {
				c := f.command(f.user)
				c.kind, c.condition = "file.chunk", "C1"
				c.target["file_id"], c.target["index"] = fid, "0"
				c.http = filesTestHTTP("0", body)
				var err error
				c.input, err = fileChunkInput(c.http, c.condition)
				require.NoError(t, err)
				go func(c *command) {
					<-start
					_, err := filePutChunk(c)
					if err == nil {
						err = c.tx.Commit(c.ctx)
					} else {
						_ = c.tx.Rollback(context.Background())
					}
					out <- err
				}(c)
			}
			close(start)
			x, y := <-out, <-out
			if same {
				require.NoError(t, x)
				require.NoError(t, y)
			} else {
				if y == nil {
					x, y = y, x
				}
				require.NoError(t, x)
				require.Error(t, y)
				require.Equal(t, 409, knownProblem(y).status)
			}
			require.Equal(t, 1, f.count("SELECT count(*) FROM work_file_chunks ch JOIN work_files f USING(object_id) WHERE f.id=$1", fid))
			require.Equal(t, int64(2), num(f.getFile(fid), "version"))
		})
	}
}

func TestFilesFiveObjectsAtLimit(t *testing.T) {
	f := filesNewFixture(t)
	var refs []any
	var size int
	for n, mb := range []int{10, 10, 3, 1, 1} {
		data := bytes.Repeat([]byte{byte('A' + n)}, mb<<20)
		fid := f.upload(data)
		require.NoError(t, RunFileScans(t.Context(), f.pool))
		info := f.getFile(fid)
		size += len(data)
		require.Equal(t, "ready", str(info, "status"))
		require.Len(t, info["received"], mb)
		refs = append(refs, M{"file_id": fid, "version": info["version"], "criterion_id": "K1"})
		if n == 2 {
			c := f.command(f.user)
			c.condition = "J1"
			c.input = M{"lead_term": f.lead, "target_version": int64(1), "criterion_id": "K1", "name": "over", "media_type": "text/plain",
				"size": int64(2<<20 + 1), "sha256": filesTestHash(data), "expires_at": c.now.Add(8 * day).Format(time.RFC3339Nano)}
			_, err := fileReserve(c)
			require.Error(t, err)
			require.Equal(t, 413, knownProblem(err).status)
			require.NoError(t, c.tx.Rollback(c.ctx))
		}
	}
	c := f.command(f.user)
	i, err := c.item(f.itemID)
	require.NoError(t, err)
	preview, err := fileDelivery(c, i, M{"extensions": M{"files": refs}}, "")
	require.NoError(t, err)
	require.Len(t, list(preview, "files"), 5)
	require.Equal(t, fileMaxTotal, size)
	require.NoError(t, c.tx.Rollback(c.ctx))
	require.Equal(t, size, f.count("SELECT sum(octet_length(content)) FROM work_file_chunks ch JOIN work_files f USING(object_id) WHERE f.item_id=$1", f.itemID))
	for _, r := range refs {
		f.finish(str(r.(M), "file_id"), true, true)
	}
	require.Zero(t, f.count("SELECT count(*) FROM work_file_chunks ch JOIN work_files f USING(object_id) WHERE f.item_id=$1", f.itemID))
}

func TestFilesFinishingOnlyReplacesOutstandingRequirements(t *testing.T) {
	f := filesNewFixture(t)
	reserve := func(criterion, feature string, ok bool) string {
		t.Helper()
		result := f.run(f.user, fileReserve, func(c *command) {
			c.kind, c.condition = "file.reserve", "J1"
			c.extensions["files"] = feature
			c.input = M{"lead_term": f.lead, "target_version": int64(1), "criterion_id": criterion, "name": "file", "media_type": "text/plain",
				"size": int64(1), "sha256": filesTestHash([]byte("x")), "expires_at": c.now.Add(8 * day).Format(time.RFC3339Nano)}
		}, ok)
		return str(result, "file_id")
	}
	reserve("K2", "finishing", false)
	reserve("K1", "disabled", false)
	fid := reserve("K1", "finishing", true)
	reserve("K1", "finishing", false)
	f.finish(fid, true, true)
	fid = reserve("K1", "finishing", true)
	f.put(fid, 0, []byte("x"), true)
	f.finish(fid, false, true)
	require.NoError(t, RunFileScans(t.Context(), f.pool))
	optional := f.upload([]byte("optional"))
	require.NoError(t, RunFileScans(t.Context(), f.pool))
	c := f.command(f.user)
	i, err := c.item(f.itemID)
	require.NoError(t, err)
	refs := []any{M{"file_id": fid, "version": int64(4), "criterion_id": "K1"}, M{"file_id": optional, "version": int64(4), "criterion_id": "K1"}}
	c.extensions["files"] = "finishing"
	_, err = fileDelivery(c, i, M{"extensions": M{"files": refs}}, "")
	require.Error(t, err)
	_, err = fileDelivery(c, i, M{"extensions": M{"files": refs[:1]}}, "")
	require.NoError(t, err)
	c.extensions["files"] = "disabled"
	_, err = fileDelivery(c, i, M{"extensions": M{"files": refs[:1]}}, "")
	require.Error(t, err)
	_, err = fileDelivery(c, i, M{"extensions": M{}}, "")
	require.Error(t, err)
	require.NoError(t, c.tx.Rollback(c.ctx))
}

func TestFilesTickProjectsDefiniteLossOnce(t *testing.T) {
	f := filesNewFixture(t)
	fid := f.upload([]byte("lost before the next read"))
	require.NoError(t, RunFileScans(t.Context(), f.pool))
	d := f.submit(fid)
	_, err := f.pool.Exec(t.Context(), "UPDATE work_files SET availability='missing' WHERE id=$1", fid)
	require.NoError(t, err)
	for n := 0; n < 2; n++ {
		c := f.command("")
		c.normalizing = true
		require.NoError(t, fileTick(c))
		require.NoError(t, c.tx.Commit(c.ctx))
	}
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_reviews WHERE delivery_id=$1 AND status='void' AND void_reason='file_unavailable'", d))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_events WHERE item_id=$1 AND kind='normalized'", f.itemID))
	require.Zero(t, f.count("SELECT count(*) FROM work_file_chunks ch JOIN work_files f USING(object_id) WHERE f.id=$1", fid))
}

func TestFilesCompletionStorageWaitCanRetry(t *testing.T) {
	f := filesNewFixture(t)
	data := []byte("bounded completion read")
	fid := f.reserve(data, "text/plain", filesTestHash(data))
	f.put(fid, 0, data, true)
	c := f.command(f.user)
	defer c.tx.Rollback(context.Background())
	c.target["file_id"] = fid
	c.kind, c.condition = "file.complete", "U2"
	c.input = M{"upload_generation": int64(1)}
	reader := filesTx(t, f.pool)
	filesExec(t, reader, "LOCK TABLE work_file_chunks IN ACCESS EXCLUSIVE MODE")
	ctx, cancel := context.WithTimeout(c.ctx, 6*time.Second)
	defer cancel()
	c.ctx = ctx
	start := time.Now()
	_, err := fileComplete(c)
	require.Error(t, err)
	require.NotNil(t, knownProblem(err))
	require.Equal(t, 503, knownProblem(err).status)
	require.Less(t, time.Since(start), 5*time.Second)
	require.NoError(t, reader.Rollback(context.Background()))
	require.NoError(t, c.tx.Rollback(context.Background()))
	require.Equal(t, "uploaded", str(f.getFile(fid), "status"))
	require.Equal(t, "scanning", str(f.finish(fid, false, true), "status"))
	require.NoError(t, RunFileScans(t.Context(), f.pool))
	require.Equal(t, "ready", str(f.getFile(fid), "status"))
}

func TestFilesUploadAndScanDeadlines(t *testing.T) {
	f := filesNewFixture(t)
	ctx := t.Context()
	require.NoError(t, RunFileScans(ctx, f.pool))
	var deadline time.Time
	require.NoError(t, f.pool.QueryRow(ctx, "SELECT clock_timestamp()+interval '3 seconds'").Scan(&deadline))
	data := []byte("limited")
	reserve := func() string {
		r := f.run(f.user, fileReserve, func(c *command) {
			c.kind, c.condition = "file.reserve", "J1"
			c.input = M{"lead_term": f.lead, "target_version": int64(1), "criterion_id": "K1", "name": "expires.txt", "media_type": "text/plain",
				"size": int64(len(data)), "sha256": filesTestHash(data), "expires_at": deadline.UTC().Format(time.RFC3339Nano)}
		}, true)
		return str(r, "file_id")
	}
	ready, scanning, reserved := reserve(), reserve(), reserve()
	f.put(ready, 0, data, true)
	f.finish(ready, false, true)
	require.NoError(t, RunFileScans(ctx, f.pool))
	require.Equal(t, "ready", str(f.getFile(ready), "status"))
	f.put(scanning, 0, data, true)
	f.finish(scanning, false, true)
	job, err := fileClaimScan(ctx, f.pool)
	require.NoError(t, err)
	require.NotNil(t, job)
	require.Equal(t, scanning, job.fileID)
	verdict, err := fileInspectObject(ctx, f.pool, job)
	require.NoError(t, err)
	require.True(t, verdict)
	require.Eventually(t, func() bool {
		var late bool
		return f.pool.QueryRow(ctx, "SELECT clock_timestamp()>=$1", deadline).Scan(&late) == nil && late
	}, 4*time.Second, 25*time.Millisecond)
	require.NoError(t, fileApplyScan(ctx, f.pool, job, verdict))
	require.NoError(t, fileApplyScan(ctx, f.pool, job, verdict))
	f.put(reserved, 0, data, false)
	c := f.command("")
	require.NoError(t, fileTick(c))
	require.NoError(t, c.tx.Commit(c.ctx))
	require.Equal(t, "expired", str(f.getFile(ready), "status"))
	require.Equal(t, "rejected", str(f.getFile(scanning), "status"))
	require.Equal(t, "expired", str(f.getFile(reserved), "status"))
	require.Equal(t, 3, f.count("SELECT count(*) FROM work_files WHERE item_id=$1 AND closed_at IS NOT NULL AND released_at IS NOT NULL", f.itemID))
	require.Zero(t, f.count("SELECT count(*) FROM work_file_chunks ch JOIN work_files f USING(object_id) WHERE f.item_id=$1", f.itemID))
}

func TestFilesErasureSurvivesHoldAndStorageFault(t *testing.T) {
	f := filesNewFixture(t)
	p := []byte("orphan cleanup")
	fid := f.upload(p)
	require.NoError(t, RunFileScans(t.Context(), f.pool))
	f.submit(fid)
	c := f.command(f.owner)
	defer c.tx.Rollback(context.Background())
	i, err := c.item(f.itemID)
	require.NoError(t, err)
	var object, job string
	require.NoError(t, c.tx.QueryRow(c.ctx, `SELECT e.locator::text,e.id::text FROM work_file_erasure e
		JOIN work_files f ON f.object_id=e.locator WHERE f.id=$1`, fid).Scan(&object, &job))
	filesExec(t, c.tx, `CREATE FUNCTION pg_temp.fail_orphan_removal() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'synthetic removal failure'; END; $$`)
	filesExec(t, c.tx, fmt.Sprintf(`CREATE TRIGGER test_work_orphan_removal BEFORE DELETE ON work_file_chunks
		FOR EACH ROW WHEN (OLD.object_id='%s') EXECUTE FUNCTION pg_temp.fail_orphan_removal()`, object))
	require.NoError(t, c.governanceClose(i, true))
	var pending bool
	require.NoError(t, c.tx.QueryRow(c.ctx, `SELECT
		NOT EXISTS (SELECT 1 FROM work_items WHERE id=$1) AND NOT EXISTS (SELECT 1 FROM work_files WHERE id=$2)
		AND NOT EXISTS (SELECT 1 FROM work_delivery_files WHERE file_id=$2)
		AND EXISTS (SELECT 1 FROM work_file_chunks WHERE object_id=$3)
		AND EXISTS (SELECT 1 FROM work_file_erasure WHERE id=$4 AND locator=$3 AND requested_at IS NOT NULL
			AND completed_at IS NULL AND reserved_bytes=$5 AND next_at>clock_timestamp() AND attempts=1)`,
		f.itemID, fid, object, job, len(p)).Scan(&pending))
	require.True(t, pending)
	filesExec(t, c.tx, "DROP TRIGGER test_work_orphan_removal ON work_file_chunks")
	filesExec(t, c.tx, "UPDATE work_file_erasure SET next_at=clock_timestamp() WHERE id=$1", job)
	require.NoError(t, fileTick(c))
	require.NoError(t, fileTick(c))
	var gone bool
	require.NoError(t, c.tx.QueryRow(c.ctx, `SELECT
		NOT EXISTS (SELECT 1 FROM work_file_chunks WHERE object_id=$1)
		AND EXISTS (SELECT 1 FROM work_file_erasure WHERE id=$2 AND locator IS NULL AND completed_at IS NOT NULL
			AND removed_bytes=$3 AND removed_chunks=1 AND attempts=2)`, object, job, len(p)).Scan(&gone))
	require.True(t, gone)
}

func TestFilesScannerTimeoutAndLeaseRecovery(t *testing.T) {
	f := filesNewFixture(t)
	ctx := t.Context()
	require.NoError(t, RunFileScans(ctx, f.pool))
	fid := f.upload([]byte("retry on recovery"))
	old, err := fileClaimScan(ctx, f.pool)
	require.NoError(t, err)
	require.NotNil(t, old)
	require.Equal(t, fid, old.fileID)
	lock := filesTx(t, f.pool)
	filesExec(t, lock, "LOCK TABLE work_file_chunks IN ACCESS EXCLUSIVE MODE")
	outer, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	clean, err := fileInspectObject(outer, f.pool, old)
	require.Error(t, err)
	require.False(t, clean)
	require.NoError(t, outer.Err())
	require.NoError(t, lock.Rollback(ctx))
	require.Equal(t, 1, f.count(`SELECT count(*) FROM work_files f JOIN work_file_chunks ch USING (object_id)
		WHERE f.id=$1 AND f.status='scanning' AND f.claim_until>clock_timestamp() AND f.scan_claim=$2 AND f.released_at IS NULL`, fid, old.claim))
	again, err := fileClaimScan(ctx, f.pool)
	require.NoError(t, err)
	require.Nil(t, again)
	_, err = f.pool.Exec(ctx, "UPDATE work_files SET claim_until=clock_timestamp() WHERE id=$1", fid)
	require.NoError(t, err)
	newer, err := fileClaimScan(ctx, f.pool)
	require.NoError(t, err)
	require.NotNil(t, newer)
	require.Equal(t, fid, newer.fileID)
	require.NotEqual(t, old.claim, newer.claim)
	for _, verdict := range []bool{true, false} {
		require.NoError(t, fileApplyScan(ctx, f.pool, old, verdict))
		require.Equal(t, "scanning", str(f.getFile(fid), "status"))
	}
	clean, err = fileInspectObject(ctx, f.pool, newer)
	require.NoError(t, err)
	require.True(t, clean)
	require.NoError(t, fileApplyScan(ctx, f.pool, newer, clean))
	require.NoError(t, fileApplyScan(ctx, f.pool, newer, false))
	require.Equal(t, "ready", str(f.getFile(fid), "status"))
	require.Equal(t, "canceled", str(f.finish(fid, true, true), "status"))
}

func TestFilesCancellationWhileStorageBusy(t *testing.T) {
	for _, scope := range []string{"table", "row"} {
		t.Run(scope, func(t *testing.T) {
			f := filesNewFixture(t)
			data := []byte("deletion with lock")
			fid := f.reserve(data, "text/plain", filesTestHash(data))
			f.put(fid, 0, data, true)
			var object, job string
			require.NoError(t, f.pool.QueryRow(t.Context(), `SELECT e.locator::text,e.id::text FROM work_file_erasure e
				JOIN work_files f ON f.object_id=e.locator WHERE f.id=$1`, fid).Scan(&object, &job))
			lock := filesTx(t, f.pool)
			if scope == "table" {
				filesExec(t, lock, "LOCK TABLE work_file_chunks IN ACCESS EXCLUSIVE MODE")
			} else {
				filesExec(t, lock, "SELECT chunk_index FROM work_file_chunks WHERE object_id=$1 FOR UPDATE", object)
			}
			c := f.command(f.user)
			c.kind, c.condition = "file.cancel", "U2"
			c.target["file_id"] = fid
			c.input = M{"upload_generation": 1}
			ctx, cancel := context.WithTimeout(c.ctx, 2*time.Second)
			defer cancel()
			c.ctx = ctx
			r, err := fileCancel(c)
			require.NoError(t, err)
			require.Equal(t, "canceled", str(r, "status"))
			require.NoError(t, c.tx.Commit(ctx))
			require.NoError(t, lock.Rollback(t.Context()))
			require.Equal(t, 1, f.count(`SELECT count(*) FROM work_file_erasure e JOIN work_files f ON f.object_id=e.locator
				JOIN work_file_chunks ch ON ch.object_id=f.object_id WHERE e.id=$1 AND f.id=$2 AND f.status='canceled'
				AND e.completed_at IS NULL AND e.requested_at IS NOT NULL AND e.next_at>clock_timestamp()
				AND e.attempts=1 AND f.released_at IS NULL`, job, fid))
			next := f.command("")
			filesExec(t, next.tx, "UPDATE work_file_erasure SET next_at=clock_timestamp() WHERE id=$1", job)
			require.NoError(t, fileTick(next))
			require.NoError(t, next.tx.Commit(t.Context()))
			require.Zero(t, f.count("SELECT count(*) FROM work_file_chunks WHERE object_id=$1", object))
			require.Equal(t, 1, f.count(`SELECT count(*) FROM work_file_erasure WHERE id=$1 AND attempts=2
				AND locator IS NULL AND completed_at IS NOT NULL AND removed_bytes=$2`, job, len(data)))
		})
	}
}
