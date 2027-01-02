package collaboration

import (
	"context"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/stretchr/testify/require"
)

func (f *filesFixture) observation(fid, status string) FileAvailabilityObservation {
	f.t.Helper()
	x := FileAvailabilityObservation{Status: status}
	require.NoError(f.t, f.pool.QueryRow(f.t.Context(), `SELECT m.deployment::text,m.incarnation,m.mode_epoch,f.item_id::text,
		f.id::text,f.object_id::text,f.sha256,f.version,f.upload_generation,f.scan_version,f.availability_version FROM work_files f
		CROSS JOIN work_mode m WHERE f.id=$1 AND m.singleton`, fid).Scan(&x.Deployment, &x.Incarnation, &x.ModeEpoch,
		&x.ItemID, &x.FileID, &x.ObjectID, &x.SHA256, &x.Version, &x.Generation, &x.ScanVersion, &x.AvailabilityVersion))
	return x
}

func (f *filesFixture) record(x FileAvailabilityObservation) error {
	f.t.Helper()
	h := NewHandler(f.pool, &config.Config{WorkExtensions: "files:on", JWTSecret: id()}, nil)
	return h.RecordFileAvailability(f.t.Context(), x)
}

func TestFilesAvailabilityObservationIsVersioned(t *testing.T) {
	f := filesNewFixture(t)
	surplus := f.upload([]byte("not in this delivery"))
	payload := []byte("accepted only after recheck")
	fid := f.upload(payload)
	require.NoError(t, RunFileScans(t.Context(), f.pool))
	d := f.submit(fid)
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_files WHERE id=$1 AND status='canceled' AND released_at IS NOT NULL", surplus))
	x := f.observation(fid, "unknown")
	for _, mutate := range []func(*FileAvailabilityObservation){
		func(o *FileAvailabilityObservation) { o.Deployment = id() },
		func(o *FileAvailabilityObservation) { o.ModeEpoch++ },
		func(o *FileAvailabilityObservation) { o.Incarnation++ },
		func(o *FileAvailabilityObservation) { o.ItemID = id() },
		func(o *FileAvailabilityObservation) { o.FileID = id() },
		func(o *FileAvailabilityObservation) { o.ObjectID = id() },
		func(o *FileAvailabilityObservation) { o.SHA256 = filesTestHash([]byte("other")) },
		func(o *FileAvailabilityObservation) { o.Generation++ },
		func(o *FileAvailabilityObservation) { o.Version++ },
		func(o *FileAvailabilityObservation) { o.ScanVersion++ },
		func(o *FileAvailabilityObservation) { o.AvailabilityVersion++ },
		func(o *FileAvailabilityObservation) { o.Status = "expired" },
		func(o *FileAvailabilityObservation) { o.Status = "ready" },
	} {
		bad := x
		mutate(&bad)
		require.Error(t, f.record(bad))
	}
	require.Equal(t, payload, f.download(f.reviewer, d, fid, 0, true))
	require.NoError(t, f.record(x))
	f.download(f.reviewer, d, fid, 0, false)
	require.Error(t, f.record(x))
	unknown := f.observation(fid, "unknown")
	require.Equal(t, x.AvailabilityVersion+1, unknown.AvailabilityVersion)
	require.NoError(t, f.record(unknown))
	again := f.observation(fid, "available")
	require.Equal(t, unknown.AvailabilityVersion, again.AvailabilityVersion)
	c := f.command(f.reviewer)
	i, err := c.item(f.itemID)
	require.NoError(t, err)
	require.Equal(t, "review", i.State)
	err = fileDecision(c, i, d)
	require.Error(t, err)
	require.Equal(t, 503, knownProblem(err).status)
	require.NoError(t, c.tx.Rollback(c.ctx))
	require.NoError(t, f.record(again))
	require.Equal(t, payload, f.download(f.reviewer, d, fid, 0, true))
	revoked := f.observation(fid, "revoked")
	require.NoError(t, f.record(revoked))
	require.Error(t, f.record(again))
	require.Error(t, f.record(f.observation(fid, "available")))
	require.Equal(t, 1, f.count(`SELECT count(*) FROM work_reviews q JOIN work_items i ON q.item_id=i.id JOIN work_files f ON f.item_id=i.id
		WHERE q.delivery_id=$1 AND i.state='working' AND q.status='void' AND q.void_reason='file_unavailable'
		AND f.id=$2 AND f.availability='revoked' AND f.released_at IS NOT NULL AND f.fact_order IS NOT NULL`, d, fid))
	require.Zero(t, f.count("SELECT count(*) FROM work_decisions WHERE item_id=$1", f.itemID))
	require.Zero(t, f.count(`SELECT count(*) FROM work_file_chunks ch JOIN work_files f USING(object_id) WHERE f.id=$1`, fid))
	f.download(f.owner, d, fid, 0, false)
}

func TestFilesEarliestInvalidationWins(t *testing.T) {
	for _, winner := range []string{"reviewer_ended", "file_unavailable"} {
		t.Run(winner, func(t *testing.T) {
			f := filesNewFixture(t)
			fid := f.upload([]byte("immutable evidence"))
			require.NoError(t, RunFileScans(t.Context(), f.pool))
			d := f.submit(fid)
			loseReviewer := func() {
				_, err := f.pool.Exec(t.Context(), "UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", f.reviewer)
				require.NoError(t, err)
			}
			loseFile := func() {
				_, err := f.pool.Exec(t.Context(), "UPDATE work_files SET availability='missing' WHERE id=$1", fid)
				require.NoError(t, err)
			}
			if winner == "reviewer_ended" {
				loseReviewer()
				loseFile()
			} else {
				loseFile()
				loseReviewer()
			}
			for n := 0; n < 2; n++ {
				c := f.command(f.owner)
				c.normalizing = true
				i, err := c.item(f.itemID)
				require.NoError(t, err)
				require.Nil(t, i.seat("R1"))
				require.Equal(t, "working", i.State)
				require.NoError(t, c.finishChanges())
				require.NoError(t, c.tx.Commit(c.ctx))
			}
			require.Equal(t, 1, f.count("SELECT count(*) FROM work_reviews WHERE delivery_id=$1 AND status='void' AND void_reason=$2", d, winner))
			require.Zero(t, f.count("SELECT count(*) FROM work_decisions WHERE item_id=$1", f.itemID))
			require.Equal(t, 1, f.count("SELECT count(*) FROM work_files WHERE id=$1 AND availability='missing' AND released_at IS NOT NULL", fid))
		})
	}
}

func TestFilesStorageReadWaitDoesNotCommitDecision(t *testing.T) {
	f := filesNewFixture(t)
	fid := f.upload([]byte("verify exact bytes"))
	require.NoError(t, RunFileScans(t.Context(), f.pool))
	d := f.submit(fid)
	c := f.command(f.reviewer)
	defer c.tx.Rollback(context.Background())
	i, err := c.item(f.itemID)
	require.NoError(t, err)
	reader := filesTx(t, f.pool)
	filesExec(t, reader, "LOCK TABLE work_file_chunks IN ACCESS EXCLUSIVE MODE")
	ctx, cancel := context.WithTimeout(c.ctx, 6*time.Second)
	defer cancel()
	c.ctx = ctx
	start := time.Now()
	err = fileDecision(c, i, d)
	require.Error(t, err)
	require.NotNil(t, knownProblem(err))
	require.Equal(t, 503, knownProblem(err).status)
	require.Less(t, time.Since(start), 5*time.Second)
	require.NoError(t, reader.Rollback(context.Background()))
	require.NoError(t, c.tx.Rollback(context.Background()))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_reviews WHERE delivery_id=$1 AND status='pending'", d))
	require.Zero(t, f.count("SELECT count(*) FROM work_decisions WHERE item_id=$1", f.itemID))
}
