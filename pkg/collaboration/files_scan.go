package collaboration

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type fileScanJob struct {
	fileID, itemID, objectID, claim, hash, mediaType  string
	version, generation, size, modeEpoch, incarnation int64
}

func RunFileScans(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return errors.New("missing file storage")
	}
	for n := 0; n < 8; n++ {
		job, err := fileClaimScan(ctx, pool)
		if err != nil || job == nil {
			return err
		}
		ok, err := fileInspectObject(ctx, pool, job)
		if err != nil {
			return err
		}
		if err = fileApplyScan(ctx, pool, job, ok); err != nil {
			return err
		}
	}
	return nil
}

func fileScanMode(ctx context.Context, tx pgx.Tx) (int64, int64, error) {
	var available bool
	var epoch, incarnation int64
	err := tx.QueryRow(ctx, `SELECT verified AND ready AND mode IN ('on','drain')
		AND coalesce(extensions->>'files','disabled') IN ('on','finishing')
		AND to_regclass('public.work_files') IS NOT NULL,mode_epoch,incarnation
		FROM work_mode WHERE singleton FOR SHARE`).Scan(&available, &epoch, &incarnation)
	if err != nil || !available {
		return 0, 0, err
	}
	return epoch, incarnation, nil
}

func fileClaimScan(ctx context.Context, pool *pgxpool.Pool) (*fileScanJob, error) {
	var job *fileScanJob
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		epoch, incarnation, err := fileScanMode(ctx, tx)
		if err != nil || epoch == 0 {
			return err
		}
		j := &fileScanJob{modeEpoch: epoch, incarnation: incarnation, claim: id()}
		err = tx.QueryRow(ctx, `WITH pending AS (
			SELECT id FROM work_files WHERE status='scanning' AND scan_until>clock_timestamp()
			AND (claim_until IS NULL OR claim_until<=clock_timestamp()) ORDER BY scan_until,id
			LIMIT 1 FOR UPDATE SKIP LOCKED
		) UPDATE work_files f SET scan_claim=$1,claim_until=least(f.scan_until,clock_timestamp()+interval '1 minute')
			FROM pending WHERE f.id=pending.id
			RETURNING f.id::text,f.item_id::text,f.object_id::text,f.sha256,f.media_type,f.version,f.upload_generation,f.byte_size`, j.claim).
			Scan(&j.fileID, &j.itemID, &j.objectID, &j.hash, &j.mediaType, &j.version, &j.generation, &j.size)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		job = j
		return nil
	})
	return job, err
}

func fileInspectObject(ctx context.Context, pool *pgxpool.Pool, job *fileScanJob) (bool, error) {
	if fileChunkCount(job.size) == 0 {
		return false, nil
	}
	ctx, cancel := context.WithTimeout(ctx, fileStorageTimeout)
	defer cancel()
	rows, err := pool.Query(ctx, `SELECT ch.chunk_index,ch.content,ch.chunk_sha256 FROM work_file_chunks ch
		JOIN work_files f ON f.object_id=ch.object_id AND f.upload_generation=ch.upload_generation
		JOIN work_items i ON i.id=f.item_id AND i.next_version=f.target_version
		JOIN work_mode m ON m.singleton AND m.ready AND m.verified AND m.mode_epoch=$5 AND m.incarnation=$6
		AND m.mode IN ('on','drain') AND m.extensions->>'files' IN ('on','finishing')
		WHERE f.id=$1 AND f.object_id=$2 AND f.version=$3 AND f.scan_claim=$4 AND f.status='scanning'
		AND f.claim_until>clock_timestamp() AND f.scan_until>clock_timestamp() AND i.state='working'
		AND i.frozen_at IS NULL AND i.cleared_at IS NULL AND (i.body_until IS NULL OR i.body_until>clock_timestamp())
		AND EXISTS(SELECT 1 FROM work_terms t JOIN work_accounts a ON a.user_id=t.user_id AND a.epoch=t.epoch
		    WHERE t.id=f.lead_term AND t.ended_at IS NULL AND a.eligible AND a.pilot AND NOT a.erased)
		ORDER BY ch.chunk_index`, job.fileID, job.objectID, job.version, job.claim, job.modeEpoch, job.incarnation)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	raw := make([]byte, 0, job.size)
	defer func() { clear(raw) }()
	var expected int64
	for rows.Next() {
		var index int64
		var data []byte
		var digest string
		if err = rows.Scan(&index, &data, &digest); err != nil {
			return false, err
		}
		if index != expected || int64(len(data)) != fileChunkLength(job.size, index) || fileDigest(data) != digest {
			clear(data)
			return false, nil
		}
		raw = append(raw, data...)
		clear(data)
		expected++
	}
	if err = rows.Err(); err != nil {
		return false, err
	}
	if expected != fileChunkCount(job.size) || int64(len(raw)) != job.size || fileDigest(raw) != job.hash {
		return false, nil
	}
	if err = ctx.Err(); err != nil {
		return false, err
	}
	return fileScanContent(job.mediaType, raw), nil
}

func fileApplyScan(ctx context.Context, pool *pgxpool.Pool, job *fileScanJob, clean bool) error {
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		epoch, incarnation, err := fileScanMode(ctx, tx)
		if err != nil || epoch != job.modeEpoch || incarnation != job.incarnation {
			return err
		}
		var working bool
		var target int64
		err = tx.QueryRow(ctx, `SELECT state='working' AND frozen_at IS NULL AND cleared_at IS NULL
			AND (body_until IS NULL OR body_until>clock_timestamp()),next_version
			FROM work_items WHERE id=$1 FOR UPDATE`, job.itemID).Scan(&working, &target)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT t.id::text,t.slot FROM work_terms t JOIN work_accounts a ON a.user_id=t.user_id
			AND a.epoch=t.epoch AND a.eligible AND a.pilot AND NOT a.erased
			WHERE t.item_id=$1 AND t.slot IN ('O','L') AND t.ended_at IS NULL ORDER BY a.user_id FOR SHARE OF a`, job.itemID)
		if err != nil {
			return err
		}
		var owner, lead string
		for rows.Next() {
			var term, slot string
			if err = rows.Scan(&term, &slot); err != nil {
				rows.Close()
				return err
			}
			if slot == "O" {
				owner = term
			} else {
				lead = term
			}
		}
		if err = rows.Err(); err != nil {
			return err
		}
		f, err := fileFromRow(tx.QueryRow(ctx, fileSelect+` WHERE f.id=$1 AND f.item_id=$2 AND f.scan_claim=$3
			AND f.status='scanning' AND f.version=$4 AND f.upload_generation=$5 AND f.object_id=$6 AND f.sha256=$7
			AND f.media_type=$8 AND f.byte_size=$9 FOR UPDATE OF f`, job.fileID, job.itemID, job.claim, job.version,
			job.generation, job.objectID, job.hash, job.mediaType, job.size))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		c := &command{ctx: ctx, tx: tx, pool: pool}
		if err = c.resample(); err != nil {
			return err
		}
		if !working || owner == "" || lead != f.LeadTerm || target != f.TargetVersion {
			return fileCloseUpload(c, f, "canceled")
		}
		if f.stage(c.now) != "scanning" {
			return fileCloseUpload(c, f, "rejected")
		}
		var leased bool
		if err = tx.QueryRow(ctx, `SELECT claim_until>$2 FROM work_files WHERE id=$1`, f.ID, c.now).Scan(&leased); err != nil || !leased {
			return err
		}
		if !clean {
			return fileCloseUpload(c, f, "rejected")
		}
		_, err = tx.Exec(ctx, `UPDATE work_files SET status='ready',availability='available',version=version+1,
			scanned_at=$2,scan_version=$3,ready_until=least(expires_at,$2::timestamptz+interval '24 hours'),
			scan_claim=NULL,claim_until=NULL WHERE id=$1 AND scan_claim=$4 AND scan_until>$2`, f.ID, c.now, fileScanPolicy, job.claim)
		return err
	})
}
