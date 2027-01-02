package collaboration

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type FileAvailabilityObservation struct {
	Deployment, ItemID, FileID, ObjectID, SHA256, Status string
	Incarnation, ModeEpoch, Generation, Version          int64
	ScanVersion, AvailabilityVersion                     int64
}

func (o FileAvailabilityObservation) matches(f *fileRecord) bool {
	return f.ID == o.FileID && f.ItemID == o.ItemID && f.ObjectID == o.ObjectID && f.SHA256 == o.SHA256 &&
		f.Generation == o.Generation && f.Version == o.Version && f.ScanVersion == o.ScanVersion &&
		f.AvailabilityVersion == o.AvailabilityVersion
}

func (h *Handler) RecordFileAvailability(ctx context.Context, o FileAvailabilityObservation) error {
	if h == nil || h.pool == nil || h.cfg == nil {
		return fail(503, "file_storage_unavailable")
	}
	if !isID(o.ItemID) || !isID(o.FileID) || !isID(o.ObjectID) || !isID(o.Deployment) || !fileHashAllowed(o.SHA256) {
		return fail(422, "invalid_observation")
	}
	var checkedAt time.Time
	switch o.Status {
	case "missing", "revoked", "unknown":
	case "available":
		var err error
		checkedAt, err = fileVerifyObject(ctx, h.pool, o.FileID, o.ObjectID, o.Generation, o.SHA256)
		if err != nil {
			return err
		}
	default:
		return fail(422, "invalid_observation")
	}
	return pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		c := &command{ctx: ctx, tx: tx, pool: h.pool, cfg: h.cfg, runtime: h.runtime, realm: "work", kind: "normalized", normalizing: true}
		if err := c.loadMode(" FOR SHARE", false); err != nil {
			return err
		}
		if c.deployment != o.Deployment || c.incarnation != o.Incarnation || c.modeEpoch != o.ModeEpoch {
			return fail(409, "stale_observation")
		}
		i, err := c.item(o.ItemID)
		if err != nil {
			return err
		}
		f, err := fileFromRow(tx.QueryRow(ctx, fileSelect+"WHERE f.item_id=$1 AND f.id=$2 FOR UPDATE OF f", i.ID, o.FileID))
		if err != nil {
			return err
		}
		if err = c.resample(); err != nil {
			return err
		}
		if !o.matches(f) || i.cleared(c.now) || f.Status != "bound" && f.Status != "ready" ||
			f.ReleasedAt != nil || !c.now.Before(f.ExpiresAt) || f.stage(c.now) != f.Status ||
			f.Availability != "available" && f.Availability != "unknown" {
			return fail(409, "stale_observation")
		}
		if o.Status == "available" && (c.now.Before(checkedAt) || !c.now.Before(checkedAt.Add(fileProofDuration)) ||
			f.ScanVersion != fileScanPolicy || c.feature("files") == "disabled") {
			return fail(503, "file_storage_unavailable")
		}
		if o.Status != f.Availability {
			if _, err = tx.Exec(ctx, "UPDATE work_files SET availability=$1 WHERE id=$2", o.Status, f.ID); err != nil {
				return err
			}
			if err = c.resample(); err != nil {
				return err
			}
			if err = c.normalize(i); err != nil {
				return err
			}
		}
		if len(c.changed) > 0 {
			return c.finishChanges()
		}
		return fileChange(c, i, "file.availability")
	})
}

func fileVerifyObject(ctx context.Context, pool *pgxpool.Pool, fileID, objectID string, generation int64, digest string) (time.Time, error) {
	at, valid, err := fileInspectStorage(ctx, pool, fileID, objectID, generation, digest)
	if err != nil || !valid {
		return time.Time{}, fail(503, "file_storage_unavailable")
	}
	return at, nil
}

func fileInspectStorage(ctx context.Context, pool *pgxpool.Pool, fileID, objectID string, generation int64, digest string) (time.Time, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, fileStorageTimeout)
	defer cancel()
	var at time.Time
	var verified bool
	err := pool.QueryRow(ctx, `SELECT clock_timestamp(),coalesce(count(*)=(f.byte_size+1048575)/1048576
		AND min(ch.chunk_index)=0 AND max(ch.chunk_index)=count(*)-1 AND sum(octet_length(ch.content))=f.byte_size
		AND bool_and(octet_length(ch.content)=least(1048576,f.byte_size-ch.chunk_index*1048576)
			AND encode(sha256(ch.content),'hex')=ch.chunk_sha256)
		AND bool_and(ch.chunk_index<>0 OR ((substring(ch.content FROM 1 FOR 8)=decode('89504e470d0a1a0a','hex'))=(f.media_type='image/png')))
		AND encode(sha256(string_agg(ch.content,''::bytea ORDER BY ch.chunk_index)),'hex')=f.sha256,false)
		FROM work_files f JOIN work_file_chunks ch ON ch.object_id=f.object_id AND ch.upload_generation=f.upload_generation
		WHERE f.id=$1 AND f.object_id=$2 AND f.upload_generation=$3 AND f.sha256=$4
		AND f.status IN ('uploaded','ready','bound') AND f.availability IN ('pending','unknown','available') AND f.released_at IS NULL
		GROUP BY f.id`, fileID, objectID, generation, digest).Scan(&at, &verified)
	if err != nil {
		return time.Time{}, false, fail(503, "file_storage_unavailable")
	}
	return at, verified, nil
}
