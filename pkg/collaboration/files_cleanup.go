package collaboration

import (
	"errors"

	"github.com/jackc/pgx/v5"
)

func fileInstalled(c *command) (bool, error) {
	var installed bool
	err := c.tx.QueryRow(c.ctx, "SELECT to_regclass('public.work_files') IS NOT NULL").Scan(&installed)
	return installed, err
}

func fileErase(c *command, objectID string) error {
	var jobID string
	err := c.tx.QueryRow(c.ctx, `SELECT id::text FROM work_file_erasure WHERE locator=$1
		AND requested_at IS NOT NULL AND next_at<=clock_timestamp() FOR UPDATE`, objectID).Scan(&jobID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	err = pgx.BeginFunc(c.ctx, c.tx, func(tx pgx.Tx) error {
		if _, e := tx.Exec(c.ctx, "LOCK TABLE work_file_chunks IN ROW EXCLUSIVE MODE NOWAIT"); e != nil {
			return e
		}
		if _, e := tx.Exec(c.ctx, "SELECT chunk_index FROM work_file_chunks WHERE object_id=$1 ORDER BY chunk_index FOR UPDATE NOWAIT", objectID); e != nil {
			return e
		}
		var removed int64
		err := tx.QueryRow(c.ctx, `WITH deleted AS (
			DELETE FROM work_file_chunks WHERE object_id=$1 RETURNING octet_length(content) AS size
		) UPDATE work_file_erasure SET locator=NULL,attempts=attempts+1,completed_at=clock_timestamp(),
			removed_bytes=(SELECT coalesce(sum(size),0) FROM deleted),removed_chunks=(SELECT count(*) FROM deleted)
			WHERE id=$2 AND locator=$1 AND requested_at IS NOT NULL RETURNING removed_chunks`, objectID, jobID).Scan(&removed)
		if err != nil {
			return err
		}
		_, err = tx.Exec(c.ctx, `UPDATE work_files SET released_at=clock_timestamp() WHERE object_id=$1 AND released_at IS NULL`, objectID)
		return err
	})
	if err == nil {
		return nil
	}
	if c.ctx.Err() != nil {
		return c.ctx.Err()
	}
	_, e := c.tx.Exec(c.ctx, `UPDATE work_file_erasure SET attempts=attempts+1,
		next_at=clock_timestamp()+CASE attempts WHEN 0 THEN interval '1 minute' WHEN 1 THEN interval '5 minutes'
			WHEN 2 THEN interval '30 minutes' ELSE interval '6 hours' END
		WHERE id=$1 AND completed_at IS NULL`, jobID)
	return e
}

func fileCloseUpload(c *command, f *fileRecord, reason string) error {
	tag, err := c.tx.Exec(c.ctx, `UPDATE work_files SET status=$2,version=version+1,closed_at=$3,scan_claim=NULL,claim_until=NULL
		WHERE id=$1 AND version=$4 AND closed_at IS NULL AND status<>'bound'`, f.ID, reason, c.now, f.Version)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fail(409, "file_unavailable")
	}
	return fileErase(c, f.ObjectID)
}

func fileCloseStale(c *command, i *item) error {
	rows, err := fileRows(c, `WHERE f.item_id=$1 AND f.closed_at IS NULL AND f.status<>'bound' ORDER BY f.id FOR UPDATE OF f`, i.ID)
	if err != nil {
		return err
	}
	lead := i.seat("L")
	for _, f := range rows {
		state := f.stage(c.now)
		if state == f.Status {
			if !i.Frozen && i.State == "working" && !i.cleared(c.now) && lead != nil && lead.ID == f.LeadTerm && i.NextVersion == f.TargetVersion {
				continue
			}
			state = "canceled"
		}
		if err = fileCloseUpload(c, f, state); err != nil {
			return err
		}
	}
	return nil
}

func fileReleaseEvidence(c *command, i *item) error {
	rows, err := fileRows(c, `WHERE f.item_id=$1 AND f.status='bound' AND f.released_at IS NULL
		AND (f.expires_at<=clock_timestamp() OR f.availability IN ('missing','revoked','expired'))
		ORDER BY f.id FOR UPDATE OF f`, i.ID)
	if err != nil {
		return err
	}
	for _, f := range rows {
		if f.Availability == "available" || f.Availability == "unknown" {
			if _, err = c.tx.Exec(c.ctx, `UPDATE work_files SET availability='expired' WHERE id=$1`, f.ID); err != nil {
				return err
			}
		}
		if err = fileErase(c, f.ObjectID); err != nil {
			return err
		}
	}
	return nil
}

func fileChange(c *command, i *item, event string) error {
	if ok, err := fileInstalled(c); err != nil || !ok {
		return err
	}
	if event == "body_removed" || event == "expired" || i.cleared(c.now) {
		rows, err := c.tx.Query(c.ctx, `DELETE FROM work_files WHERE item_id=$1 RETURNING object_id::text`, i.ID)
		if err != nil {
			return err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		for _, objectID := range ids {
			if err = fileErase(c, objectID); err != nil {
				return err
			}
		}
		return nil
	}
	if err := fileCloseStale(c, i); err != nil {
		return err
	}
	return fileReleaseEvidence(c, i)
}

func fileTick(c *command) error {
	if ok, err := fileInstalled(c); err != nil || !ok {
		return err
	}
	task := &command{ctx: c.ctx, tx: c.tx, pool: c.pool, cfg: c.cfg, runtime: c.runtime, realm: "work", kind: "normalized", normalizing: true}
	if err := task.loadMode(" FOR SHARE", false); err != nil {
		return err
	}
	rows, err := c.tx.Query(c.ctx, `SELECT DISTINCT f.item_id::text
		FROM work_file_erasure e JOIN work_files f ON f.object_id=e.locator
		WHERE e.completed_at IS NULL AND e.next_at<=clock_timestamp()
		ORDER BY 1 LIMIT 12`)
	if err != nil {
		return err
	}
	items, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, itemID := range items {
		i, e := task.item(itemID)
		if e != nil {
			if errors.Is(e, pgx.ErrNoRows) {
				continue
			}
			if p := knownProblem(e); p != nil && p.status == 404 {
				continue
			}
			return e
		}
		if task.changed[i.ID] == nil {
			if err = fileChange(task, i, "cleanup"); err != nil {
				return err
			}
		}
	}
	if err = task.finishChanges(); err != nil {
		return err
	}
	rows, err = c.tx.Query(c.ctx, `SELECT locator::text FROM work_file_erasure
		WHERE completed_at IS NULL AND requested_at IS NOT NULL AND next_at<=clock_timestamp()
		ORDER BY next_at,id LIMIT 24`)
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, objectID := range ids {
		if _, e := c.tx.Exec(c.ctx, `SELECT id FROM work_files WHERE object_id=$1 FOR UPDATE`, objectID); e != nil {
			return e
		}
		if err = fileErase(c, objectID); err != nil {
			return err
		}
	}
	_, err = c.tx.Exec(c.ctx, `DELETE FROM work_files WHERE id IN (SELECT id FROM work_files
		WHERE closed_at<=clock_timestamp()-interval '24 hours' AND released_at IS NOT NULL
		ORDER BY closed_at,id LIMIT 100 FOR UPDATE SKIP LOCKED)`)
	return err
}
