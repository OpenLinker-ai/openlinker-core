package collaboration

import "github.com/jackc/pgx/v5"

func (a *governanceSession) cleanRestoredFiles() error {
	if ok, err := fileInstalled(a.command); err != nil || !ok {
		return err
	}
	c, err := governanceCommand(a.ctx, a.tx, a.pool, a.cfg)
	if err != nil {
		return err
	}
	c.normalizing = true
	rows, err := c.tx.Query(c.ctx, `SELECT DISTINCT item_id::text FROM public.work_files
	 WHERE closed_at IS NULL AND released_at IS NULL ORDER BY 1`)
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, id := range ids {
		i, err := c.item(id)
		if err != nil {
			if p := knownProblem(err); p != nil && p.status == 404 {
				continue
			}
			return err
		}
		if c.changed[id] == nil {
			if err = fileChange(c, i, "cleanup"); err != nil {
				return err
			}
		}
	}
	if err = c.finishChanges(); err != nil {
		return err
	}
	rows, err = c.tx.Query(c.ctx, `SELECT locator::text FROM public.work_file_erasure
	 WHERE requested_at IS NOT NULL AND completed_at IS NULL AND next_at<=clock_timestamp()
	 ORDER BY next_at,id`)
	if err != nil {
		return err
	}
	ids, err = pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, id := range ids {
		if _, err = c.tx.Exec(c.ctx, "SELECT id FROM public.work_files WHERE object_id=$1 FOR UPDATE", id); err != nil {
			return err
		}
		if err = fileErase(c, id); err != nil {
			return err
		}
	}
	return nil
}

func (a *governanceSession) checkRestoredFiles() error {
	if ok, err := fileInstalled(a.command); err != nil || !ok {
		return err
	}
	var invalid bool
	err := a.tx.QueryRow(a.ctx, `SELECT EXISTS (
	 SELECT FROM public.work_files f LEFT JOIN public.work_file_erasure e ON e.locator=f.object_id
	 WHERE f.released_at IS NULL AND (e.id IS NULL OR e.reserved_bytes<>f.byte_size
	  OR (f.closed_at IS NULL AND
	    ((f.status IN ('reserved','uploaded') AND f.upload_until<=$1)
	     OR (f.status='scanning' AND f.scan_until<=$1)
	     OR (f.status='ready' AND f.ready_until<=$1)
	     OR (f.status='bound' AND f.expires_at<=$1 AND f.availability NOT IN ('expired','revoked','missing'))))
	  OR ((f.closed_at IS NOT NULL OR f.availability IN ('expired','revoked','missing')) AND e.requested_at IS NULL))
	 UNION ALL SELECT FROM public.work_file_erasure e
	  WHERE e.completed_at IS NULL AND e.requested_at IS NULL AND NOT EXISTS (
	   SELECT FROM public.work_files f WHERE f.object_id=e.locator AND f.released_at IS NULL)
	 )`, a.now).Scan(&invalid)
	if err != nil {
		return err
	}
	if invalid {
		return fail(409, "reconciliation_failed")
	}
	return nil
}
