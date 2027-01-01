package collaboration

import (
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

const reviewOriginWhere = `
	FROM work_run_origins
	WHERE user_id=$1 AND epoch=$2 AND incarnation=$3
	  AND entry IN ('rest_sync','rest_async')
	  AND status='success' AND finished_at IS NOT NULL
	  AND expires_at>clock_timestamp()
	  AND ((basis IN ('owner','public','unlisted') AND grant_id IS NULL AND grant_version IS NULL)
	       OR ($4 AND basis='grant' AND grant_id IS NOT NULL AND grant_version>0))`

func reviewEligibleRuns(c *command) (M, error) {
	if !c.sources || c.mode != "on" {
		return nil, fail(404, "unavailable")
	}
	if err := c.reviewPageQuery(); err != nil {
		return nil, err
	}
	rows, err := c.tx.Query(c.ctx, `SELECT source_id::text,finished_at`+reviewOriginWhere+
		` ORDER BY finished_at DESC,run_id`, c.actor, c.epoch, c.incarnation, c.p1Sources)
	if err != nil {
		return nil, err
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (M, error) {
		var ref string
		var end time.Time
		if err := row.Scan(&ref, &end); err != nil {
			return nil, err
		}
		return M{"source_ref": ref, "status": "success", "finished_at": end.UTC()}, nil
	})
	if err != nil {
		return nil, err
	}
	return c.page(items)
}

type reviewOrigin struct {
	runID   string
	fact    M
	binding string
	expires time.Time
}

func (c *command) reviewOrigin(ref string) (reviewOrigin, error) {
	if ref == "" {
		return reviewOrigin{}, nil
	}
	if !c.sources || c.mode != "on" || !isID(ref) {
		return reviewOrigin{}, fail(409, "source_unavailable")
	}
	var runID, agent, entry, basis, grant string
	var version int64
	var start, end, expires time.Time
	err := c.tx.QueryRow(c.ctx, `SELECT run_id::text,agent_id::text,entry,basis,
		COALESCE(grant_id::text,''),COALESCE(grant_version,0),created_at,finished_at,expires_at`+
		reviewOriginWhere+` AND source_id=$5 FOR SHARE`, c.actor, c.epoch, c.incarnation, c.p1Sources, ref).
		Scan(&runID, &agent, &entry, &basis, &grant, &version, &start, &end, &expires)
	if errors.Is(err, pgx.ErrNoRows) {
		return reviewOrigin{}, fail(409, "source_unavailable")
	}
	if err != nil {
		return reviewOrigin{}, err
	}
	return reviewOrigin{
		runID:   runID,
		expires: expires,
		fact:    M{"status": "success", "finished_at": end.UTC().Truncate(time.Second).Format(time.RFC3339)},
		binding: c.digest("delivery-source", []any{ref, runID, agent, c.actor, c.epoch, c.incarnation, entry, basis,
			grant, version, start.UnixMicro(), end.UnixMicro(), expires.UnixMicro()}),
	}, nil
}
