package collaboration

import (
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

const inboxSegmentSize = 256
const inboxMaxRefs = 20000

type inboxSnapshot struct {
	id, view, digest string
	asOf             time.Time
	version, water   int64
	offset           int
	groups           [][]string
}

func inboxLogin(c *command) string {
	return c.digest("inbox-login", []any{c.actor, c.epoch, c.mode, c.modeEpoch, c.loginVersion, c.http.Request().Header.Get("Authorization")})
}

func inboxQueryDigest(c *command, q inboxQuery, notices bool) string {
	return c.digest("inbox-query", []any{notices, q.view, q.sort, q.kind, q.code, q.from, q.until, q.limit, c.mode, c.modeEpoch, c.incarnation})
}

func inboxCreateSnapshot(c *command, q inboxQuery, refs [][]string, notices bool, water int64) (inboxSnapshot, error) {
	s := inboxSnapshot{id: id(), asOf: c.now, water: water, groups: refs, digest: inboxQueryDigest(c, q, notices)}
	if notices {
		s.view = q.view
	}
	gate := command{ctx: c.ctx, tx: c.tx}
	if err := gate.lockSubject("snapshots", c.actor); err != nil {
		return s, err
	}
	if err := inboxEnsureUser(c, c.actor, c.epoch); err != nil {
		return s, err
	}
	err := c.tx.QueryRow(c.ctx, `
        UPDATE work_inbox_users SET snapshot_version=snapshot_version+1
        WHERE user_id=$1 AND epoch=$2 RETURNING snapshot_version`, c.actor, c.epoch).Scan(&s.version)
	if err != nil {
		return s, err
	}
	if err = c.makeSnapshotRoom(); err != nil {
		return s, err
	}
	if _, err = c.tx.Exec(c.ctx, `
        INSERT INTO work_snapshots(id,user_id,epoch,query_digest,item_refs,incarnation,created_at,expires_at)
        VALUES($1,$2,$3,$4,'[]',$5,$6,$7)`, s.id, c.actor, c.epoch, s.digest, c.incarnation, s.asOf, s.asOf.Add(5*time.Minute)); err != nil {
		return s, err
	}
	if _, err = c.tx.Exec(c.ctx, `
        INSERT INTO work_inbox_snapshots(id,login_digest,mode_epoch,version,is_notice,high_water,notice_view)
        VALUES($1,$2,$3,$4,$5,$6,$7)`, s.id, inboxLogin(c), c.modeEpoch, s.version, notices, s.water, s.view); err != nil {
		return s, err
	}
	if len(refs) > 0 {
		segments := (len(refs) + inboxSegmentSize - 1) / inboxSegmentSize
		_, err = c.tx.CopyFrom(c.ctx, pgx.Identifier{"work_inbox_segments"}, []string{"snapshot_id", "segment", "refs"},
			pgx.CopyFromSlice(segments, func(i int) ([]any, error) {
				lo := i * inboxSegmentSize
				return []any{s.id, i, canonical(refs[lo:min(lo+inboxSegmentSize, len(refs))])}, nil
			}))
	}
	return s, err
}

func inboxLoadSnapshot(c *command, snapshot, cursor string, notices bool) (inboxSnapshot, error) {
	var s inboxSnapshot
	lock := ""
	if cursor != "" {
		lock = " FOR SHARE OF x"
	}
	err := c.tx.QueryRow(c.ctx, `
        SELECT x.id::text,x.created_at,x.query_digest,m.notice_view,m.version,m.high_water,COALESCE(p.scanned,0)
        FROM work_snapshots x JOIN work_inbox_snapshots m ON m.id=x.id
        LEFT JOIN work_inbox_pages p ON p.snapshot_id=x.id AND p.cursor_id=$2
        WHERE (($1::uuid IS NOT NULL AND x.id=$1) OR ($2::uuid IS NOT NULL AND p.cursor_id=$2))
          AND x.user_id=$3 AND x.epoch=$4 AND x.incarnation=$5 AND x.expires_at>$6
          AND m.login_digest=$7 AND m.mode_epoch=$8 AND m.is_notice=$9`+lock,
		inboxOptional(snapshot), inboxOptional(cursor), c.actor, c.epoch, c.incarnation, c.now, inboxLogin(c), c.modeEpoch, notices).
		Scan(&s.id, &s.asOf, &s.digest, &s.view, &s.version, &s.water, &s.offset)
	if errors.Is(err, pgx.ErrNoRows) {
		return s, fail(409, "refresh_required")
	}
	if err != nil {
		return s, err
	}
	rows, err := c.tx.Query(c.ctx, `SELECT refs FROM work_inbox_segments WHERE snapshot_id=$1 ORDER BY segment`, s.id)
	if err != nil {
		return s, err
	}
	defer rows.Close()
	for rows.Next() {
		var batch [][]string
		if err = rows.Scan(&batch); err != nil {
			return s, err
		}
		s.groups = append(s.groups, batch...)
	}
	if s.offset < 0 || s.offset > len(s.groups) {
		return s, fail(409, "refresh_required")
	}
	return s, rows.Err()
}

func inboxPage(c *command, q inboxQuery, current [][]string, notices bool, highWater int64) (M, [][]string, error) {
	live := make(map[string]bool, len(current))
	for _, group := range current {
		for _, ref := range group {
			live[ref] = true
		}
		if len(live) > inboxMaxRefs {
			return nil, nil, fail(422, "narrow_scope")
		}
	}
	var s inboxSnapshot
	var err error
	refresh := false
	if q.cursor == "" {
		s, err = inboxCreateSnapshot(c, q, current, notices, highWater)
	} else {
		s, err = inboxLoadSnapshot(c, "", q.cursor, notices)
		if err == nil {
			if s.digest != inboxQueryDigest(c, q, notices) {
				return nil, nil, fail(409, "refresh_required")
			}
			matched := 0
			for _, group := range s.groups {
				for _, ref := range group {
					if live[ref] {
						matched++
					}
				}
			}
			refresh = matched < len(live)
		}
	}
	if err != nil {
		return nil, nil, err
	}
	page, offset := inboxScan(s.groups, live, s.offset, q.limit)
	var next any
	if offset < len(s.groups) {
		next = id()
	}
	result := M{"next_cursor": next, "as_of": s.asOf.UTC(), "checked_at": c.now.UTC(), "refresh_available": refresh}
	if notices || next != nil {
		ids := make([]string, 0, len(page))
		if notices {
			for _, refs := range page {
				ids = append(ids, refs[0])
			}
		}
		ref := id()
		if _, err = c.tx.Exec(c.ctx, `
            INSERT INTO work_inbox_pages(id,snapshot_id,cursor_id,scanned,notice_ids)
            VALUES($1,$2,$3,$4,$5)`, ref, s.id, next, offset, ids); err != nil {
			return nil, nil, err
		}
		if notices {
			result["page_ref"], result["snapshot_ref"], result["snapshot_version"] = ref, s.id, s.version
		}
	}
	return result, page, nil
}

func inboxRangeSelection(c *command) (inboxSnapshot, []string, error) {
	if !validInboxRange(c.input) {
		return inboxSnapshot{}, nil, fail(422, "invalid_range")
	}
	s, err := inboxLoadSnapshot(c, str(c.input, "snapshot_ref"), "", true)
	if err != nil {
		return s, nil, err
	}
	if err = c.match("N", s.version); err != nil {
		return s, nil, err
	}
	var ids []string
	if c.input["scope"] == "page" {
		err = c.tx.QueryRow(c.ctx, `SELECT notice_ids::text[] FROM work_inbox_pages
            WHERE id=$1 AND snapshot_id=$2`, str(c.input, "page_ref"), s.id).Scan(&ids)
		if errors.Is(err, pgx.ErrNoRows) {
			return s, nil, fail(409, "refresh_required")
		}
		return s, ids, err
	}
	ids = make([]string, 0, len(s.groups))
	for _, group := range s.groups {
		ids = append(ids, group...)
	}
	return s, ids, nil
}
