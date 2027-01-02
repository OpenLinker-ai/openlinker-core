package collaboration

import (
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

type inboxMessage struct {
	id, kind string
	version  int64
	created  time.Time
	read     *time.Time
	entry    inboxEntry
}

func (m inboxMessage) view() M {
	return M{"notice_id": m.id, "notice_version": m.version, "kind": m.kind, "created_at": m.created.UTC(), "read_at": inboxNullable(inboxTime(m.read))}
}

func (m inboxMessage) matches(q inboxQuery) bool {
	return (q.kind == "" || m.kind == q.kind) && q.matches(m.created) &&
		(q.view == "all" || q.view == "read" && m.read != nil || q.view == "unread" && m.read == nil)
}

const inboxNoticeJoin = ` FROM work_notices n JOIN work_inbox_entries e
    ON e.id=n.entry_id AND e.user_id=n.user_id AND e.epoch=n.epoch ` + inboxJoins

func inboxNotices(c *command) (M, error) {
	if !c.notices {
		return nil, fail(404, "unavailable")
	}
	q, ok := parseInboxQuery(c.query, true)
	if !ok {
		return nil, fail(422, "invalid_filter")
	}
	var water int64
	if err := c.tx.QueryRow(c.ctx, `SELECT COALESCE((SELECT last_seq FROM work_inbox_users WHERE user_id=$1 AND epoch=$2),0)`,
		c.actor, c.epoch).Scan(&water); err != nil {
		return nil, err
	}
	args := inboxArgs(c)
	args["water"] = water
	rows, err := c.tx.Query(c.ctx, `SELECT n.id::text,n.kind,n.version,n.created_at,n.read_at`+inboxNoticeJoin+`
        WHERE n.user_id=@actor AND n.epoch=@epoch AND n.seq<=@water AND `+inboxVisible+` ORDER BY n.seq DESC`, args)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	unread := 0
	refs := [][]string{}
	messages := map[string]inboxMessage{}
	for rows.Next() {
		var m inboxMessage
		if err = rows.Scan(&m.id, &m.kind, &m.version, &m.created, &m.read); err != nil {
			return nil, err
		}
		if m.read == nil {
			unread++
		}
		if m.matches(q) {
			if len(refs) >= inboxMaxRefs {
				return nil, fail(422, "narrow_scope")
			}
			messages[m.id] = m
			refs = append(refs, []string{m.id})
		}
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	result, page, err := inboxPage(c, q, refs, true, water)
	if err != nil {
		return nil, err
	}
	items := make([]M, 0, len(page))
	for _, group := range page {
		items = append(items, messages[group[0]].view())
	}
	result["items"], result["notice_unread"] = items, unread
	return result, nil
}

func inboxMessageFor(c *command, lock bool) (inboxMessage, error) {
	var m inboxMessage
	var roundID string
	ref := str(c.target, "notice_id")
	if !c.notices || !isID(ref) {
		return m, fail(404, "unavailable")
	}
	args := inboxArgs(c)
	args["ref"] = ref
	suffix := ""
	if lock {
		suffix = " FOR UPDATE OF n"
	}
	e, err := inboxScanEntry(c.tx.QueryRow(c.ctx, `SELECT `+inboxColumns+`,n.id::text,n.kind,n.version,n.created_at,n.read_at,
        COALESCE((SELECT r.id::text FROM review_rounds r WHERE r.item_id=e.item_id AND r.review_id=e.source_id),'')`+
		inboxNoticeJoin+` WHERE n.id=@ref AND `+inboxVisible+suffix, args),
		&m.id, &m.kind, &m.version, &m.created, &m.read, &roundID)
	if errors.Is(err, pgx.ErrNoRows) {
		return m, fail(404, "unavailable")
	}
	e.roundID = roundID
	m.entry = e
	return m, err
}

func inboxNotice(c *command) (M, error) {
	m, err := inboxMessageFor(c, false)
	if err != nil {
		return nil, err
	}
	return m.view(), nil
}

func inboxTarget(c *command) (M, error) {
	m, err := inboxMessageFor(c, false)
	if err != nil {
		return nil, err
	}
	return inboxEntryTarget(m.entry), nil
}

func inboxNoticeGuard(c *command, result M) error {
	if result != nil {
		return nil
	}
	if !exact(c.input) {
		return fail(422, "invalid_notice")
	}
	_, err := inboxMessageFor(c, false)
	return err
}

func inboxRead(c *command) (M, error) {
	if !exact(c.input) {
		return nil, fail(422, "invalid_notice")
	}
	m, err := inboxMessageFor(c, false)
	if err != nil {
		return nil, err
	}
	if err = inboxLockItems(c, []string{m.entry.item}); err != nil {
		return nil, err
	}
	m, err = inboxMessageFor(c, true)
	if err != nil {
		return nil, err
	}
	if err = c.match("N", m.version); err != nil {
		return nil, err
	}
	if m.read == nil {
		if _, err = c.tx.Exec(c.ctx, `UPDATE work_notices SET read_at=$2,version=version+1
            WHERE id=$1 AND read_at IS NULL`, m.id, c.now); err != nil {
			return nil, err
		}
	}
	return M{"outcome": "processed"}, nil
}

func inboxRangeGuard(c *command, result M) error {
	if !c.notices {
		return fail(404, "unavailable")
	}
	if result != nil || c.opRef != "" && len(c.input) == 0 {
		return nil
	}
	_, _, err := inboxRangeSelection(c)
	return err
}

func inboxRange(c *command) (M, error) {
	if !c.notices {
		return nil, fail(404, "unavailable")
	}
	s, ids, err := inboxRangeSelection(c)
	if err != nil {
		return nil, err
	}
	if s.view == "read" {
		ids = nil
	}
	items, err := inboxIDs(c, `SELECT DISTINCT e.item_id::text FROM work_notices n
        JOIN work_inbox_entries e ON e.id=n.entry_id WHERE n.user_id=$1 AND n.epoch=$2
        AND n.id=ANY($3::uuid[]) AND n.seq<=$4 AND n.read_at IS NULL ORDER BY e.item_id::text`, c.actor, c.epoch, ids, s.water)
	if err != nil {
		return nil, err
	}
	if err = inboxLockItems(c, items); err != nil {
		return nil, err
	}
	var expires time.Time
	err = c.tx.QueryRow(c.ctx, `SELECT expires_at FROM work_snapshots
        WHERE id=$1 AND user_id=$2 AND epoch=$3 AND incarnation=$4 FOR SHARE`, s.id, c.actor, c.epoch, c.incarnation).Scan(&expires)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fail(409, "refresh_required")
	}
	if err != nil {
		return nil, err
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	if !c.now.Before(expires) {
		return nil, fail(409, "refresh_required")
	}
	if len(ids) == 0 {
		return M{"outcome": "processed"}, nil
	}
	args := inboxArgs(c)
	args["ids"], args["water"] = ids, s.water
	_, err = c.tx.Exec(c.ctx, `WITH selected AS (
        SELECT n.id`+inboxNoticeJoin+` WHERE n.user_id=@actor AND n.epoch=@epoch
        AND n.read_at IS NULL AND n.seq<=@water AND n.id=ANY(@ids::uuid[]) AND `+inboxVisible+`
        ORDER BY n.id FOR UPDATE OF n
    ) UPDATE work_notices dst SET read_at=@now,version=dst.version+1
        FROM selected WHERE dst.id=selected.id AND dst.read_at IS NULL`, args)
	if err != nil {
		return nil, err
	}
	return M{"outcome": "processed"}, nil
}
