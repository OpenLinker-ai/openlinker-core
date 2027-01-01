package collaboration

import (
	"crypto/hmac"
	"errors"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

func (c *command) rowKey(m M) string {
	for _, field := range []string{"op_ref", "create_id", "term_ref", "notice_id", "event_id", "period_key", "comment_id", "inclusion_id", "approval_id", "blocker_id", "offer_id", "file_id", "delivery_id", "session_id", "roster_id", "member_id", "proposal_id", "flow_id", "stage_id", "binding_id", "plan_id", "part_id", "source_ref", "receipt_ref", "proof_ref", "item_id", "id"} {
		if v := str(m, field); v != "" {
			if field == "item_id" && c.kind == "/items" {
				if i := c.loaded[v]; i != nil {
					for _, t := range i.Terms {
						if t.UserID == c.actor && t.Epoch == c.epoch {
							return c.digest("row", []string{field, v, t.ID})
						}
					}
				}
			}
			return c.digest("row", []string{field, v})
		}
	}
	return c.digest("row", m)
}
func (c *command) cursor(snap string, n int, queryDigest string) string {
	offset := strconv.Itoa(n)
	return snap + "." + offset + "." + c.digest("cursor", []any{c.actor, c.epoch, c.incarnation, queryDigest, snap, offset})
}
func (c *command) page(rows []M) (M, error) {
	limit := 20
	if value := c.query.Get("limit"); value != "" {
		n, e := strconv.Atoi(value)
		if e != nil || n < 1 || n > 100 || value != strconv.Itoa(n) {
			return nil, fail(422, "invalid_limit")
		}
		limit = n
	}
	ids := make([]string, 0, len(rows))
	byID := map[string]M{}
	for _, m := range rows {
		key := c.rowKey(m)
		if _, exists := byID[key]; exists {
			key = c.digest("row.collision", m)
		}
		ids = append(ids, key)
		byID[key] = m
	}
	filter := url.Values{}
	for k, v := range c.query {
		if k != "cursor" {
			filter[k] = v
		}
	}
	path := c.kind
	if c.http != nil {
		path = c.http.Request().URL.Path
	}
	login := ""
	if c.http != nil {
		login = c.http.Request().Header.Get("Authorization")
	}
	q := c.digest("query", []any{path, c.realm, filter.Encode(), c.epoch, c.incarnation, c.ticketEpoch(), c.loginVersion, login})
	start := 0
	asOf := c.now
	snap := ""
	if value := c.query.Get("cursor"); value != "" {
		parts := strings.Split(value, ".")
		if len(parts) != 3 || !isID(parts[0]) {
			return nil, fail(404, "unavailable")
		}
		n, e := strconv.Atoi(parts[1])
		if e != nil || n < 1 || !hmac.Equal([]byte(value), []byte(c.cursor(parts[0], n, q))) {
			return nil, fail(404, "unavailable")
		}
		start = n
		snap = parts[0]
		if e = c.tx.QueryRow(c.ctx, `SELECT item_refs,created_at FROM work_snapshots WHERE id=$1 AND user_id=$2 AND epoch=$3 AND query_digest=$4 AND incarnation=$5 AND expires_at>$6`, snap, c.actor, c.epoch, q, c.incarnation, c.now).Scan(&ids, &asOf); e != nil {
			if errors.Is(e, pgx.ErrNoRows) {
				return nil, fail(409, "refresh_required")
			}
			return nil, e
		}
		if n >= len(ids) {
			return nil, fail(404, "unavailable")
		}
	}
	page := []M{}
	for start < len(ids) && len(page) < limit {
		if m := byID[ids[start]]; m != nil {
			page = append(page, m)
		}
		start++
	}
	for start < len(ids) && byID[ids[start]] == nil {
		start++
	}
	var next any
	if start < len(ids) {
		if snap == "" {
			if e := c.lockSubject("snapshots", c.actor); e != nil {
				return nil, e
			}
			if err := c.makeSnapshotRoom(); err != nil {
				return nil, err
			}
			snap = id()
			if _, e := c.tx.Exec(c.ctx, `INSERT INTO work_snapshots(id,user_id,epoch,query_digest,item_refs,incarnation,created_at,expires_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8)`, snap, c.actor, c.epoch, q, ids, c.incarnation, asOf, asOf.Add(5*time.Minute)); e != nil {
				return nil, e
			}
		}
		next = c.cursor(snap, start, q)
	}
	return M{"items": page, "next_cursor": next, "as_of": asOf.UTC()}, nil
}

func (c *command) makeSnapshotRoom() error {
	_, err := c.tx.Exec(c.ctx, `DELETE FROM work_snapshots WHERE user_id=$1 AND epoch=$2 AND (expires_at<=$3 OR id IN (
		SELECT x.id FROM work_snapshots x LEFT JOIN work_inbox_snapshots m ON m.id=x.id
		WHERE x.user_id=$1 AND x.epoch=$2 AND x.expires_at>$3
		ORDER BY x.created_at DESC,m.version DESC NULLS LAST,x.id DESC OFFSET 9))`, c.actor, c.epoch, c.now)
	return err
}
