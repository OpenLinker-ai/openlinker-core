package collaboration

import (
	"crypto/hmac"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

func sessionEventCursor(c *command, sid, member string, seq int64) string {
	number := strconv.FormatInt(seq, 10)
	login := c.http.Request().Header.Get("Authorization")
	return number + "." + c.digest("session.events", []any{c.actor, c.epoch, c.incarnation, c.ticketEpoch(), c.loginVersion, login, sid, member, number})
}

func sessionEvents(c *command) (M, error) {
	if err := sessionQuery(c, "after"); err != nil {
		return nil, err
	}
	sid, member := "", ""
	if _, ok := c.target["session_id"]; ok {
		s, err := sessionLoad(c, str(c.target, "session_id"), false, false)
		if err != nil {
			return nil, err
		}
		sid, member = s.ID, s.Member
	}
	var start, high, low int64
	after := c.query.Get("after")
	if after != "" {
		number, _, _ := strings.Cut(after, ".")
		n, err := strconv.ParseInt(number, 10, 64)
		if err != nil || n < 0 || !hmac.Equal([]byte(after), []byte(sessionEventCursor(c, sid, member, n))) {
			return nil, sessionUnavailable()
		}
		start = n
	}
	err := c.tx.QueryRow(c.ctx, `SELECT last_seq,lost_through FROM work_session_streams WHERE user_id=$1 AND epoch=$2 FOR SHARE`, c.actor, c.epoch).Scan(&high, &low)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	if start > high {
		return nil, sessionUnavailable()
	}
	if after != "" && start < low {
		return M{"items": []M{}, "cursor": sessionEventCursor(c, sid, member, high), "gap": true}, nil
	}
	visible, err := freshLegacyFilter(c)
	if err != nil {
		return nil, err
	}
	rows, err := c.tx.Query(c.ctx, `SELECT e.seq,e.session_id::text,e.kind,e.created_at FROM work_session_events e
		JOIN work_sessions s ON s.id=e.session_id
		JOIN work_accounts o ON o.user_id=s.owner_id AND o.epoch=s.owner_epoch AND o.eligible
		LEFT JOIN work_session_members m ON m.session_id=s.id AND m.id=e.member_id AND m.user_id=e.user_id AND m.epoch=e.epoch AND m.status='active'
		WHERE e.user_id=$1 AND e.epoch=$2 AND e.seq>$3 AND e.seq<=$4 AND ($5='' OR e.session_id::text=$5)
			AND ((s.owner_id=e.user_id AND s.owner_epoch=e.epoch AND e.member_id IS NULL) OR s.reserved AND m.id IS NOT NULL)
		`+visible+` ORDER BY e.seq LIMIT 101`, c.actor, c.epoch, max(start, low), high, sid)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []M{}
	var last int64
	for rows.Next() {
		if len(items) == 100 {
			high = last
			break
		}
		var session, kind string
		var at time.Time
		if err = rows.Scan(&last, &session, &kind, &at); err != nil {
			return nil, err
		}
		items = append(items, M{"session_id": session, "kind": kind, "at": at.UTC()})
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	return M{"items": items, "cursor": sessionEventCursor(c, sid, member, high), "gap": false}, nil
}

func sessionMode(c *command) error {
	if c.mode == "on" && c.feature("sessions") == "on" {
		return nil
	}
	var installed bool
	if err := c.tx.QueryRow(c.ctx, "SELECT to_regclass('public.work_session_members') IS NOT NULL").Scan(&installed); err != nil || !installed {
		return err
	}
	_, err := c.tx.Exec(c.ctx, `UPDATE work_session_members SET status='ended',version=version+1,ended_at=clock_timestamp(),token_digest=NULL,check_code=NULL
		WHERE status IN ('invited','applied')`)
	return err
}

func sessionTick(c *command) error {
	var installed bool
	if err := c.tx.QueryRow(c.ctx, "SELECT to_regclass('public.work_sessions') IS NOT NULL").Scan(&installed); err != nil || !installed {
		return err
	}
	for _, q := range []string{
		`WITH due AS (SELECT m.id FROM work_session_members m JOIN work_sessions s ON s.id=m.session_id
			WHERE m.status<>'ended' AND (
				(m.status<>'active' AND (m.expires_at<=clock_timestamp() OR m.invite_epoch<>(SELECT invite_epoch FROM work_mode WHERE singleton)))
				OR NOT EXISTS (SELECT FROM work_accounts o WHERE o.user_id=s.owner_id AND o.epoch=s.owner_epoch AND o.eligible)
				OR (m.user_id IS NOT NULL AND NOT EXISTS(SELECT FROM work_accounts a WHERE a.user_id=m.user_id AND a.epoch=m.epoch AND a.eligible)))
			ORDER BY s.id,m.expires_at,m.id LIMIT 200 FOR NO KEY UPDATE OF s SKIP LOCKED)
			UPDATE work_session_members m SET status='ended',version=version+1,ended_at=clock_timestamp(),check_code=NULL,token_digest=NULL
			FROM due WHERE due.id=m.id`,
		`WITH due AS (SELECT p.id FROM work_session_proposals p JOIN work_sessions s ON s.id=p.session_id
			WHERE p.state='pending' AND (p.expires_at<=clock_timestamp() OR s.state<>'active'
				OR NOT EXISTS (SELECT FROM work_accounts o WHERE o.user_id=s.owner_id AND o.epoch=s.owner_epoch AND o.eligible)
				OR NOT EXISTS(SELECT FROM work_session_members m JOIN work_accounts a ON a.user_id=m.user_id AND a.epoch=m.epoch AND a.eligible
					WHERE m.id=p.member_id AND m.status='active' AND m.version=p.member_version))
			ORDER BY s.id,p.expires_at,p.id LIMIT 200 FOR NO KEY UPDATE OF s SKIP LOCKED)
			UPDATE work_session_proposals p SET state=CASE WHEN p.expires_at<=clock_timestamp() THEN 'expired' ELSE 'revoked' END,
				closed_at=clock_timestamp(),body=NULL FROM due WHERE due.id=p.id`,
		`WITH cutoff AS (SELECT user_id,epoch,seq FROM work_session_events
			WHERE created_at<=clock_timestamp()-interval '168 hours' ORDER BY created_at,user_id,epoch,seq LIMIT 1000),
			bounds AS (SELECT user_id,epoch,max(seq) AS last FROM cutoff GROUP BY user_id,epoch),
			locked AS (SELECT s.user_id,s.epoch,b.last FROM work_session_streams s JOIN bounds b USING(user_id,epoch)
				ORDER BY s.user_id,s.epoch FOR UPDATE OF s SKIP LOCKED),
			advanced AS (UPDATE work_session_streams s SET lost_through=greatest(s.lost_through,l.last)
				FROM locked l WHERE s.user_id=l.user_id AND s.epoch=l.epoch RETURNING s.user_id,s.epoch,s.lost_through)
			DELETE FROM work_session_events e USING advanced a WHERE e.user_id=a.user_id AND e.epoch=a.epoch AND e.seq<=a.lost_through`,
	} {
		if _, err := c.tx.Exec(c.ctx, q); err != nil {
			return err
		}
	}
	return nil
}
