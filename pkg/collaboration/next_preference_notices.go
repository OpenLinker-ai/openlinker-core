package collaboration

import (
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

var deskCompletion func(*command, []string) error
var deskQueue func(*command, string) error

func deskNoticeQueue(fn func(*command, string) error) {
	if fn == nil || deskQueue != nil {
		panic("invalid desk notice queue")
	}
	deskQueue = fn
}

func deskNoticeCompleted(fn func(*command, []string) error) {
	if fn == nil || deskCompletion != nil {
		panic("invalid desk completion")
	}
	deskCompletion = fn
}

func deskObserveCompletion(c *command, itemID, event string, obsolete []string) {
	fact, ok := metricsActions[nextMetricEvent(event)]
	if !ok || c.itemID != itemID || c.actor == "" || c.normalizing || deskCompletion == nil || !c.notices || c.loaded[itemID] == nil {
		return
	}
	c.metricSavepoint(func(tx *command) error {
		refs, err := inboxIDs(tx, `SELECT o.action_ref::text FROM work_inbox_entries e
 JOIN work_desk_occurrences o ON o.legacy_id=e.id AND o.ended_at IS NULL
 JOIN work_accounts a ON a.user_id=e.user_id AND a.epoch=e.epoch AND a.eligible
 JOIN work_items i ON i.id=e.item_id
 LEFT JOIN work_terms t ON t.item_id=e.item_id AND t.id=e.term_id AND t.ended_at IS NULL
     AND t.user_id=e.user_id AND t.epoch=e.epoch
 CROSS JOIN LATERAL (`+fact+`) f
 WHERE e.id=ANY(@ids::uuid[]) AND e.item_id=@item AND e.user_id=@actor AND e.epoch=@epoch
 AND (e.kind='accept_offer' OR (t.id=@term AND (e.slot=t.slot OR
 (e.kind IN ('fill_seat','verify_offer') AND t.slot='O'))))
 AND f.handled_at>=e.available_since AND f.handled_at<=@now AND (e.hard_until IS NULL OR f.handled_at<e.hard_until)`,
			pgx.NamedArgs{"ids": obsolete, "item": itemID, "actor": c.actor, "epoch": c.epoch, "term": nullableID(c.termID),
				"seq": c.loaded[itemID].Revision, "now": c.now, "offer": nullableID(str(c.metadata, "offer_id")),
				"newTerm": nullableID(str(c.metadata, "term_id")), "blocker": nullableID(str(c.metadata, "blocker_id")),
				"delivery": nullableID(str(c.metadata, "delivery_id")), "decision": nullableID(str(c.metadata, "decision_id")), "round": nullableID(str(c.target, "round_id"))})
		if err != nil || len(refs) != 1 {
			return err
		}
		return deskCompletion(tx, refs)
	})
}

func deskRecordNotice(c *command, e inboxEntry, stage int, subscription, platform, incarnation int64, legacy string) (bool, error) {
	if e.policy != 2 || inboxEvent(e.kind) {
		return legacy != "", nil
	}
	until := c.now.Add(30 * 24 * time.Hour)
	if !e.hard.IsZero() && e.hard.Before(until) {
		until = e.hard
	}
	if !until.After(c.now) {
		return false, nil
	}
	var notice string
	err := c.tx.QueryRow(c.ctx, `INSERT INTO work_next_notices(user_id,epoch,action_ref,stage,channel,created_at,expires_at,
 subscription_generation,platform_generation,incarnation,legacy_id)
 SELECT d.user_id,d.epoch,d.action_ref,$4,'inbox',$5,$6,$7,$8,$9,$10 FROM work_desk_occurrences d
 WHERE d.legacy_id=$1 AND d.user_id=$2 AND d.epoch=$3 AND d.ended_at IS NULL
 ON CONFLICT(action_ref,user_id,epoch,stage,channel) DO NOTHING RETURNING notice_ref::text`,
		e.id, e.user, e.epoch, stage, c.now, until, subscription, platform, incarnation, inboxOptional(legacy)).Scan(&notice)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if c.cfg != nil && c.cfg.WorkNextFeature("push") == "on" {
		recipient := *c
		recipient.actor, recipient.epoch, recipient.eligible, recipient.nextState = e.user, e.epoch, true, nil
		if recipient.nextMode("push") == "on" {
			if deskQueue == nil {
				return false, fail(503, "push_unavailable")
			}
			if err = deskQueue(&recipient, notice); err != nil {
				return false, err
			}
		}
	}
	return true, nil
}

func deskNoticeAllowed(c *command, noticeRef string) (bool, error) {
	if !c.notices || !isID(noticeRef) {
		return false, nil
	}
	var user, legacy string
	var epoch int64
	var stage int
	var from time.Time
	err := c.tx.QueryRow(c.ctx, `SELECT n.user_id::text,n.epoch,o.legacy_id::text,n.stage,GREATEST(u.enabled_from,p.enabled_from)
 FROM work_next_notices n JOIN work_desk_occurrences o ON o.action_ref=n.action_ref
 AND o.user_id=n.user_id AND o.epoch=n.epoch AND o.ended_at IS NULL
 JOIN work_inbox_users u ON u.user_id=n.user_id AND u.epoch=n.epoch
 JOIN work_accounts a ON a.user_id=n.user_id AND a.epoch=n.epoch AND a.eligible AND a.pilot AND NOT a.erased
 JOIN users person ON person.id=a.user_id AND person.disabled_at IS NULL AND person.deleted_at IS NULL
 CROSS JOIN work_inbox_state p
 WHERE n.notice_ref=$1 AND n.expires_at>$2 AND n.created_at<=$2 AND n.incarnation=$3
 AND n.read_at IS NULL AND u.subscribed AND u.subscription_generation=n.subscription_generation
 AND p.singleton AND p.enabled AND p.generation=n.platform_generation AND p.incarnation=n.incarnation
 AND (n.legacy_id IS NULL OR NOT EXISTS(SELECT FROM work_notices m WHERE m.id=n.legacy_id AND m.read_at IS NOT NULL))`,
		noticeRef, c.now, c.incarnation).Scan(&user, &epoch, &legacy, &stage, &from)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	owner := *c
	owner.actor, owner.epoch, owner.eligible, owner.nextState = user, epoch, true, nil
	if owner.nextMode("push") != "on" {
		return false, nil
	}
	e, err := inboxAction(&owner, legacy, false)
	if err != nil {
		if p := knownProblem(err); p != nil && p.status == 404 {
			return false, nil
		}
		return false, err
	}
	if e.policy != 2 || e.snoozed(c.now) || e.highest > stage {
		return false, nil
	}
	e.highest = -1
	point, ok := e.pending(c.now, from)
	return ok && point.level == stage, nil
}

const deskNoticeJoin = `
 FROM work_next_notices n
 JOIN work_desk_occurrences d ON d.action_ref=n.action_ref AND d.user_id=n.user_id AND d.epoch=n.epoch AND d.ended_at IS NULL
 JOIN work_inbox_entries e ON e.id=d.legacy_id AND e.user_id=n.user_id AND e.epoch=n.epoch` + inboxJoins + `
 WHERE n.user_id=@actor AND n.epoch=@epoch AND n.expires_at>@now AND n.legacy_id IS NULL
 AND n.channel='inbox' AND ` + inboxVisible

func deskReadNotice(c *command, commit, replay bool) (M, error) {
	notice := str(c.target, "notice_ref")
	if !isID(notice) {
		return nil, fail(404, "unavailable")
	}
	args := inboxArgs(c)
	args["notice"] = notice
	suffix := ""
	if commit {
		suffix = " FOR UPDATE OF n"
	}
	var revision int64
	err := c.tx.QueryRow(c.ctx, "SELECT n.revision"+deskNoticeJoin+" AND n.notice_ref=@notice"+suffix, args).Scan(&revision)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fail(404, "unavailable")
	}
	if err != nil {
		return nil, err
	}
	if !replay {
		if err = c.match("N", revision); err != nil {
			return nil, err
		}
	}
	if commit && revision == 1 {
		if err = c.resample(); err != nil {
			return nil, err
		}
		tag, err := c.tx.Exec(c.ctx, `UPDATE work_next_notices SET read_at=$2,revision=2 WHERE notice_ref=$1
 AND revision=1 AND expires_at>$2 AND user_id=$3 AND epoch=$4`, notice, c.now, c.actor, c.epoch)
		if err != nil {
			return nil, err
		}
		if tag.RowsAffected() != 1 {
			return nil, fail(409, "stale_revision")
		}
	}
	return M{"recorded": true}, nil
}

func deskNotices(c *command) (M, error) {
	p, err := deskOpenPage(c, "notices")
	if err != nil {
		return nil, err
	}
	args := inboxArgs(c)
	args["start"] = p.AsOf
	rows, err := c.tx.Query(c.ctx, `SELECT n.notice_ref::text,n.revision,n.action_ref::text,n.stage,n.created_at,n.read_at`+
		deskNoticeJoin+` AND n.created_at<=@start ORDER BY n.created_at DESC,n.notice_ref DESC LIMIT 501`, args)
	if err != nil {
		return nil, err
	}
	live := map[string]M{}
	unread := 0
	if p.ID == "" {
		p.Members = []deskMember{}
	}
	for rows.Next() {
		var ref, action string
		var revision int64
		var stage int
		var created time.Time
		var read *time.Time
		if err = rows.Scan(&ref, &revision, &action, &stage, &created, &read); err != nil {
			rows.Close()
			return nil, err
		}
		if len(live) >= 500 {
			p.Complete = false
			continue
		}
		if p.ID == "" {
			p.Members = append(p.Members, deskMember{Ref: ref})
		}
		if read == nil {
			unread++
		}
		live[ref] = M{"notice_ref": ref, "revision": fmt.Sprint("N", revision), "action_ref": action,
			"kind": []string{"ordinary", "due_24h", "overdue"}[stage], "created_at": created.UTC(), "read_at": inboxNullable(inboxTime(read)), "legacy_id": nil}
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	items := []M{}
	k := p.Pos
	for ; k < len(p.Members) && len(items) < p.Filter.Limit; k++ {
		if m := live[p.Members[k].Ref]; m != nil {
			items = append(items, m)
		}
	}
	out := M{"items": items, "unread": nil, "complete": p.Complete, "next": nil}
	if p.Complete {
		out["unread"] = unread
	}
	if k < len(p.Members) {
		out["next"], err = p.cursor(c, "notices", k, "", "", "")
	}
	return out, err
}
