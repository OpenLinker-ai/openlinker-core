package collaboration

import (
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

func deskGuard(c *command, result M) error {
	if c.kind == "desk.read" {
		_, err := deskReadNotice(c, false, result != nil)
		return err
	}
	r, err := deskResolve(c, "desk", str(c.target, "action_ref"))
	if err != nil {
		return err
	}
	if result != nil {
		return nil
	}
	_, err = deskCheckMutation(c, r)
	return err
}

func deskCheckMutation(c *command, r deskRow) (time.Time, error) {
	if c.condition != r.revision {
		return time.Time{}, fail(409, "stale_revision")
	}
	var until time.Time
	switch c.kind {
	case "desk.snooze":
		raw := str(c.input, "until")
		requested, ok := parseInboxInstant(raw)
		if !ok || !strings.HasSuffix(raw, "Z") {
			return until, fail(422, "invalid_snooze")
		}
		until, ok = deskWake(r.Kind, r.legacy != "", c.now, requested, r.Due, r.Hard)
		if !ok || !r.canSnooze {
			return time.Time{}, fail(422, "invalid_snooze")
		}
	case "desk.resume":
		if !r.effective.After(c.now) || r.Lane != "later" {
			return until, fail(409, "stale_revision")
		}
	case "desk.remind":
		if r.recipient == "" || r.recipientKey == "" || str(c.input, "recipient_ref") != r.recipient {
			return until, fail(404, "unavailable")
		}
	default:
		return until, fail(404, "unavailable")
	}
	if !slices.Contains(r.Allowed, c.kind) {
		return time.Time{}, fail(404, "unavailable")
	}
	if r.ItemID != "" {
		c.bind(r.ItemID, "")
	}
	return until, nil
}

func deskCommit(c *command) (M, error) {
	if c.kind == "desk.read" {
		return deskReadNotice(c, true, false)
	}
	ref := str(c.target, "action_ref")
	source, key, err := deskLocate(c, "desk", ref)
	if err != nil {
		return nil, err
	}
	if source == "work" {
		if err = inboxLockItems(c, []string{key}); err != nil {
			return nil, err
		}
	} else if err = c.lockSubject("desk.action", ref); err != nil {
		return nil, err
	}
	if c.kind == "desk.remind" {
		if err = c.lockSubject("desk.reminder", c.actor); err != nil {
			return nil, err
		}
	}
	var entry inboxEntry
	if source == "work" && c.kind != "desk.remind" {
		var legacy string
		err = c.tx.QueryRow(c.ctx, `SELECT legacy_id::text FROM work_desk_occurrences WHERE action_ref=$1
 AND user_id=$2 AND epoch=$3 AND ended_at IS NULL`, ref, c.actor, c.epoch).Scan(&legacy)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fail(404, "unavailable")
		}
		if err != nil {
			return nil, err
		}
		entry, err = inboxAction(c, legacy, true)
		if err != nil {
			return nil, err
		}
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	r, err := deskResolve(c, "desk", ref)
	if err != nil {
		return nil, err
	}
	until, err := deskCheckMutation(c, r)
	if err != nil {
		return nil, err
	}
	if c.kind == "desk.remind" {
		return deskRemind(c, r)
	}
	var version int64
	if r.legacy != "" {
		if entry.id != r.legacy || entry.policy != 2 || entry.version != r.preference {
			return nil, fail(409, "stale_revision")
		}
		version, err = inboxApplySnooze(c, entry, c.input["until"])
	} else {
		requested, _ := parseInboxInstant(str(c.input, "until"))
		err = c.tx.QueryRow(c.ctx, `INSERT INTO work_desk_preferences AS p(action_ref,user_id,epoch,source,source_key,
 version,policy,requested_until,effective_until,updated_at) VALUES($1,$2,$3,$4,$5,1,2,$6,$7,$8)
 ON CONFLICT(action_ref) DO UPDATE SET version=p.version+1,requested_until=$6,effective_until=$7,updated_at=$8
 WHERE p.user_id=$2 AND p.epoch=$3 AND p.version=$9 RETURNING version`,
			r.ref, c.actor, c.epoch, r.source, r.Key, inboxNullable(requested), inboxNullable(until), c.now, r.preference).Scan(&version)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fail(409, "stale_revision")
		}
	}
	if err != nil {
		return nil, err
	}
	result := M{"preference_version": version}
	if c.kind == "desk.snooze" {
		result["until"] = until.UTC().Format(time.RFC3339Nano)
	}
	return result, nil
}

func deskRemind(c *command, r deskRow) (M, error) {
	var user, action string
	var epoch, subscription, platform, incarnation int64
	var since *time.Time
	err := c.tx.QueryRow(c.ctx, `SELECT e.user_id::text,e.epoch,d.action_ref::text,u.subscription_generation,
 p.generation,p.incarnation,CASE WHEN p.enabled AND u.subscribed THEN GREATEST(u.enabled_from,p.enabled_from) END
 FROM work_inbox_entries e JOIN work_desk_occurrences d ON d.legacy_id=e.id AND d.ended_at IS NULL
 JOIN work_inbox_users u ON u.user_id=e.user_id AND u.epoch=e.epoch CROSS JOIN work_inbox_state p
 WHERE e.id=$1 AND e.user_id<>$2 AND e.item_id=$3 AND e.kind='answer' AND p.singleton FOR UPDATE OF e,u`,
		r.recipientKey, c.actor, r.ItemID).Scan(&user, &epoch, &action, &subscription, &platform, &incarnation, &since)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fail(404, "unavailable")
	}
	if err != nil {
		return nil, err
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	owner := *c
	owner.actor, owner.epoch, owner.eligible, owner.nextState = user, epoch, true, nil
	e, err := inboxAction(&owner, r.recipientKey, false)
	if err != nil {
		return nil, err
	}
	if r.recipient != deskOpaque(c, "recipient", e.source, action) {
		return nil, fail(409, "stale_revision")
	}
	var quota, duplicate bool
	err = c.tx.QueryRow(c.ctx, `SELECT (SELECT count(*) FROM work_next_reminders WHERE requester_id=$1 AND created_at>=$2)>=10,
 EXISTS(SELECT FROM work_next_reminders WHERE action_ref=$3 AND user_id=$4 AND epoch=$5 AND created_at>$6)`,
		c.actor, c.now.UTC().Truncate(24*time.Hour), action, user, epoch, c.now.Add(-24*time.Hour)).Scan(&quota, &duplicate)
	if err != nil {
		return nil, err
	}
	if quota || duplicate {
		return nil, fail(429, "reminder_limit")
	}
	tag, err := c.tx.Exec(c.ctx, `INSERT INTO work_next_reminders(op_ref,requester_id,requester_epoch,intent_id,user_id,epoch,action_ref,created_at)
 SELECT o.op_ref,o.user_id,o.epoch,o.intent_id,$4,$5,$6,$7 FROM work_next_operations o
 WHERE o.op_ref=$1 AND o.user_id=$2 AND o.epoch=$3 AND o.state='open' AND o.kind='desk.remind'`,
		c.opRef, c.actor, c.epoch, user, epoch, action, c.now)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != 1 {
		return nil, fail(409, "ticket_closed")
	}
	result := M{"recorded": true}
	if since == nil || !c.notices || incarnation != c.incarnation || e.snoozed(c.now) {
		return result, nil
	}
	point, ok := e.pending(c.now, *since)
	if !ok {
		return result, nil
	}
	inserted, err := deskRecordNotice(c, e, point.level, subscription, platform, incarnation, "")
	if err != nil {
		return nil, err
	}
	if inserted {
		_, err = c.tx.Exec(c.ctx, `UPDATE work_inbox_entries SET highest_delivered=$2 WHERE id=$1 AND highest_delivered<$2`, e.id, point.level)
	}
	return result, err
}
