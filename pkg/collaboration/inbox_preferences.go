package collaboration

import (
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

func inboxPreferenceGuard(c *command, result M) error {
	if result != nil {
		if _, err := inboxGetPreference(c); err != nil {
			if p := knownProblem(err); p == nil || p.status != 404 {
				return err
			}
			delete(result, "preference_version")
		}
		return nil
	}
	if c.opRef != "" && len(c.input) == 0 {
		_, err := inboxGetPreference(c)
		return err
	}
	subject := str(c.target, "subject")
	if !validInboxPreference(subject, c.input) {
		return fail(422, "invalid_preference")
	}
	pref, err := inboxGetPreference(c)
	if err != nil {
		return err
	}
	if pref["type"] != c.input["type"] {
		return fail(404, "unavailable")
	}
	if pref["type"] == "snooze" {
		e, err := inboxAction(c, subject, false)
		if err != nil {
			return err
		}
		if _, ok := e.parseSnooze(c.now, c.input["value"]); !ok {
			return fail(422, "invalid_snooze")
		}
	}
	return nil
}

func inboxGetPreference(c *command) (M, error) {
	subject := str(c.target, "subject")
	if subject == "subscribe" {
		if !c.notices {
			return nil, fail(404, "unavailable")
		}
		var enabled bool
		var version int64
		err := c.tx.QueryRow(c.ctx, `SELECT COALESCE(u.subscribed,true),COALESCE(u.preference_version,0)
            FROM work_accounts a LEFT JOIN work_inbox_users u ON u.user_id=a.user_id AND u.epoch=a.epoch
            WHERE a.user_id=$1 AND a.epoch=$2 AND a.eligible`, c.actor, c.epoch).Scan(&enabled, &version)
		if err != nil {
			return nil, err
		}
		return M{"type": "subscribe", "value": enabled, "preference_version": version}, nil
	}
	if !isID(subject) {
		return nil, fail(404, "unavailable")
	}
	e, err := inboxAction(c, subject, false)
	if err == nil {
		var value any
		if e.snoozed(c.now) {
			value = e.snoozeEnd
		}
		return M{"type": "snooze", "value": value, "preference_version": e.version}, nil
	}
	if p := knownProblem(err); p == nil || p.status != 404 {
		return nil, err
	}
	var archived bool
	var version int64
	err = c.tx.QueryRow(c.ctx, `
        SELECT COALESCE(a.archived,false),COALESCE(a.version,0)
        FROM work_items i JOIN work_terms t ON t.item_id=i.id AND t.ended_at IS NULL
        JOIN work_accounts u ON u.user_id=t.user_id AND u.epoch=t.epoch AND u.eligible
        LEFT JOIN work_archives a ON a.item_id=i.id AND a.user_id=t.user_id AND a.epoch=t.epoch
        WHERE i.id=$1 AND t.user_id=$2 AND t.epoch=$3 AND i.state IN ('accepted','canceled')
          AND (i.hold_until IS NULL OR i.hold_until>$4) LIMIT 1`, subject, c.actor, c.epoch, c.now).Scan(&archived, &version)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fail(404, "unavailable")
	}
	if err != nil {
		return nil, err
	}
	return M{"type": "archive", "value": archived, "preference_version": version}, nil
}

func inboxSetPreference(c *command) (M, error) {
	subject := str(c.target, "subject")
	if !validInboxPreference(subject, c.input) {
		return nil, fail(422, "invalid_preference")
	}
	var version int64
	var err error
	switch c.input["type"] {
	case "subscribe":
		if !c.notices {
			return nil, fail(404, "unavailable")
		}
		version, err = inboxSubscribe(c, c.input["value"].(bool))
	case "archive":
		version, err = inboxArchive(c, subject, c.input["value"].(bool))
	case "snooze":
		version, err = inboxSnooze(c, subject, c.input["value"])
	}
	if err != nil {
		return nil, err
	}
	return M{"outcome": "saved", "preference_version": version}, nil
}

func inboxSubscribe(c *command, value bool) (int64, error) {
	if err := inboxEnsureUser(c, c.actor, c.epoch); err != nil {
		return 0, err
	}
	var current bool
	var version int64
	err := c.tx.QueryRow(c.ctx, `SELECT subscribed,preference_version FROM work_inbox_users
        WHERE user_id=$1 AND epoch=$2 FOR UPDATE`, c.actor, c.epoch).Scan(&current, &version)
	if err != nil {
		return 0, err
	}
	if err = c.match("P", version); err != nil {
		return 0, err
	}
	if current == value {
		if version > 0 {
			return version, nil
		}
		_, err = c.tx.Exec(c.ctx, "UPDATE work_inbox_users SET preference_version=1 WHERE user_id=$1 AND epoch=$2", c.actor, c.epoch)
		return 1, err
	}
	if err = c.resample(); err != nil {
		return 0, err
	}
	_, err = c.tx.Exec(c.ctx, `
        UPDATE work_inbox_users SET subscribed=$3,subscription_generation=subscription_generation+1,
            preference_version=preference_version+1,enabled_from=CASE WHEN $3::boolean THEN $4::timestamptz END
        WHERE user_id=$1 AND epoch=$2`, c.actor, c.epoch, value, c.now)
	if err != nil {
		return 0, err
	}
	return version + 1, inboxReschedule(c, false)
}

func inboxArchive(c *command, subject string, value bool) (int64, error) {
	if err := inboxLockItems(c, []string{subject}); err != nil {
		return 0, err
	}
	pref, err := inboxGetPreference(c)
	if err != nil {
		return 0, err
	}
	if pref["type"] != "archive" {
		return 0, fail(404, "unavailable")
	}
	version := num(pref, "preference_version")
	if err = c.match("P", version); err != nil {
		return 0, err
	}
	if version > 0 && pref["value"] == value {
		return version, nil
	}
	if err = inboxEnsureUser(c, c.actor, c.epoch); err != nil {
		return 0, err
	}
	_, err = c.tx.Exec(c.ctx, `
        INSERT INTO work_archives(user_id,epoch,item_id,archived,version) VALUES ($1,$2,$3,$4,1)
        ON CONFLICT(user_id,epoch,item_id) DO UPDATE SET archived=EXCLUDED.archived,version=work_archives.version+1`,
		c.actor, c.epoch, subject, value)
	return version + 1, err
}

func inboxSnooze(c *command, subject string, value any) (int64, error) {
	action, err := inboxAction(c, subject, false)
	if err != nil {
		return 0, err
	}
	if err = inboxLockItems(c, []string{action.item}); err != nil {
		return 0, err
	}
	action, err = inboxAction(c, subject, true)
	if err != nil {
		return 0, err
	}
	if err = c.match("P", action.version); err != nil {
		return 0, err
	}
	if err = c.resample(); err != nil {
		return 0, err
	}
	return inboxApplySnooze(c, action, value)
}

func inboxApplySnooze(c *command, action inboxEntry, value any) (int64, error) {
	subject := action.id
	var err error
	until, ok := action.parseSnooze(c.now, value)
	if !ok {
		return 0, fail(422, "invalid_snooze")
	}
	var requested time.Time
	if raw, ok := value.(string); ok && action.policy == 2 {
		requested, _ = parseInboxInstant(raw)
	}
	if until.IsZero() && !action.snoozed(c.now) || until.Equal(action.snoozeEnd) && action.snoozed(c.now) && requested.Equal(action.requested) {
		if action.version > 0 {
			return action.version, nil
		}
		_, err = c.tx.Exec(c.ctx, "UPDATE work_inbox_entries SET snooze_version=1 WHERE id=$1", subject)
		return 1, err
	}
	var start time.Time
	if !until.IsZero() {
		start = c.now
	}
	if action.policy == 2 {
		_, err = c.tx.Exec(c.ctx, `UPDATE work_inbox_entries SET snooze_at=$2,snooze_until=$3,
        requested_until=$4,snooze_version=snooze_version+1 WHERE id=$1`,
			subject, inboxNullable(start), inboxNullable(until), inboxNullable(requested))
	} else {
		_, err = c.tx.Exec(c.ctx, `
        UPDATE work_inbox_entries SET snooze_at=$2,snooze_until=$3,snooze_version=snooze_version+1
        WHERE id=$1`, subject, inboxNullable(start), inboxNullable(until))
	}
	if err != nil {
		return 0, err
	}
	_, err = c.tx.Exec(c.ctx, `
        UPDATE work_outbox SET run_at=GREATEST(semantic_at,COALESCE($2::timestamptz,$3::timestamptz)),claim_ref=NULL,claim_until=NULL
        WHERE entry_id=$1 AND level=0 AND completed_at IS NULL`, subject, inboxNullable(until), c.now)
	return action.version + 1, err
}
