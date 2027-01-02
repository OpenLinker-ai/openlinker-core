package collaboration

import (
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

func init() {
	for _, kind := range []string{"tracking.preview", "tracking.create", "tracking.refresh", "tracking.acknowledge", "tracking.end"} {
		nextAction(kind, func(c *command) (M, error) { return trackingOperation(c, nil, true) }, func(c *command, result M) error { _, e := trackingOperation(c, result, false); return e })
	}
}

func checkPreviewCreate(c *command, purpose string, i *item, group string, revision int64, fingerprint string, data, display M, limit time.Time) (M, error) {
	generation, e := checkGeneration(c, purpose == "regression")
	if e != nil {
		return nil, e
	}
	if e = c.lockSubject("check_previews", c.termID); e != nil {
		return nil, e
	}
	var count int
	e = c.tx.QueryRow(c.ctx, `SELECT (SELECT count(*) FROM work_check_previews WHERE item_id=$1 AND lead_term=$2 AND used_at IS NULL AND expires_at>$3)
 +(SELECT count(*) FROM work_previews WHERE item_id=$1 AND lead_term=$2 AND used_at IS NULL AND expires_at>$3)`, i.ID, c.termID, c.now).Scan(&count)
	if e != nil {
		return nil, e
	}
	if count >= 5 {
		return nil, retryAfter(60)
	}
	ref := id()
	expires := checkEarlier(c.now.Add(10*time.Minute), limit)
	if !c.now.Before(expires) {
		return nil, fail(410, "preview_expired")
	}
	_, e = c.tx.Exec(c.ctx, `INSERT INTO work_check_previews(id,purpose,actor,epoch,item_id,lead_term,group_id,revision,generation,fingerprint,data,created_at,expires_at)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`, ref, purpose, c.actor, c.epoch, i.ID, c.termID, nullableID(group), revision, generation, fingerprint, data, c.now, expires)
	if e != nil {
		return nil, e
	}
	c.once("display")
	return M{"preview_ref": ref, "expires_at": expires, "display": display}, nil
}

func checkPreviewRead(c *command, purpose string, i *item, group string, revision int64) (M, string, time.Time, error) {
	var data M
	var saved, generation string
	var expires time.Time
	var used bool
	key := str(c.input, "preview_ref")
	if !isID(key) {
		return nil, "", expires, fail(422, "invalid_preview")
	}
	actual, e := checkGeneration(c, purpose == "regression")
	if e != nil {
		return nil, "", expires, e
	}
	e = c.tx.QueryRow(c.ctx, `SELECT data,fingerprint,generation,expires_at,used_at IS NOT NULL FROM work_check_previews
 WHERE id=$1 AND purpose=$2 AND actor=$3 AND epoch=$4 AND item_id=$5 AND lead_term=$6 AND group_id IS NOT DISTINCT FROM $7::uuid AND revision=$8 FOR UPDATE`, key, purpose, c.actor, c.epoch, i.ID, c.termID, nullableID(group), revision).Scan(&data, &saved, &generation, &expires, &used)
	if errors.Is(e, pgx.ErrNoRows) {
		return nil, "", expires, fail(409, "preview_unavailable")
	}
	if e != nil {
		return nil, "", expires, e
	}
	if used || generation != actual {
		return nil, "", expires, fail(409, "preview_changed")
	}
	if e = c.resample(); e != nil {
		return nil, "", expires, e
	}
	if !c.now.Before(expires) {
		return nil, "", expires, fail(410, "preview_expired")
	}
	return data, saved, expires, nil
}
func checkPreviewConsume(c *command) error {
	if e := c.resample(); e != nil {
		return e
	}
	tag, e := c.tx.Exec(c.ctx, "UPDATE work_check_previews SET used_at=$2,data='{}' WHERE id=$1 AND used_at IS NULL AND expires_at>$2", str(c.input, "preview_ref"), c.now)
	if e != nil {
		return e
	}
	if tag.RowsAffected() != 1 {
		return fail(410, "preview_expired")
	}
	return nil
}

func trackingPersonal(c *command, result M, write bool) (M, error) {
	i, e := c.myItem(str(c.target, "item_id"))
	if e != nil {
		return nil, e
	}
	lead := c.mine(i, "L")
	if lead == nil || i.Frozen || i.cleared(c.now) || c.termID != "" && c.termID != lead.ID {
		return nil, fail(404, "unavailable")
	}
	c.bind(i.ID, lead.ID)
	if result != nil {
		if ref := str(result, "group_id"); ref != "" {
			g, e := checkGroupLoad(c, ref, false)
			if e != nil {
				return nil, e
			}
			if g.item != i.ID || g.lead != lead.ID || g.required {
				return nil, fail(404, "unavailable")
			}
		}
		return nil, nil
	}
	if !i.inProgress() {
		return nil, fail(409, "item_not_working")
	}
	if e = c.match("J", i.Revision); e != nil {
		return nil, e
	}
	if c.kind == "tracking.preview" {
		cat, e := checkCatalogLoad(c.cfg)
		if e != nil {
			return nil, e
		}
		selection, e := checkSelection(c, cat, c.input, false, false)
		if e != nil || !write {
			return nil, e
		}
		return checkPreviewCreate(c, "tracking", i, "", i.Revision, str(selection, "fingerprint"), c.input, obj(selection, "display"), selection["expires_at"].(time.Time))
	}
	data, saved, _, e := checkPreviewRead(c, "tracking", i, "", i.Revision)
	if e != nil || !write {
		return nil, e
	}
	ref, e := checkGroupCreate(c, i, data, saved, false)
	if e != nil {
		return nil, e
	}
	if e = checkPreviewConsume(c); e != nil {
		return nil, e
	}
	return M{"group_id": ref, "revision": 1}, nil
}

func trackingOperation(c *command, result M, write bool) (M, error) {
	if c.kind == "tracking.preview" || c.kind == "tracking.create" {
		return trackingPersonal(c, result, write)
	}
	v, e := checkViewLoad(c, str(c.target, "group_id"), write)
	if e != nil {
		return nil, e
	}
	g := v.g
	if result != nil {
		return nil, nil
	}
	if e = c.match("X", g.revision); e != nil {
		return nil, e
	}
	if g.ended != nil {
		return nil, fail(409, "group_ended")
	}
	out := M{}
	switch c.kind {
	case "tracking.end":
		reason := str(c.input, "reason")
		if g.required {
			return nil, fail(409, "required_checks")
		}
		if reason != "manual" && reason != "completed" {
			return nil, fail(422, "invalid_reason")
		}
		if reason == "completed" && v.targetReason(c) != "ready" {
			return nil, fail(409, "requirements_changed")
		}
		if !write {
			return nil, nil
		}
		if e = checkEndGroup(c, g.id, reason); e != nil {
			return nil, e
		}
		return M{"ended": true}, nil
	case "tracking.refresh":
		if v.conn == nil {
			return nil, fail(409, "connection_unavailable")
		}
		if !write {
			return nil, nil
		}
		if e = c.limit("check_refresh", g.id, time.Minute, 10); e != nil {
			return nil, e
		}
		_, e = c.tx.Exec(c.ctx, `UPDATE work_check_targets SET next_check_at=LEAST(next_check_at,$2)
   WHERE group_id=$1 AND (attempts=0 OR next_check_at<=$2)`, g.id, c.now)
		if e != nil {
			return nil, e
		}
		return M{"queued": true}, nil
	case "tracking.acknowledge":
		var chosen *checkTarget
		for n := range v.targets {
			t := &v.targets[n]
			if t.id == str(c.input, "target_ref") && t.observation == str(c.input, "observation_ref") {
				chosen = t
			}
		}
		if chosen == nil || !v.canContact(c, *chosen) {
			return nil, fail(409, "observation_changed")
		}
		var when *time.Time
		if c.input["remind_at"] != nil {
			d, e := checkTime(str(c.input, "remind_at"))
			if e != nil || !d.After(c.now) || d.After(c.now.Add(30*day)) {
				return nil, fail(422, "invalid_reminder")
			}
			when = &d
		}
		if !write {
			return nil, nil
		}
		if e = c.resample(); e != nil {
			return nil, e
		}
		if !v.canContact(c, *chosen) || reached(c.now, when) {
			return nil, fail(409, "observation_changed")
		}
		if e = checkClearReminders(c, g.id, chosen.id); e != nil {
			return nil, e
		}
		_, e = c.tx.Exec(c.ctx, `INSERT INTO work_target_contacts(group_id,target_id,observation_ref,lead_term,binding_epoch,stage,contacted_at,remind_at)
  VALUES($1,$2,$3,$4,$5,$6,$7,$8)`, g.id, chosen.id, chosen.observation, g.lead, g.bindingEpoch, chosen.stage+1, c.now, when)
		if e != nil {
			return nil, e
		}
		if e = checkBump(c, g.id); e != nil {
			return nil, e
		}
		out["revision"] = g.revision + 1
		return out, nil
	default:
		return nil, fail(422, "invalid_operation")
	}
}

func checkBump(c *command, group string) error {
	_, e := c.tx.Exec(c.ctx, "UPDATE work_check_groups SET revision=revision+1 WHERE id=$1", group)
	return e
}

func checkEndGroup(c *command, ref, reason string) error {
	if e := checkClearReminders(c, ref, ""); e != nil {
		return e
	}
	if _, e := c.tx.Exec(c.ctx, "UPDATE work_check_groups SET ended_at=$2,end_reason=$3,revision=revision+1 WHERE id=$1 AND ended_at IS NULL", ref, c.now, reason); e != nil {
		return e
	}
	_, e := c.tx.Exec(c.ctx, "UPDATE work_check_targets SET lease_until=NULL,lease_generation=lease_generation+1 WHERE group_id=$1", ref)
	return e
}

func checkClearReminders(c *command, group, target string) error {
	_, e := c.tx.Exec(c.ctx, `UPDATE work_target_contacts SET remind_at=NULL WHERE group_id=$1 AND ($2::uuid IS NULL OR target_id=$2) AND remind_at IS NOT NULL`, group, nullableID(target))
	return e
}
