package collaboration

import (
	"errors"
	"github.com/jackc/pgx/v5"
	"time"
)

func init() {
	const stem = "/items/:item_id"
	addRead(stem+"/work", "", workArea)
	addRead(stem+"/blockers", "", readBlockers)
	addRead(stem+"/blockers/:blocker_id", "", readBlockers)
	addAction("blocker.open", "POST", stem+"/blockers", 201, "J", "", changeBlocker)
	addAction("blocker.answer", "POST", stem+"/blockers/:blocker_id/answer", 200, "J", "", changeBlocker)
	addAction("blocker.resolve", "POST", stem+"/blockers/:blocker_id/resolve", 200, "J", "", changeBlocker)
	for _, k := range []string{"blocker.open", "blocker.answer", "blocker.resolve"} {
		addGuard(k, blockerGuard)
	}
	allowDrain("blocker.answer", "blocker.resolve")
}

func (c *command) blockers(i *item, onlyActive bool, key string, canWork bool) ([]M, error) {
	if i.Frozen {
		return nil, fail(404, "unavailable")
	}
	if i.cleared(c.now) {
		return nil, fail(410, "body_removed")
	}
	owner, lead := c.mine(i, "O"), c.mine(i, "L")
	if owner == nil && lead == nil {
		return nil, fail(404, "unavailable")
	}
	var o, l any
	if owner != nil {
		o = owner.ID
	}
	if lead != nil {
		l = lead.ID
	}
	rows, e := c.tx.Query(c.ctx, `SELECT id::text,owner_term::text,lead_term::text,version,kind,mode,state,text,answer,reason,created_at,updated_at
 FROM work_blockers WHERE item_id=$1 AND (owner_term=$2 OR lead_term=$3) AND ($4='' OR id::text=$4)
 AND (NOT $5 OR state<>'closed') ORDER BY created_at DESC,id DESC`, i.ID, o, l, key, onlyActive)
	if e != nil {
		return nil, e
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (M, error) {
		var id, ot, lt, kind, mode, state, text string
		var answer, reason *string
		var created, updated time.Time
		var version int64
		if err := r.Scan(&id, &ot, &lt, &version, &kind, &mode, &state, &text, &answer, &reason, &created, &updated); err != nil {
			return nil, err
		}
		allowed := []string{}
		if canWork && i.State == "working" && state != "closed" {
			if o == ot && state == "open" && mode == "ask_owner" {
				allowed = append(allowed, "answer")
			}
			if l == lt {
				allowed = append(allowed, "resolve")
			}
		}
		return M{"item_id": i.ID, "revision": c.revision(i), "blocker_id": id, "owner_term": ot, "lead_term": lt, "version": version, "kind": kind, "mode": mode, "state": state, "text": text,
			"answer": answer, "reason": reason, "created_at": created.UTC(), "updated_at": updated.UTC(), "allowed_actions": allowed}, nil
	})
}

func readBlockers(c *command) (M, error) {
	i, err := c.myItem(str(c.target, "item_id"))
	if err != nil {
		return nil, err
	}
	key := str(c.target, "blocker_id")
	child, e := c.childActions(i)
	if e != nil {
		return nil, e
	}
	rows, e := c.blockers(i, false, key, child.canWork())
	if e != nil {
		return nil, e
	}
	if key != "" {
		if len(rows) != 1 {
			return nil, fail(404, "unavailable")
		}
		return rows[0], nil
	}
	return c.page(rows)
}

func workArea(c *command) (M, error) {
	i, err := c.myItem(str(c.target, "item_id"))
	if err != nil {
		return nil, err
	}
	l := c.mine(i, "L")
	if l == nil || i.Frozen {
		return nil, fail(404, "unavailable")
	}
	if i.cleared(c.now) {
		return nil, fail(410, "body_removed")
	}
	var handover *string
	err = c.tx.QueryRow(c.ctx, `SELECT handover FROM work_offers WHERE item_id=$1 AND accepted_term=$2 AND stage='accepted'`, i.ID, l.ID).Scan(&handover)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	child, e := c.childActions(i)
	if e != nil {
		return nil, e
	}
	rows, e := c.blockers(i, true, "", child.canWork())
	if e != nil {
		return nil, e
	}
	var current M
	if len(rows) > 0 {
		current = rows[0]
	}
	last, e := c.lastChange(i)
	if e != nil {
		return nil, e
	}
	missing := []string{}
	for _, s := range i.slots() {
		if i.seat(s) == nil {
			missing = append(missing, s)
		}
	}
	ready := len(missing) == 0 && i.seat("O") != nil
	if busy, e := flowBlocked(c, i.ID); e != nil {
		return nil, e
	} else if busy {
		missing = append(missing, "flow_active")
	}
	if i.ReviewMode == "unanimous" && c.feature("consensus") == "disabled" {
		missing = append(missing, "consensus_disabled")
	}
	canPrepare := i.State == "working"
	allowed := []string{}
	if canPrepare && child.canWork() {
		if len(missing) == 0 {
			allowed = append(allowed, "preview")
		}
		if current == nil && c.mode == "on" {
			allowed = append(allowed, "record_blocker")
		} else if current != nil {
			allowed = append(allowed, "resolve")
		}
	}
	allowed = append(allowed, "leave")
	result := M{"item_id": i.ID, "revision": c.revision(i), "lead_term": l.ID, "brief_ref": i.BriefRef, "criteria": i.Brief["criteria"], "roles_ready": ready,
		"may_prepare": canPrepare, "missing": missing, "handover": handover, "blocker": current, "last_change": last, "allowed_actions": allowed, "next_version": i.NextVersion, "extensions": i.Extensions}
	if child.view != nil {
		result["child"] = child.view
	}
	return result, nil
}

func blockerGuard(c *command, result M) error {
	i, e := c.myItem(str(c.target, "item_id"))
	if e != nil {
		return e
	}
	if i.Frozen || i.cleared(c.now) {
		return fail(404, "unavailable")
	}
	slot := "L"
	if c.kind == "blocker.answer" {
		slot = "O"
	}
	actor := c.mine(i, slot)
	if actor == nil || c.termID != "" && c.termID != actor.ID {
		return fail(404, "unavailable")
	}
	key := str(c.target, "blocker_id")
	if key == "" && result != nil {
		key = str(result, "blocker_id")
	}
	if key != "" {
		a, e := c.blockers(i, false, key, false)
		if e != nil {
			return e
		}
		if len(a) != 1 || slot == "L" && str(a[0], "lead_term") != actor.ID || slot == "O" && str(a[0], "owner_term") != actor.ID {
			return fail(404, "unavailable")
		}
	}
	c.bind(i.ID, actor.ID)
	return nil
}

func changeBlocker(c *command) (M, error) {
	i, e := c.item(str(c.target, "item_id"))
	if e != nil {
		return nil, e
	}
	if e = c.match("J", i.Revision); e != nil {
		return nil, e
	}
	if i.State != "working" || i.Frozen {
		return nil, fail(409, "role_conflict")
	}
	if e = partsChildCheck(c, i); e != nil {
		return nil, e
	}
	o, l := i.seat("O"), i.seat("L")
	if o == nil || l == nil || str(c.input, "lead_term") != l.ID {
		return nil, fail(409, "role_conflict")
	}
	var key, state string
	var version int64
	if c.kind != "blocker.resolve" && !validText(str(c.input, "text"), 1000) {
		return nil, fail(422, "invalid_text")
	}
	if c.kind == "blocker.open" {
		kind, mode := str(c.input, "kind"), str(c.input, "mode")
		switch kind {
		case "access", "material", "execution", "other":
		default:
			return nil, fail(422, "invalid_kind")
		}
		if mode != "record" && mode != "ask_owner" || mode == "ask_owner" && o.UserID == l.UserID {
			return nil, fail(422, "invalid_mode")
		}
		key = id()
		state = "open"
		version = 1
		tag, err := c.tx.Exec(c.ctx, `INSERT INTO work_blockers(id,item_id,owner_term,lead_term,kind,mode,state,text,created_at,updated_at)
 VALUES($1,$2,$3,$4,$5,$6,'open',$7,$8,$8) ON CONFLICT DO NOTHING`, key, i.ID, o.ID, l.ID, kind, mode, str(c.input, "text"), c.now)
		if err != nil {
			return nil, err
		}
		if tag.RowsAffected() != 1 {
			return nil, fail(409, "blocker_active")
		}
	} else {
		if str(c.input, "owner_term") != o.ID {
			return nil, fail(409, "role_conflict")
		}
		key = str(c.target, "blocker_id")
		version = num(c.input, "blocker_version")
		if version < 1 {
			return nil, fail(422, "invalid_version")
		}
		var answer any
		state = "closed"
		if c.kind == "blocker.answer" {
			state = "answered"
			answer = str(c.input, "text")
		}
		tag, err := c.tx.Exec(c.ctx, `UPDATE work_blockers SET state=$6,updated_at=$7,version=version+1,
 answer=COALESCE($8::text,answer),reason=CASE WHEN $6='closed' THEN 'resolved' ELSE NULL END
 WHERE id=$1 AND item_id=$2 AND owner_term=$3 AND lead_term=$4 AND version=$5 AND state<>'closed'
 AND ($6='closed' OR (state='open' AND mode='ask_owner'))`, key, i.ID, o.ID, l.ID, version, state, c.now, answer)
		if err != nil {
			return nil, err
		}
		if tag.RowsAffected() != 1 {
			return nil, fail(409, "blocker_changed")
		}
		version++
	}
	if e = c.bump(i); e != nil {
		return nil, e
	}
	return M{"item_id": i.ID, "revision": c.revision(i), "blocker_id": key, "version": version, "state": state}, nil
}
