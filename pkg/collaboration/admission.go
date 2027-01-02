package collaboration

import (
	"math"
	"time"
)

const (
	workOrdinaryLimit     int64 = 4 << 30
	workAccountLimit      int64 = 128 << 20
	workItemLimit         int64 = 8 << 20
	workDeliveryReserve   int64 = 1 << 20
	workCreationThreshold       = workOrdinaryLimit * 9 / 10
)

func (c *command) commandShape() error {
	m := c.input
	ok := true
	switch c.kind {
	case "item.create":
		ok = exact(m, "create_id", "draft")
	case "item.edit":
		ok = exact(m, "draft")
	case "item.publish":
		ok = exact(m, "owner_term", "mode", "policy", "initial_reviewer", "brief_ref", "extensions")
	case "item.cancel":
		ok = exact(m, "owner_term", "reason_code")
	case "offer.issue":
		ok = exact(m, "owner_term", "slot", "incumbent", "reason_code", "replace") || str(m, "slot") == "L" && exact(m, "owner_term", "slot", "incumbent", "reason_code", "replace", "handover")
	case "offer.apply":
		ok = exact(m, "token") && validText(str(m, "token"), 512)
	case "offer.verify":
		ok = exact(m, "owner_term", "applicant_ref", "slot", "check_code")
	case "offer.accept":
		ok = exact(m, "slot", "brief_ref", "effects_ref")
	case "offer.decline":
		ok = exact(m)
	case "offer.revoke":
		ok = exact(m, "owner_term")
	case "seat.take":
		ok = exact(m, "owner_term", "slot", "reason_code", "close_offer")
	case "term.end":
		ok = exact(m, "actor_term", "reason_code")
	case "access.end":
		ok = exact(m, "authority", "reason_code")
	case "blocker.open":
		ok = exact(m, "lead_term", "kind", "mode", "text")
	case "blocker.answer":
		ok = exact(m, "owner_term", "lead_term", "blocker_version", "text")
	case "blocker.resolve":
		ok = exact(m, "owner_term", "lead_term", "blocker_version")
	}
	if !ok {
		return fail(422, "invalid_input")
	}
	if c.kind == "item.create" || c.kind == "item.edit" {
		_, e := validateDraft(obj(m, "draft"))
		return e
	}
	return nil
}
func (c *command) lockSubject(scope, ref string) error {
	var now time.Time
	if e := c.tx.QueryRow(c.ctx, `WITH held AS MATERIALIZED (
 SELECT pg_advisory_xact_lock(hashtextextended($1,846375))
) SELECT clock_timestamp() FROM held`, scope+"."+ref).Scan(&now); e != nil {
		return e
	}
	return c.acceptSample(now)
}

func (c *command) necessary() bool {
	switch c.kind {
	case "term.end", "access.end", "item.cancel", "review.decide", "round.vote", "review.withdraw", "round.withdraw",
		"offer.revoke", "offer.decline", "file.cancel", "session.leave", "session.remove", "session.withdraw", "inclusion.revoke", "flow.cancel",
		"plan.disable", "plan.unbind", "plan.delete", "roster.leave", "roster.remove":
		return true
	}
	return false
}
func (c *command) limit(scope, ref string, window time.Duration, maxCount int) error {
	if err := c.lockSubject(scope, ref); err != nil {
		return err
	}
	var n int
	var first *time.Time
	if err := c.tx.QueryRow(c.ctx, `SELECT count(*),min(at) FROM work_limits WHERE scope=$1 AND subject=$2 AND at>$3`, scope, ref, c.now.Add(-window)).Scan(&n, &first); err != nil {
		return err
	}
	if n >= maxCount && first != nil {
		return retryAfter(int(math.Ceil(first.Add(window).Sub(c.now).Seconds())))
	}
	_, e := c.tx.Exec(c.ctx, `INSERT INTO work_limits(scope,subject,at) VALUES($1,$2,$3)`, scope, ref, c.now)
	return e
}

func (c *command) admitIntent() error {
	if _, e := c.tx.Exec(c.ctx, `UPDATE work_operations SET state='closed_unused',reason='expired' WHERE realm=$1 AND user_id=$2 AND epoch=$3 AND state='open' AND admit_until<=$4`, c.realm, c.actor, c.epoch, c.now); e != nil {
		return e
	}
	if c.necessary() {
		return nil
	}
	return c.admitOrdinaryTicket()
}

func (c *command) admitOrdinaryTicket() error {
	if err := c.limit("issue", c.actor, time.Minute, 60); err != nil {
		return err
	}
	installed, err := nextTables(c.ctx, c.tx)
	if err != nil {
		return err
	}
	query := `SELECT admit_until FROM work_operations
 WHERE user_id=$1 AND epoch=$2 AND realm='work' AND state='open' AND NOT reserved AND admit_until>$3`
	args := []any{c.actor, c.epoch, c.now}
	if installed {
		reserved := make([]string, 0, len(nextRules))
		for name, rule := range nextRules {
			if rule.finish {
				reserved = append(reserved, name)
			}
		}
		query += ` UNION ALL SELECT admit_until FROM work_next_operations
 WHERE user_id=$1 AND epoch=$2 AND state='open' AND admit_until>$3 AND NOT (kind=ANY($4::text[]))`
		args = append(args, reserved)
	}
	var n int
	var first *time.Time
	if e := c.tx.QueryRow(c.ctx, "SELECT count(*),min(admit_until) FROM ("+query+") pending", args...).Scan(&n, &first); e != nil {
		return e
	}
	if n >= 50 && first != nil {
		return retryAfter(int(math.Ceil(first.Sub(c.now).Seconds())))
	}
	return nil
}
func (c *command) countedAttempt(scope string, count int, run func() (M, error)) (M, error) {
	if err := c.limit(scope, c.actor, time.Minute, count); err != nil {
		return nil, err
	}
	tx := c.tx
	sp, err := tx.Begin(c.ctx)
	if err != nil {
		return nil, err
	}
	c.tx = sp
	result, err := run()
	c.tx = tx
	if err == nil || c.commitError {
		if e := sp.Commit(c.ctx); e != nil {
			return nil, e
		}
		return result, err
	}
	if e := sp.Rollback(c.ctx); e != nil {
		return nil, e
	}
	if p := knownProblem(err); p != nil && p.status >= 400 && p.status < 500 && p.status != 429 && !c.normalized {
		c.commitError = true
	}
	return nil, err
}

func (c *command) admitBusiness() error {
	switch c.kind {
	case "offer.issue":
		if e := c.limit("invitation.owner", c.actor, time.Hour, 60); e != nil {
			return e
		}
		return c.limit("invitation.item", c.itemID, time.Hour, 20)
	}
	return nil
}

func deliveryExtraBytes(draft, body M) int64 {
	var size int
	if source := obj(body, "source_fact"); len(source) > 0 {
		size += len(canonical(source))
	}
	if contributions := list(body, "contributions"); len(contributions) > 0 {
		size += len(canonical(contributions))
	}
	if files := list(body, "files"); len(files) > 0 {
		refs := list(obj(draft, "extensions"), "files")
		size += len(canonical(files)) - len(canonical(refs))
	}
	return int64(size)
}

func (c *command) charge() error {
	if c.kind == "delivery.preview" || c.kind == "file.chunk" || !isID(c.opRef) || c.necessary() || c.unchanged {
		return nil
	}
	if c.kind == "item.create" && str(c.metadata, "outcome") == "located" || c.kind == "item.edit" && c.metadata["changed"] == false {
		return nil
	}
	if c.itemID == "" {
		if s := str(c.metadata, "item_id"); isID(s) {
			c.itemID = s
		}
	}
	if c.itemID == "" {
		return nil
	}
	itemID := c.itemID
	if c.kind == "part.child" {
		itemID = str(c.metadata, "child_id")
		if !isID(itemID) {
			return fail(409, "capacity_limit")
		}
	}
	if _, e := c.tx.Exec(c.ctx, "SELECT pg_advisory_xact_lock(182086,102)"); e != nil {
		return e
	}
	var total, user, itemBytes, reserve int64
	if e := c.tx.QueryRow(c.ctx, `SELECT COALESCE(SUM(bytes) FILTER(WHERE NOT reserved),0),
 COALESCE(SUM(bytes) FILTER(WHERE user_id=$1 AND NOT reserved),0),COALESCE(SUM(bytes) FILTER(WHERE item_id=$2 AND NOT reserved),0),
 COALESCE(SUM(bytes) FILTER(WHERE item_id=$2 AND reserved),0) FROM work_usage`, c.actor, itemID).Scan(&total, &user, &itemBytes, &reserve); e != nil {
		return e
	}
	bytes := int64(len(canonical(c.input))) + c.deliveryExtraBytes
	if (c.kind == "item.create" || c.kind == "part.child") && total >= workCreationThreshold {
		return fail(409, "capacity_limit")
	}
	overflow := bytes > workOrdinaryLimit-total || bytes > workAccountLimit-user || bytes > workItemLimit-itemBytes
	if overflow && (c.kind != "delivery.submit" || bytes > workDeliveryReserve-reserve) {
		return fail(409, "capacity_limit")
	}
	_, err := c.tx.Exec(c.ctx, `INSERT INTO work_usage(item_id,user_id,op_ref,bytes,reserved) VALUES($1,$2,$3,$4,$5)`, itemID, c.actor, c.opRef, bytes, overflow)
	return err
}
