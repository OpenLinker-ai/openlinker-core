package collaboration

import (
	"github.com/jackc/pgx/v5"
	"time"
)

func init() {
	addAction("term.end", "POST", "/items/:item_id/terms/:term_id/end", 200, "T", "", endAccess)
	addAction("access.end", "POST", "/access/terms/:term_ref/end", 200, "T", "", endAccess)
	addGuard("term.end", accessGuard)
	addGuard("access.end", accessGuard)
	allowDrain("term.end")
}
func readAccess(c *command) (M, error) {
	entries := []M{}
	if c.eligible {
		rows, err := c.tx.Query(c.ctx, `SELECT i.item_code,t.slot,t.term_code,t.started_at,t.term_ref::text,t.version,
 CASE WHEN t.user_id=$1 AND t.epoch=$2 THEN 'self' ELSE 'owner' END
 FROM work_terms t JOIN work_items i ON i.id=t.item_id
 JOIN work_accounts a ON a.user_id=t.user_id AND a.eligible AND a.epoch=t.epoch
 WHERE t.slot<>'O' AND t.ended_at IS NULL AND (i.hold_until IS NULL OR i.hold_until>$3)
 AND ($4='' OR i.item_code=$4) AND ($5='' OR t.term_code=$5)
 AND ((t.user_id=$1 AND t.epoch=$2) OR EXISTS(SELECT 1 FROM work_terms o WHERE o.slot='O' AND o.item_id=t.item_id AND o.user_id=$1 AND o.epoch=$2 AND o.ended_at IS NULL))
 ORDER BY i.item_code,t.slot,t.term_code`, c.actor, c.epoch, c.now, c.query.Get("item_code"), c.query.Get("term_code"))
		if err != nil {
			return nil, err
		}
		entries, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (M, error) {
			var code, slot, termCode, ref, authority string
			var version int64
			var at time.Time
			if e := r.Scan(&code, &slot, &termCode, &at, &ref, &version, &authority); e != nil {
				return nil, e
			}
			return M{"item_code": code, "slot": slot, "term_code": termCode, "term_ref": ref, "term_version": version, "started_at": at.UTC(), "authority": authority}, nil
		})
		if err != nil {
			return nil, err
		}
	}
	out, err := c.page(entries)
	if err != nil {
		return nil, err
	}
	for k, v := range c.identity() {
		out[k] = v
	}
	return out, nil
}

func (c *command) accessTerm() (*item, *term, string, error) {
	access := c.kind == "access.end"
	key := str(c.target, "term_id")
	by := "id"
	if access {
		key = str(c.target, "term_ref")
		by = "term_ref"
	}
	denied := fail(404, "unavailable")
	if !isID(key) {
		return nil, nil, "", denied
	}
	var itemID string
	if err := c.tx.QueryRow(c.ctx, "SELECT item_id::text FROM work_terms WHERE "+by+"=$1 AND slot<>'O'", key).Scan(&itemID); err != nil {
		return nil, nil, "", err
	}
	if !access && str(c.target, "item_id") != itemID {
		return nil, nil, "", denied
	}
	i, e := c.item(itemID)
	if e != nil {
		return nil, nil, "", e
	}
	if !access && i.cleared(c.now) {
		return nil, nil, "", denied
	}
	var t term
	e = c.tx.QueryRow(c.ctx, "SELECT id::text,slot,term_code,user_id::text,epoch,version FROM work_terms WHERE "+by+"=$1 AND item_id=$2", key, i.ID).Scan(&t.ID, &t.Slot, &t.Code, &t.UserID, &t.Epoch, &t.Version)
	if e != nil {
		return nil, nil, "", e
	}
	if t.Version != 1 && (c.opRef == "" || c.termID != t.ID) {
		return nil, nil, "", denied
	}
	authority := "owner"
	actorTerm := ""
	if t.UserID == c.actor && t.Epoch == c.epoch {
		authority = "self"
		actorTerm = t.ID
	} else if o := c.mine(i, "O"); o != nil {
		actorTerm = o.ID
	} else {
		return nil, nil, "", denied
	}
	if len(c.input) != 0 {
		if access && str(c.input, "authority") != authority || !access && str(c.input, "actor_term") != actorTerm {
			return nil, nil, "", denied
		}
		if authority == "self" && str(c.input, "reason_code") != "leave" || authority == "owner" && str(c.input, "reason_code") != "remove" {
			return nil, nil, "", fail(422, "invalid_reason")
		}
	}
	c.bind(i.ID, t.ID)
	return i, &t, authority, nil
}
func accessGuard(c *command, _ M) error {
	_, _, _, err := c.accessTerm()
	return err
}
func endAccess(c *command) (M, error) {
	i, t, authority, e := c.accessTerm()
	if e != nil {
		return nil, e
	}
	if err := c.match("T", 1); err != nil {
		return nil, err
	}
	result := M{"outcome": "ended"}
	if authority == "owner" && c.kind == "term.end" {
		result["term_code"] = t.Code
	}
	if t.Version == 2 {
		result["outcome"] = "already_ended"
		return result, nil
	}
	if err := c.endTerm(i, t.ID, t.Slot, str(c.input, "reason_code")); err != nil {
		return nil, err
	}
	return result, nil
}
