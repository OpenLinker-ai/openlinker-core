package collaboration

import (
	"crypto/hmac"
	"errors"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

func (c *command) proofRef(i *item) string {
	terms := []string{}
	for _, t := range i.Terms {
		if t.UserID == c.actor && t.Epoch == c.epoch {
			terms = append(terms, t.ID)
		}
	}
	return c.digest("proof", []any{i.ID, c.actor, c.epoch, terms, c.incarnation})
}

type childActionScope struct {
	view     M
	disabled bool
}

func (c *command) childActions(i *item) (childActionScope, error) {
	if i.Frozen || i.State == "draft" || i.cleared(c.now) {
		return childActionScope{}, nil
	}
	if c.feature("parts") == "disabled" {
		child, err := partsIsChild(c, i.ID)
		return childActionScope{disabled: child}, err
	}
	view, err := partsChildView(c, i)
	return childActionScope{view: view}, err
}

func (s childActionScope) canWork() bool {
	return !s.disabled && (s.view == nil || s.view["confirmed"] == true)
}

func (s childActionScope) canInvite() bool {
	return !s.disabled && s.view["state"] != "detached"
}

func (c *command) itemActions(i *item, child childActionScope) []string {
	a := []string{}
	owner := c.mine(i, "O") != nil
	for _, t := range i.Terms {
		if t.Slot != "O" && t.UserID == c.actor {
			a = append(a, "leave", "term.end")
			break
		}
	}
	if i.Frozen {
		return a
	}
	if owner && i.ClosedAt == nil {
		a = append(a, "item.cancel")
		if c.mode == "on" {
			if i.State == "draft" {
				a = append(a, "item.edit", "item.publish")
			}
			if i.inProgress() {
				if child.canInvite() {
					if child.view == nil || i.seat("L") == nil || i.reviewersReady() {
						a = append(a, "offer.issue")
					}
					a = append(a, "offer.revoke", "offer.verify")
				}
				if !child.disabled && i.Policy == "assignable" && i.Mode == "request" && !i.reviewersReady() && !c.hasReviewerSeat(i) {
					a = append(a, "seat.take")
				}
			}
		}
	}
	if owner && i.State != "draft" {
		a = append(a, "staffing", "remove")
	}
	if c.mine(i, "L") != nil {
		if i.State == "working" {
			a = append(a, "work")
			if child.canWork() && c.enabled(actions["blocker.open"]) {
				a = append(a, "blocker.open")
			}
			if child.canWork() && i.reviewersReady() {
				a = append(a, "delivery.preview", "delivery.submit")
			}
		}
		if i.State == "review" {
			a = append(a, "withdraw")
		}
	}
	if i.State == "review" && c.hasReviewerSeat(i) {
		a = append(a, "review")
	}
	return a
}

func (c *command) hasReviewerSeat(i *item) bool {
	for _, slot := range i.slots()[1:] {
		if c.mine(i, slot) != nil {
			return true
		}
	}
	return false
}

func (c *command) itemView(i *item, detail, archived bool) (M, error) {
	if !c.member(i) {
		return nil, fail(404, "unavailable")
	}
	if i.cleared(c.now) {
		if detail {
			return nil, fail(410, "body_removed")
		}
		return M{"item_code": i.Code, "state": i.State, "body_removed": true, "proof_ref": c.proofRef(i), "archived": archived}, nil
	}
	roles := []string{}
	for _, t := range i.Terms {
		if t.UserID == c.actor && t.Epoch == c.epoch {
			roles = append(roles, t.Slot)
		}
	}
	child, err := c.childActions(i)
	if err != nil {
		return nil, err
	}
	v := M{"item_id": i.ID, "item_code": i.Code, "revision": c.revision(i), "state": i.State, "roles": roles, "frozen": i.Frozen, "allowed_actions": c.itemActions(i, child)}
	if i.Frozen {
		if detail {
			v["terms"] = c.termViews(i)
		}
		return v, nil
	}
	v["title"] = i.Brief["title"]
	v["due_at"] = i.Brief["due_at"]
	v["due_zone"] = i.Brief["due_zone"]
	v["archived"] = archived
	v["updated_at"] = i.UpdatedAt.UTC()
	v["closed_at"] = i.ClosedAt
	if detail {
		v["terms"] = c.termViews(i)
		v["brief"] = i.Brief
		v["brief_ref"] = i.BriefRef
		v["mode"] = i.Mode
		v["policy"] = i.Policy
		v["review_id"] = nil
		v["round_id"] = nil
		v["review_mode"] = i.ReviewMode
		v["reviewer_count"] = i.ReviewerCount
		v["extensions"] = i.Extensions
		v["next_version"] = i.NextVersion
		if i.State == "review" {
			var q string
			var r *string
			err := c.tx.QueryRow(c.ctx, `SELECT q.id::text,r.id::text FROM work_reviews q LEFT JOIN review_rounds r ON r.review_id=q.id
 WHERE q.item_id=$1 AND q.status='pending' AND EXISTS(
 SELECT 1 FROM work_recipients w JOIN work_terms t ON t.id=w.term_id WHERE w.delivery_id=q.delivery_id
 AND t.user_id=$2 AND t.epoch=$3 AND t.ended_at IS NULL)`, i.ID, c.actor, c.epoch).Scan(&q, &r)
			if err != nil && !errors.Is(err, pgx.ErrNoRows) {
				return nil, err
			}
			if r != nil {
				v["round_id"] = *r
			} else if q != "" {
				v["review_id"] = q
			}
		}
		if child.view != nil {
			v["child"] = child.view
		}
	}
	return v, nil
}
func readItem(c *command) (M, error) {
	i, e := c.myItem(str(c.target, "item_id"))
	if e != nil {
		return nil, e
	}
	archived, e := c.archived(i.ID)
	if e != nil {
		return nil, e
	}
	return c.itemView(i, true, archived)
}

func (c *command) myItemIDs(code string) ([]string, error) {
	rows, e := c.tx.Query(c.ctx, `SELECT i.id::text FROM work_items i
 WHERE ($3='' OR i.item_code=$3) AND (i.hold_until IS NULL OR i.hold_until>$4)
 AND EXISTS(SELECT 1 FROM work_terms t WHERE t.item_id=i.id AND t.user_id=$1 AND t.epoch=$2 AND t.ended_at IS NULL)
 ORDER BY i.id`, c.actor, c.epoch, code, c.now)
	if e != nil {
		return nil, e
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func readItems(c *command) (M, error) {
	view := c.query.Get("view")
	switch view {
	case "", "mine", "leading", "waiting", "drafts", "closed", "archived", "owned", "reviewing":
	default:
		return nil, fail(422, "invalid_view")
	}
	code := c.query.Get("item_code")
	q := strings.ToLower(strings.TrimSpace(c.query.Get("q")))
	if len([]rune(q)) > 120 {
		return nil, fail(422, "invalid_query")
	}
	ids, e := c.myItemIDs(code)
	if e != nil {
		return nil, e
	}
	out := []M{}
	times := map[string]time.Time{}
	for _, itemID := range ids {
		i, err := c.item(itemID)
		if err != nil {
			if p := knownProblem(err); p != nil && p.status == 404 {
				continue
			}
			return nil, err
		}
		if !c.member(i) {
			continue
		}
		archive, e := c.archived(i.ID)
		if e != nil {
			return nil, e
		}
		if view == "archived" && !archive || view != "archived" && archive && code == "" {
			continue
		}
		if q != "" && !strings.Contains(strings.ToLower(i.Code), q) && (i.cleared(c.now) || i.Frozen || !strings.Contains(strings.ToLower(str(i.Brief, "title")), q)) {
			continue
		}
		if i.cleared(c.now) && view != "" && view != "mine" && view != "archived" && view != "closed" {
			continue
		}
		if view == "leading" && c.mine(i, "L") == nil || view == "owned" && c.mine(i, "O") == nil || view == "drafts" && (i.State != "draft" || i.Frozen) || view == "closed" && i.ClosedAt == nil || view == "waiting" && (i.ClosedAt != nil || i.State == "draft" || i.Frozen) {
			continue
		}
		if view == "reviewing" && (i.State != "review" || !c.hasReviewerSeat(i)) {
			continue
		}
		row, e := c.itemView(i, false, archive)
		if e != nil {
			return nil, e
		}
		times[i.Code] = i.UpdatedAt
		out = append(out, row)
	}
	sort.SliceStable(out, func(a, b int) bool {
		return times[str(out[a], "item_code")].After(times[str(out[b], "item_code")])
	})
	return c.page(out)
}

func readProof(c *command) (M, error) {
	ref := str(c.target, "proof_ref")
	ids, e := c.myItemIDs("")
	if e != nil {
		return nil, e
	}
	for _, key := range ids {
		i, err := c.item(key)
		if err != nil {
			if p := knownProblem(err); p != nil && p.status == 404 {
				continue
			}
			return nil, err
		}
		if !i.cleared(c.now) || i.ClosedAt == nil || !c.member(i) || !hmac.Equal([]byte(ref), []byte(c.proofRef(i))) {
			continue
		}
		rows, err := c.tx.Query(c.ctx, `SELECT d.version,d.receipt_ref,q.status,COALESCE(a.decision_ref,v.decision_ref),COALESCE(a.decided_at,v.decided_at),q.void_reason,q.closed_at
 FROM work_deliveries d JOIN work_reviews q ON q.delivery_id=d.id LEFT JOIN work_decisions a ON a.review_id=q.id
 LEFT JOIN review_rounds r ON r.review_id=q.id LEFT JOIN round_results v ON v.round_id=r.id
 WHERE d.item_id=$1 AND EXISTS(SELECT 1 FROM work_recipients x JOIN work_terms t ON t.id=x.term_id WHERE x.delivery_id=d.id AND t.user_id=$2 AND t.epoch=$3 AND t.ended_at IS NULL)
 ORDER BY d.version`, key, c.actor, c.epoch)
		if err != nil {
			return nil, err
		}
		entries, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (M, error) {
			var version int64
			var receipt, outcome string
			var decision, void *string
			var decided *time.Time
			var at time.Time
			if e := r.Scan(&version, &receipt, &outcome, &decision, &decided, &void, &at); e != nil {
				return nil, e
			}
			return M{"version": version, "receipt_ref": receipt, "outcome": outcome, "decision_ref": decision, "decided_at": decided, "void_reason": void, "closed_at": at.UTC()}, nil
		})
		if err != nil {
			return nil, err
		}
		page, err := c.page(entries)
		if err != nil {
			return nil, err
		}
		return M{"item_code": i.Code, "state": i.State, "closed_at": i.ClosedAt.UTC(), "closure": i.Closure, "versions": page["items"], "next_cursor": page["next_cursor"]}, nil
	}
	return nil, fail(404, "unavailable")
}

func readActivity(c *command) (M, error) {
	i, e := c.myItem(str(c.target, "item_id"))
	if e != nil {
		return nil, e
	}
	if i.cleared(c.now) {
		return nil, fail(410, "body_removed")
	}
	if i.Frozen {
		return nil, fail(404, "unavailable")
	}
	rows, err := c.tx.Query(c.ctx, `SELECT w.id::text,w.kind,w.created_at,w.delivery_id::text
 FROM work_events w WHERE w.item_id=$1 AND EXISTS(SELECT 1 FROM work_terms t
 WHERE t.item_id=w.item_id AND t.user_id=$2 AND t.epoch=$3 AND t.ended_at IS NULL AND t.from_seq<=w.seq
 AND ((w.delivery_id IS NOT NULL AND EXISTS(SELECT 1 FROM work_recipients r WHERE r.term_id=t.id AND r.delivery_id=w.delivery_id))
 OR (w.delivery_id IS NULL AND (t.slot='O' OR t.id=w.term_id OR w.kind IN ('item.publish','item.cancel')))))
 ORDER BY w.seq DESC`, i.ID, c.actor, c.epoch)
	if err != nil {
		return nil, err
	}
	entries, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (M, error) {
		var event, kind string
		var at time.Time
		var delivery *string
		if err := r.Scan(&event, &kind, &at, &delivery); err != nil {
			return nil, err
		}
		return M{"event_id": event, "kind": kind, "created_at": at.UTC(), "delivery_id": delivery}, nil
	})
	if err != nil {
		return nil, err
	}
	return c.page(entries)
}
