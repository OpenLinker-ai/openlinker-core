package collaboration

import (
	"errors"
	"sort"
	"strconv"
	"strings"
	"time"
)

type item struct {
	ID, Code, State, OwnerID, Mode, Policy, BriefRef, ReviewMode, Closure               string
	Revision, ReviewerCount, NextVersion                                                int64
	Brief, Extensions                                                                   M
	CreatedAt, UpdatedAt                                                                time.Time
	PublishedAt, DueAt, FrozenAt, ClosedAt, BodyUntil, HoldUntil, DraftUntil, ClearedAt *time.Time
	Terms                                                                               []term
	Frozen                                                                              bool
}

type term struct {
	ID, Slot, UserID, Code, PersonRef, DisplayName, Ref string
	Epoch, Version, DisplayVersion                      int64
	StartedAt                                           time.Time
}

func (i *item) seat(slot string) *term {
	for n := range i.Terms {
		if i.Terms[n].Slot == slot {
			return &i.Terms[n]
		}
	}
	return nil
}
func (i *item) byTerm(t string) *term {
	for n := range i.Terms {
		if i.Terms[n].ID == t {
			return &i.Terms[n]
		}
	}
	return nil
}
func (i *item) slots() []string {
	s := []string{"L"}
	for k := int64(1); k <= i.ReviewerCount; k++ {
		s = append(s, "R"+strconv.FormatInt(k, 10))
	}
	return s
}
func (i *item) reviewersReady() bool {
	for _, s := range i.slots()[1:] {
		if i.seat(s) == nil {
			return false
		}
	}
	return true
}
func (i *item) inProgress() bool             { return i.State == "open" || i.State == "working" }
func (i *item) cleared(t time.Time) bool     { return i.ClearedAt != nil || reached(t, i.BodyUntil) }
func reached(t time.Time, d *time.Time) bool { return d != nil && !t.Before(*d) }
func (c *command) mine(i *item, slot string) *term {
	if t := i.seat(slot); t != nil && t.UserID == c.actor && t.Epoch == c.epoch {
		return t
	}
	return nil
}
func (c *command) member(i *item) bool {
	for _, t := range i.Terms {
		if t.UserID == c.actor && t.Epoch == c.epoch {
			return true
		}
	}
	return false
}

func (c *command) audience(i *item) []any {
	result := []any{}
	for _, slot := range append([]string{"O"}, i.slots()...) {
		if t := i.seat(slot); t != nil {
			result = append(result, M{"slot": slot, "term_id": t.ID, "person_ref": t.PersonRef})
		}
	}
	return result
}
func (c *command) display(i *item) M {
	m := M{}
	for _, t := range i.Terms {
		m[t.PersonRef] = t.DisplayName
	}
	return m
}
func (c *command) visibleDelivery(i *item, deliveryID string) (bool, error) {
	if !isID(deliveryID) || i.cleared(c.now) || !c.member(i) {
		return false, nil
	}
	var visible bool
	err := c.tx.QueryRow(c.ctx, `SELECT EXISTS(SELECT 1 FROM work_recipients r JOIN work_terms t ON t.id=r.term_id AND t.item_id=r.item_id
 WHERE r.item_id=$1 AND r.delivery_id=$2 AND t.user_id=$3 AND t.epoch=$4 AND t.ended_at IS NULL)`, i.ID, deliveryID, c.actor, c.epoch).Scan(&visible)
	return visible, err
}

func (c *command) lockItems(itemID string) error {
	ids, err := partsLockIDs(c, itemID)
	if err != nil {
		return err
	}
	ids = append(ids, itemID)
	sort.Strings(ids)
	rows, err := c.tx.Query(c.ctx, `SELECT id FROM work_items WHERE id=ANY($1::uuid[]) ORDER BY id FOR UPDATE`, ids)
	if err != nil {
		return err
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return err
	}
	again, err := partsLockIDs(c, itemID)
	if err != nil {
		return err
	}
	again = append(again, itemID)
	sort.Strings(again)
	if strings.Join(ids, ",") != strings.Join(again, ",") {
		return errLockSetChanged
	}
	rows, err = c.tx.Query(c.ctx, `SELECT a.user_id FROM work_accounts a WHERE a.user_id IN (
 SELECT t.user_id FROM work_terms t WHERE t.item_id=ANY($1::uuid[]) AND t.ended_at IS NULL
 UNION SELECT o.applicant_id FROM work_offers o WHERE o.item_id=ANY($1::uuid[]) AND o.closed_at IS NULL AND o.applicant_id IS NOT NULL
 ) ORDER BY a.user_id FOR SHARE`, ids)
	if err != nil {
		return err
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return err
	}
	return c.resample()
}

var errLockSetChanged = errors.New("work item set changed")
var errNormalized = errors.New("work item normalized")

func (c *command) item(itemID string) (*item, error) {
	if !isID(itemID) {
		return nil, fail(404, "unavailable")
	}
	if i := c.loaded[itemID]; i != nil {
		return i, nil
	}
	if e := c.lockItems(itemID); e != nil {
		return nil, e
	}
	i := &item{}
	e := c.tx.QueryRow(c.ctx, `SELECT id::text,item_code,revision,state,owner_id::text,mode,policy,review_mode,reviewer_count,
 COALESCE(brief_ref,''),brief,extensions,next_version,created_at,updated_at,published_at,due_at,
 frozen_at,closed_at,body_until,hold_until,draft_until,cleared_at,closure FROM work_items WHERE id=$1`, itemID).
		Scan(&i.ID, &i.Code, &i.Revision, &i.State, &i.OwnerID, &i.Mode, &i.Policy, &i.ReviewMode, &i.ReviewerCount,
			&i.BriefRef, &i.Brief, &i.Extensions, &i.NextVersion, &i.CreatedAt, &i.UpdatedAt, &i.PublishedAt, &i.DueAt, &i.FrozenAt,
			&i.ClosedAt, &i.BodyUntil, &i.HoldUntil, &i.DraftUntil, &i.ClearedAt, &i.Closure)
	if e != nil {
		return nil, e
	}
	if c.loaded == nil {
		c.loaded = map[string]*item{}
	}
	c.loaded[itemID] = i
	i.Frozen = i.FrozenAt != nil
	if e = c.reloadTerms(i); e != nil {
		return nil, e
	}
	if e = c.normalize(i); e != nil {
		return nil, e
	}
	if reached(c.now, i.HoldUntil) {
		delete(c.loaded, itemID)
		return nil, fail(404, "unavailable")
	}
	return i, nil
}

func (c *command) reloadTerms(i *item) error {
	rows, e := c.tx.Query(c.ctx, `SELECT t.id::text,t.slot,t.user_id::text,t.epoch,t.version,t.term_code,t.person_ref,t.term_ref::text,
 t.started_at,CASE WHEN $2::boolean THEN '' ELSE COALESCE(u.display_name,'') END,a.display_revision
 FROM work_terms t JOIN work_accounts a ON a.user_id=t.user_id AND a.epoch=t.epoch AND a.eligible AND a.pilot AND NOT a.erased
 LEFT JOIN users u ON u.id=t.user_id AND u.deleted_at IS NULL
 WHERE t.item_id=$1 AND t.ended_at IS NULL ORDER BY CASE WHEN t.slot='O' THEN 0 WHEN t.slot='L' THEN 1 ELSE 2 END,t.slot`, i.ID, i.cleared(c.now))
	if e != nil {
		return e
	}
	defer rows.Close()
	i.Terms = nil
	for rows.Next() {
		var t term
		if err := rows.Scan(&t.ID, &t.Slot, &t.UserID, &t.Epoch, &t.Version, &t.Code, &t.PersonRef, &t.Ref, &t.StartedAt, &t.DisplayName, &t.DisplayVersion); err != nil {
			return err
		}
		i.Terms = append(i.Terms, t)
	}
	return rows.Err()
}
func (c *command) newTerm(i *item, slot, userID string, epoch int64) (*term, error) {
	var allowed bool
	if err := c.tx.QueryRow(c.ctx, `SELECT eligible AND epoch=$2 AND pilot AND NOT erased FROM work_accounts WHERE user_id=$1 FOR SHARE`, userID, epoch).Scan(&allowed); err != nil {
		return nil, err
	}
	if !allowed {
		return nil, fail(409, "role_conflict")
	}
	if i.seat(slot) != nil {
		return nil, fail(409, "role_conflict")
	}
	if slot != "O" {
		for _, t := range i.Terms {
			if t.UserID == userID && t.Slot != "O" {
				return nil, fail(409, "role_conflict")
			}
		}
		if strings.HasPrefix(slot, "R") {
			var prior bool
			if e := c.tx.QueryRow(c.ctx, "SELECT EXISTS(SELECT 1 FROM work_terms WHERE item_id=$1 AND user_id=$2 AND slot='L')", i.ID, userID).Scan(&prior); e != nil {
				return nil, e
			}
			if prior || i.Policy == "independent" && userID == i.OwnerID {
				return nil, fail(409, "role_conflict")
			}
		}
	}
	seq := i.Revision
	if _, ok := c.changed[i.ID]; !ok && slot != "O" {
		seq++
	}
	termID := id()
	_, err := c.tx.Exec(c.ctx, `INSERT INTO work_terms (id,item_id,slot,user_id,epoch,term_code,person_ref,started_at,from_seq)
 VALUES ($1,$2,$3,$4,$5,$6,COALESCE((SELECT person_ref FROM work_terms WHERE item_id=$2 AND user_id=$4 LIMIT 1),$7),$8,$9)`,
		termID, i.ID, slot, userID, epoch, code("T"), id(), c.now, seq)
	if err != nil {
		return nil, err
	}
	if err = c.reloadTerms(i); err != nil {
		return nil, err
	}
	return i.byTerm(termID), nil
}

func code(prefix string) string {
	return prefix + "-" + strings.ToUpper(strings.ReplaceAll(id(), "-", "")[:16])
}
func (c *command) termViews(i *item) []M {
	a := []M{}
	for _, t := range i.Terms {
		mine := t.UserID == c.actor && t.Epoch == c.epoch
		if i.Frozen && !mine {
			continue
		}
		var display any = t.DisplayName
		if i.Frozen || i.cleared(c.now) || t.DisplayName == "" {
			display = nil
		}
		a = append(a, M{"slot": t.Slot, "term_id": t.ID, "term_version": t.Version, "term_code": t.Code, "person_ref": t.PersonRef, "display_name": display, "mine": mine, "started_at": t.StartedAt.UTC()})
	}
	return a
}
func (c *command) myItem(itemID string) (*item, error) {
	i, err := c.item(itemID)
	if err != nil {
		return nil, err
	}
	if !c.member(i) {
		return nil, fail(404, "unavailable")
	}
	return i, nil
}

func (c *command) voidReview(i *item, reason string) error {
	if i.State != "review" {
		return fail(409, "review_closed")
	}
	tag, err := c.tx.Exec(c.ctx, `UPDATE work_reviews SET status='void',void_reason=$2,closed_at=$3 WHERE item_id=$1 AND status='pending'`, i.ID, reason, c.now)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fail(409, "review_closed")
	}
	return c.reflectAssignment(i)
}
func (c *command) reflectAssignment(i *item) error {
	if i.ClosedAt != nil || i.State == "draft" {
		return c.bump(i)
	}
	state := "open"
	if i.seat("L") != nil {
		state = "working"
	}
	if _, e := c.tx.Exec(c.ctx, `UPDATE work_items SET state=$2 WHERE id=$1`, i.ID, state); e != nil {
		return e
	}
	i.State = state
	return c.bump(i)
}

func (c *command) closeBlockers(i *item, reason string) error {
	_, err := c.tx.Exec(c.ctx, `UPDATE work_blockers SET state='closed',version=version+1,reason=$2,updated_at=$3 WHERE item_id=$1 AND state<>'closed'`, i.ID, reason, c.now)
	return err
}
func (c *command) closeOffers(i *item, reason string) error {
	_, e := c.tx.Exec(c.ctx, `UPDATE work_offers SET stage=$2,closed_at=$3,version=version+1,token_digest=NULL,check_code=NULL,handover=NULL
 WHERE item_id=$1 AND closed_at IS NULL`, i.ID, reason, c.now)
	return e
}
func (c *command) closePending(i *item, void, block string) error {
	if i.State == "review" {
		if err := c.voidReview(i, void); err != nil {
			return err
		}
	}
	if e := c.closeOffers(i, "item_closed"); e != nil {
		return e
	}
	if e := c.closeBlockers(i, block); e != nil {
		return e
	}
	_, e := c.tx.Exec(c.ctx, "DELETE FROM work_previews WHERE item_id=$1", i.ID)
	return e
}
