package collaboration

import (
	"bytes"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
)

func init() {
	addRead("/items", "", readItems)
	addRead("/items/:item_id", "", readItem)
	addRead("/items/:item_id/activity", "", readActivity)
	addRead("/proofs/:proof_ref", "", readProof)
	addRead("/creations", "", readCreations)
	addAction("item.create", "POST", "/items", 201, "", "", createItem)
	addAction("item.edit", "PATCH", "/items/:item_id", 200, "J", "", editItem)
	addAction("item.publish", "POST", "/items/:item_id/publish", 200, "J", "", publishItem)
	addAction("item.cancel", "POST", "/items/:item_id/cancel", 200, "J", "", cancelItem)
	allowDrain("item.cancel")
	for _, kind := range []string{"item.edit", "item.publish", "item.cancel", "offer.issue", "seat.take"} {
		addGuard(kind, ownerGuard)
	}
	addGuard("item.create", creationGuard)
}

func validateDraft(d M) (*time.Time, error) {
	invalid := fail(422, "invalid_draft")
	if !exact(d, "title", "criteria", "due_at", "due_zone", "external_ref") || !validText(str(d, "title"), 120) {
		return nil, invalid
	}
	criteria := list(d, "criteria")
	if len(criteria) < 1 || len(criteria) > 20 {
		return nil, invalid
	}
	for _, x := range criteria {
		m, ok := x.(M)
		if !ok || !exact(m, "text") || !validText(str(m, "text"), 500) {
			return nil, invalid
		}
	}
	if d["external_ref"] != nil && !validText(str(d, "external_ref"), 128) {
		return nil, invalid
	}
	if d["due_at"] == nil && d["due_zone"] == nil {
		return nil, nil
	}
	t, err := dueTime(str(d, "due_at"), str(d, "due_zone"))
	if err != nil {
		return nil, err
	}
	return &t, nil
}
func draftBrief(d M) M {
	criteria := []any{}
	for _, x := range list(d, "criteria") {
		m, _ := x.(M)
		criteria = append(criteria, M{"id": id(), "text": m["text"]})
	}
	return M{"title": d["title"], "criteria": criteria, "due_at": d["due_at"], "due_zone": d["due_zone"], "external_ref": d["external_ref"]}
}
func initialDraft(brief M) M {
	criteria := []any{}
	for _, x := range list(brief, "criteria") {
		m, _ := x.(M)
		criteria = append(criteria, M{"text": m["text"]})
	}
	d := M{"title": brief["title"], "criteria": criteria, "due_at": brief["due_at"], "due_zone": brief["due_zone"], "external_ref": brief["external_ref"]}
	if t, e := dueTime(str(d, "due_at"), str(d, "due_zone")); e == nil {
		d["due_at"] = t.Format(time.RFC3339Nano)
	}
	return d
}

func (c *command) newItem(d M) (*item, error) {
	deadline := c.now.Add(30 * day)
	return c.insertItem(d, &item{State: "draft", DraftUntil: &deadline})
}

func (c *command) insertItem(d M, i *item) (*item, error) {
	due, err := validateDraft(d)
	if err != nil {
		return nil, err
	}
	if c.mode != "on" || !isID(c.actor) {
		return nil, fail(404, "unavailable")
	}
	if _, err = c.tx.Exec(c.ctx, "SELECT pg_advisory_xact_lock(182086,101)"); err != nil {
		return nil, err
	}
	var total, owned, drafts int
	if err = c.tx.QueryRow(c.ctx, `SELECT count(*),count(*) FILTER(WHERE owner_id=$1),count(*) FILTER(WHERE owner_id=$1 AND state='draft') FROM work_items WHERE closed_at IS NULL`, c.actor).Scan(&total, &owned, &drafts); err != nil {
		return nil, err
	}
	if total >= 1000 || owned >= 50 || i.State == "draft" && drafts >= 10 {
		return nil, fail(409, "item_limit")
	}
	i.ID, i.Code, i.OwnerID, i.Revision = id(), code("WI"), c.actor, 1
	i.Brief, i.BriefRef, i.Extensions = draftBrief(d), id(), M{}
	i.CreatedAt, i.UpdatedAt, i.DueAt = c.now, c.now, due
	i.ReviewMode, i.ReviewerCount, i.NextVersion = "single", 1, 1
	if _, err = c.tx.Exec(c.ctx, `INSERT INTO work_items(id,item_code,owner_id,brief,brief_ref,created_at,updated_at,due_at,
        draft_until,state,mode,policy,published_at) VALUES($1,$2,$3,$4,$5,$6,$6,$7,$8,$9,$10,$11,$12)`,
		i.ID, i.Code, c.actor, i.Brief, i.BriefRef, c.now, due, i.DraftUntil, i.State, i.Mode, i.Policy, i.PublishedAt); err != nil {
		return nil, err
	}
	c.changedItem(i)
	if _, err = c.newTerm(i, "O", c.actor, c.epoch); err != nil {
		return nil, err
	}
	if c.loaded == nil {
		c.loaded = map[string]*item{}
	}
	c.loaded[i.ID] = i
	return i, nil
}

func creationGuard(c *command, result M) error {
	if result != nil {
		i, e := c.myItem(str(result, "item_id"))
		if e != nil {
			return e
		}
		if c.mine(i, "O") == nil || i.cleared(c.now) {
			return fail(404, "unavailable")
		}
		return nil
	}
	if len(c.input) == 0 {
		return nil
	}
	if !exact(c.input, "create_id", "draft") {
		return fail(422, "invalid_draft")
	}
	if _, e := validateDraft(obj(c.input, "draft")); e != nil {
		return e
	}
	if c.input["create_id"] == nil {
		return nil
	}
	createID := str(c.input, "create_id")
	if !isID(createID) {
		return fail(404, "unavailable")
	}
	var itemID *string
	var deadline time.Time
	if e := c.tx.QueryRow(c.ctx, `SELECT item_id::text,deadline FROM work_creations WHERE create_id=$1 AND user_id=$2 AND epoch=$3 FOR UPDATE`, createID, c.actor, c.epoch).Scan(&itemID, &deadline); e != nil {
		return e
	}
	if itemID == nil {
		if !c.now.Before(deadline) {
			return fail(404, "unavailable")
		}
		var exists bool
		if e := c.tx.QueryRow(c.ctx, `SELECT EXISTS(SELECT 1 FROM work_operations WHERE create_id=$1 AND state='open' AND admit_until>$2 AND op_ref::text<>$3)`, createID, c.now, c.opRef).Scan(&exists); e != nil {
			return e
		}
		if exists {
			return fail(409, "creation_pending")
		}
		return nil
	}
	i, e := c.myItem(*itemID)
	if e != nil {
		return e
	}
	if t := c.mine(i, "O"); t != nil {
		c.bind(i.ID, t.ID)
		return nil
	}
	return fail(404, "unavailable")
}

func createItem(c *command) (M, error) {
	draft := obj(c.input, "draft")
	createID := str(c.input, "create_id")
	var itemID, fingerprint *string
	var deadline time.Time
	if err := c.tx.QueryRow(c.ctx, `SELECT item_id::text,initial_fingerprint,deadline FROM work_creations
 WHERE create_id=$1 AND user_id=$2 AND epoch=$3 FOR UPDATE`, createID, c.actor, c.epoch).Scan(&itemID, &fingerprint, &deadline); err != nil {
		return nil, err
	}
	fp := c.digest("creation.n1", initialDraft(draft))
	if itemID != nil {
		i, err := c.myItem(*itemID)
		if err != nil {
			return nil, err
		}
		if i.cleared(c.now) || fingerprint == nil {
			return nil, fail(409, "creation_closed")
		}
		if *fingerprint != fp {
			return nil, fail(409, "creation_mismatch")
		}
		c.status = 200
		return M{"item_id": i.ID, "revision": c.revision(i), "outcome": "located"}, nil
	}
	if !c.now.Before(deadline) {
		return nil, fail(404, "unavailable")
	}
	i, e := c.newItem(draft)
	if e != nil {
		return nil, e
	}
	if _, e = c.tx.Exec(c.ctx, `UPDATE work_creations SET initial_fingerprint=$2,item_id=$3 WHERE create_id=$1 AND item_id IS NULL`, createID, fp, i.ID); e != nil {
		return nil, e
	}
	c.bind(i.ID, i.seat("O").ID)
	return M{"item_id": i.ID, "revision": c.revision(i), "outcome": "created"}, nil
}

func ownerGuard(c *command, result M) error {
	i, err := c.myItem(str(c.target, "item_id"))
	if err != nil {
		return err
	}
	owner := c.mine(i, "O")
	if owner == nil || c.termID != "" && c.termID != owner.ID {
		return fail(404, "unavailable")
	}
	if i.cleared(c.now) && c.kind != "item.cancel" {
		return fail(404, "unavailable")
	}
	c.bind(i.ID, owner.ID)
	return nil
}
func (c *command) owned() (*item, error) {
	if e := ownerGuard(c, nil); e != nil {
		return nil, e
	}
	i := c.loaded[c.itemID]
	if i.Frozen {
		return nil, fail(409, "frozen")
	}
	if i.ClosedAt != nil || i.cleared(c.now) {
		return nil, fail(409, "item_closed")
	}
	if c.kind != "item.edit" && str(c.input, "owner_term") != c.termID {
		return nil, fail(409, "role_conflict")
	}
	if err := c.match("J", i.Revision); err != nil {
		return nil, err
	}
	return i, nil
}

func editItem(c *command) (M, error) {
	i, e := c.owned()
	if e != nil {
		return nil, e
	}
	if i.State != "draft" {
		return nil, fail(409, "published")
	}
	if !exact(c.input, "draft") {
		return nil, fail(422, "invalid_draft")
	}
	d := obj(c.input, "draft")
	due, e := validateDraft(d)
	if e != nil {
		return nil, e
	}
	changed := !bytes.Equal(canonical(initialDraft(i.Brief)), canonical(initialDraft(d)))
	if changed {
		i.Brief = draftBrief(d)
		i.BriefRef = id()
		end := c.now.Add(30 * day)
		i.DraftUntil = &end
		i.DueAt = due
		if _, e = c.tx.Exec(c.ctx, `UPDATE work_items SET brief=$2,brief_ref=$3,due_at=$4,draft_until=$5 WHERE id=$1`, i.ID, i.Brief, i.BriefRef, due, end); e != nil {
			return nil, e
		}
		if e = c.bump(i); e != nil {
			return nil, e
		}
	}
	return M{"item_id": i.ID, "revision": c.revision(i), "changed": changed}, nil
}

func publication(i *item, c *command) (string, error) {
	bad := fail(422, "invalid_publication")
	if !exact(c.input, "owner_term", "mode", "policy", "initial_reviewer", "brief_ref", "extensions") {
		return "", bad
	}
	if str(c.input, "brief_ref") != i.BriefRef {
		return "", fail(409, "stale_revision")
	}
	i.Mode = str(c.input, "mode")
	i.Policy = str(c.input, "policy")
	initial := str(c.input, "initial_reviewer")
	switch i.Mode + "/" + i.Policy + "/" + initial {
	case "request/assignable/owner", "request/assignable/pending", "request/independent/pending", "self/independent/pending":
	default:
		return "", bad
	}
	x := obj(c.input, "extensions")
	if x == nil {
		return "", bad
	}
	for k := range x {
		switch k {
		case "parts", "file_requirements", "review_mode", "reviewer_count", "owner_slot", "flow":
		default:
			return "", bad
		}
	}
	i.Extensions = x
	if err := filePublish(c, i); err != nil {
		return "", err
	}
	seat := ""
	if initial == "owner" {
		seat = "R1"
	}
	if mode, present := x["review_mode"]; present && mode != "single" && mode != "unanimous" {
		return "", bad
	}
	if str(x, "review_mode") == "unanimous" {
		if c.feature("consensus") != "on" {
			return "", fail(409, "consensus_disabled")
		}
		i.ReviewMode = "unanimous"
		i.ReviewerCount = num(x, "reviewer_count")
		if i.ReviewerCount < 2 || i.ReviewerCount > 5 {
			return "", bad
		}
		if initial == "owner" {
			seat = str(x, "owner_slot")
			if !slices.Contains(i.slots()[1:], seat) {
				return "", bad
			}
		} else if x["owner_slot"] != nil {
			return "", bad
		}
	} else if _, ok := x["reviewer_count"]; ok || x["owner_slot"] != nil {
		return "", bad
	}
	return seat, nil
}
func publishItem(c *command) (M, error) {
	i, e := c.owned()
	if e != nil {
		return nil, e
	}
	if i.State != "draft" {
		return nil, fail(409, "published")
	}
	seat, e := publication(i, c)
	if e != nil {
		return nil, e
	}
	i.State = "open"
	if i.Mode == "self" {
		i.State = "working"
	}
	if e = c.bump(i); e != nil {
		return nil, e
	}
	i.PublishedAt = &i.UpdatedAt
	i.DraftUntil = nil
	if _, e = c.tx.Exec(c.ctx, `UPDATE work_items SET state=$2,mode=$3,policy=$4,extensions=$5,review_mode=$6,reviewer_count=$7,published_at=$8,draft_until=NULL WHERE id=$1`, i.ID, i.State, i.Mode, i.Policy, i.Extensions, i.ReviewMode, i.ReviewerCount, c.now); e != nil {
		return nil, e
	}
	if i.Mode == "self" {
		seat = "L"
	}
	if seat != "" {
		if _, e = c.newTerm(i, seat, c.actor, c.epoch); e != nil {
			return nil, e
		}
	}
	for _, hook := range publishHooks {
		if e = hook(c, i); e != nil {
			return nil, e
		}
	}
	return M{"item_id": i.ID, "state": i.State, "revision": c.revision(i), "brief_ref": i.BriefRef}, nil
}

func cancelItem(c *command) (M, error) {
	i, e := c.owned()
	if e != nil {
		return nil, e
	}
	if !exact(c.input, "owner_term", "reason_code") {
		return nil, fail(422, "invalid_input")
	}
	draft := i.PublishedAt == nil
	cause := str(c.input, "reason_code")
	if draft && cause != "abandon" || !draft && cause != "no_longer_needed" && cause != "changed_scope" {
		return nil, fail(422, "invalid_reason")
	}
	why := "canceled"
	body := c.now.Add(90 * day)
	if draft {
		body = c.now
		why = "abandoned"
	}
	if e = c.cancelAt(i, c.now, body, c.now.Add(365*day), why); e != nil {
		return nil, e
	}
	if e = c.enforceRetention(i); e != nil {
		return nil, e
	}
	out := M{"outcome": "canceled"}
	if !draft {
		out["item_code"] = i.Code
	}
	return out, nil
}

func readCreations(c *command) (M, error) {
	if c.query.Get("view") != "" && c.query.Get("view") != "mine" {
		return nil, fail(422, "invalid_view")
	}
	rows, e := c.tx.Query(c.ctx, `SELECT u.create_id::text,u.created_at,u.item_id::text FROM work_creations u
 WHERE u.user_id=$1 AND u.epoch=$2 AND ($3='' OR u.create_id::text=$3) AND (u.item_id IS NOT NULL OR u.deadline>$4)
 ORDER BY u.created_at DESC,u.create_id DESC`, c.actor, c.epoch, c.query.Get("create_id"), c.now)
	if e != nil {
		return nil, e
	}
	type entry struct {
		ID     string
		At     time.Time
		ItemID *string
	}
	a, e := pgx.CollectRows(rows, pgx.RowToStructByPos[entry])
	if e != nil {
		return nil, e
	}
	out := []M{}
	for _, v := range a {
		m := M{"create_id": v.ID, "created_at": v.At.UTC(), "state": "unused"}
		if v.ItemID != nil {
			i, err := c.item(*v.ItemID)
			if errors.Is(err, pgx.ErrNoRows) {
				continue
			}
			if err != nil {
				if p := knownProblem(err); p != nil && p.status == 404 {
					continue
				}
				return nil, err
			}
			if c.mine(i, "O") == nil || i.cleared(c.now) || i.Frozen {
				continue
			}
			m["item_code"] = i.Code
			m["item_id"] = i.ID
			m["state"] = i.State
		}
		out = append(out, m)
	}
	return c.page(out)
}
