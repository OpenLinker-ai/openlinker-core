package collaboration

import (
	"errors"

	"github.com/jackc/pgx/v5"
)

func partsIsChild(c *command, itemID string) (bool, error) {
	if ok, err := partsInstalled(c); err != nil || !ok {
		return false, err
	}
	var ok bool
	err := c.tx.QueryRow(c.ctx, "SELECT EXISTS (SELECT 1 FROM part_children WHERE child_id=$1)", itemID).Scan(&ok)
	return ok, err
}

func partsCreateChild(c *command) (M, error) {
	i, err := partsParent(c, true)
	if err != nil {
		return nil, err
	}
	partID := str(c.target, "part_id")
	lead := i.seat("L").ID
	generation := num(c.input, "generation")
	var available bool
	err = c.tx.QueryRow(c.ctx, `SELECT p.generation=$3 AND NOT EXISTS (SELECT 1 FROM part_links WHERE part_id=p.id)
		FROM work_parts p WHERE p.item_id=$1 AND p.id=$2`, i.ID, partID, generation).Scan(&available)
	if err != nil {
		return nil, err
	}
	if !available {
		return nil, fail(409, "part_occupied")
	}
	published := c.now
	child, err := c.insertItem(obj(c.input, "draft"), &item{State: "open", Mode: "request", Policy: "assignable", PublishedAt: &published})
	if err != nil {
		return nil, err
	}
	if _, err = c.newTerm(child, "R1", c.actor, c.epoch); err != nil {
		return nil, err
	}
	if _, err = c.tx.Exec(c.ctx, `INSERT INTO part_children(child_id,generation,state,purpose,created_at) VALUES($1,$2,'linked',$3,$4)`,
		child.ID, generation, str(c.input, "purpose"), c.now); err != nil {
		return nil, err
	}
	if _, err = c.tx.Exec(c.ctx, `INSERT INTO part_links(parent_id,part_id,generation,coordinator_term,child_id,incarnation,invite_epoch,created_at)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8)`, i.ID, partID, generation, lead, child.ID, c.incarnation, c.inviteEpoch, c.now); err != nil {
		return nil, err
	}
	c.bind(i.ID, lead)
	if err = c.bump(i); err != nil {
		return nil, err
	}
	return M{"item_id": i.ID, "revision": c.revision(i), "part_id": partID, "generation": generation, "child_id": child.ID}, nil
}

func partsDetach(c *command) (M, error) {
	i, err := partsParent(c, true)
	if err != nil {
		return nil, err
	}
	partID, generation := str(c.target, "part_id"), num(c.input, "generation")
	var childID string
	err = c.tx.QueryRow(c.ctx, `SELECT child_id::text FROM part_links WHERE parent_id=$1 AND part_id=$2 AND generation=$3 AND coordinator_term=$4`,
		i.ID, partID, generation, c.termID).Scan(&childID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fail(409, "part_detached")
	}
	if err != nil {
		return nil, err
	}
	if err = c.bump(i); err != nil {
		return nil, err
	}
	if err = partsUnlink(c, childID, nil); err != nil {
		return nil, err
	}
	return M{"item_id": i.ID, "revision": c.revision(i), "part_id": partID, "generation": generation + 1}, nil
}

func partsChildView(c *command, i *item) (M, error) {
	if c.feature("parts") == "disabled" {
		return nil, nil
	}
	return partsChildState(c, i)
}

func partsChildState(c *command, i *item) (M, error) {
	if i.Frozen || i.cleared(c.now) {
		return nil, nil
	}
	child, err := partsIsChild(c, i.ID)
	if err != nil || !child {
		return nil, err
	}
	if err = partsRefreshLinks(c, i.ID); err != nil {
		return nil, err
	}
	var state, purpose, purposeRef, confirmed, confirmation, coordinator string
	var generation, revision int64
	err = c.tx.QueryRow(c.ctx, `SELECT ch.state,ch.purpose,ch.purpose_ref::text,ch.generation,ch.link_revision,
		coalesce(ch.confirmed_term::text,''),coalesce(ch.confirmation_ref,''),coalesce(l.coordinator_term::text,'')
		FROM part_children ch LEFT JOIN part_links l ON ch.child_id=l.child_id WHERE ch.child_id=$1`, i.ID).
		Scan(&state, &purpose, &purposeRef, &generation, &revision, &confirmed, &confirmation, &coordinator)
	if err != nil {
		return nil, err
	}
	if state == "linked" && coordinator == "" {
		if err = partsUnlink(c, i.ID, nil); err != nil {
			return nil, err
		}
		state = "detached"
		revision++
	}
	ref := c.digest("parts.child", M{"generation": generation, "link_revision": revision, "coordinator": coordinator,
		"purpose_ref": purposeRef, "audience": partsRecipientRef(c, i), "state": state, "purpose": purpose})
	lead := i.seat("L")
	accepted := state == "linked" || state == "standalone" && lead != nil && confirmed == lead.ID && confirmation == ref
	audience, display := c.audience(i), c.display(i)
	if !c.member(i) {
		visible := make([]any, 0, 2)
		display = M{}
		for _, raw := range audience {
			row := raw.(M)
			if row["slot"] == "L" {
				continue
			}
			visible = append(visible, row)
			if t := i.byTerm(str(row, "term_id")); t != nil {
				display[t.PersonRef] = t.DisplayName
			}
		}
		audience = visible
	}
	return M{"state": state, "generation": generation, "link_revision": revision, "purpose": purpose, "purpose_ref": purposeRef,
		"link_ref": ref, "confirmed": accepted, "audience": audience, "display": display, "retention_days": 90}, nil
}

func partsChildCheck(c *command, i *item) error {
	view, err := partsChildState(c, i)
	if err != nil || view == nil {
		return err
	}
	if view["state"] == "detached" && !c.member(i) {
		return fail(404, "unavailable")
	}
	if c.feature("parts") == "disabled" {
		return fail(409, "parts_disabled")
	}
	if i.Mode != "request" || i.Policy != "assignable" || i.ReviewMode != "single" || i.ReviewerCount != 1 {
		return fail(409, "child_restricted")
	}
	if r := i.seat("R1"); r != nil && r.UserID != i.OwnerID {
		return fail(409, "role_conflict")
	}
	switch c.kind {
	case "seat.take":
		if c.actor != i.OwnerID || str(c.input, "slot") != "R1" {
			return fail(409, "child_restricted")
		}
		return nil
	case "offer.issue", "offer.verify", "offer.accept", "offer.apply":
		if slot := str(c.input, "slot"); slot != "" && slot != "L" {
			return fail(409, "child_restricted")
		}
		if view["state"] == "detached" {
			return fail(409, "part_detached")
		}
	case "blocker.open", "blocker.answer", "blocker.resolve", "delivery.preview", "delivery.submit":
		if view["confirmed"] != true {
			return fail(409, "part_detached")
		}
	}
	return nil
}

func partsStandalone(c *command) (*item, M, error) {
	i, err := c.item(c.itemID)
	if err != nil {
		return nil, nil, err
	}
	view, err := partsChildView(c, i)
	if err != nil {
		return nil, nil, err
	}
	if view == nil || view["state"] == "linked" || !i.inProgress() || i.Frozen {
		return nil, nil, fail(409, "invalid_child_state")
	}
	if err = c.match("J", i.Revision); err != nil {
		return nil, nil, err
	}
	return i, view, nil
}

func partsPurpose(c *command) (M, error) {
	i, _, err := partsStandalone(c)
	if err != nil {
		return nil, err
	}
	if str(c.input, "owner_term") != c.termID {
		return nil, fail(409, "role_conflict")
	}
	ref := id()
	if _, err = c.tx.Exec(c.ctx, `UPDATE part_children SET state='standalone',purpose=$2,purpose_ref=$3,link_revision=link_revision+1,
		confirmed_term=NULL,confirmation_ref=NULL WHERE child_id=$1`, i.ID, str(c.input, "purpose"), ref); err != nil {
		return nil, err
	}
	if err = c.closeOffers(i, "superseded"); err != nil {
		return nil, err
	}
	if _, err = c.tx.Exec(c.ctx, "DELETE FROM work_previews WHERE item_id=$1 AND used_at IS NULL", i.ID); err != nil {
		return nil, err
	}
	if err = c.bump(i); err != nil {
		return nil, err
	}
	return M{"item_id": i.ID, "revision": c.revision(i), "purpose_ref": ref}, nil
}

func partsConfirm(c *command) (M, error) {
	i, view, err := partsStandalone(c)
	if err != nil {
		return nil, err
	}
	owner, r := i.seat("O"), i.seat("R1")
	if owner == nil || r == nil || owner.UserID != r.UserID || str(c.input, "lead_term") != c.termID ||
		view["state"] != "standalone" || str(c.input, "purpose_ref") != view["purpose_ref"] || str(c.input, "link_ref") != view["link_ref"] {
		return nil, fail(409, "changed_audience")
	}
	if view["confirmed"] != true {
		if _, err = c.tx.Exec(c.ctx, "UPDATE part_children SET confirmed_term=$2,confirmation_ref=$3 WHERE child_id=$1",
			i.ID, c.termID, view["link_ref"]); err != nil {
			return nil, err
		}
		if err = c.bump(i); err != nil {
			return nil, err
		}
	} else {
		c.unchanged = true
	}
	return M{"item_id": i.ID, "revision": c.revision(i), "purpose_ref": view["purpose_ref"]}, nil
}

func partsChildDelivery(c *command, i *item, draft M, deliveryID string, view M) (M, error) {
	if c.feature("parts") == "disabled" {
		return nil, fail(409, "parts_disabled")
	}
	if view["confirmed"] != true {
		return nil, fail(409, "part_detached")
	}
	owner, lead, r := i.seat("O"), c.mine(i, "L"), i.seat("R1")
	if owner == nil || lead == nil || r == nil || r.UserID != owner.UserID || owner.UserID != i.OwnerID || i.ReviewerCount != 1 ||
		i.ReviewMode != "single" || i.Mode != "request" || i.Policy != "assignable" {
		return nil, fail(409, "role_conflict")
	}
	input := obj(obj(draft, "extensions"), "assembly")
	requested, err := partsChildRanges(input, str(view, "link_ref"), view["state"] == "linked")
	if err != nil {
		return nil, err
	}
	if len(requested) > 0 {
		if c.feature("parts") != "on" || c.mode != "on" {
			return nil, fail(409, "parts_disabled")
		}
		summary, findings := str(draft, "summary"), list(draft, "findings")
		if _, err := partsSegments(partsFields(summary, findings), requested, nil); err != nil {
			return nil, err
		}
		if deliveryID != "" {
			allowed := list(input, "ranges")
			binding := partsCandidateRef(c, i.ID, deliveryID, lead.ID, lead.Epoch, summary, findings, allowed)
			_, err = c.tx.Exec(c.ctx, `INSERT INTO part_candidates(child_id,delivery_id,generation,author_term,author_epoch,ranges,text_ref)
				VALUES($1,$2,$3,$4,$5,$6,$7)`, i.ID, deliveryID, view["generation"], lead.ID, lead.Epoch, allowed, binding)
			if err != nil {
				return nil, err
			}
		}
	}
	return M{"dependencies": M{"child": view["link_ref"], "declaration": c.digest("parts.declaration", input)}}, nil
}
