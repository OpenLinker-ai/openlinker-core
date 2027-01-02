package collaboration

import (
	"github.com/jackc/pgx/v5"
)

func (c *command) applicantView(i *item, o *offer) (M, error) {
	if o.Applicant != c.actor || o.Epoch != c.epoch {
		return nil, fail(404, "unavailable")
	}
	m := M{"offer_id": o.ID, "stage": o.Stage, "version": o.Version}
	if o.ClosedAt != nil {
		if !c.now.Before(o.ClosedAt.Add(30 * day)) {
			return nil, fail(404, "unavailable")
		}
		m["closed_at"] = o.ClosedAt.UTC()
		return m, nil
	}
	if e := c.checkOffer(i, o); e != nil {
		return nil, e
	}
	m["slot"] = o.Slot
	m["expires_at"] = o.ExpiresAt.UTC()
	allowed := []string{"decline"}
	switch o.Stage {
	case "applied":
		m["check_code"] = o.Code
		m["applicant_ref"] = o.ApplicantRef
	case "verified":
		effects, ref, e := c.effects(i, o)
		if e != nil {
			return nil, e
		}
		m["effects"] = effects
		m["effects_ref"] = ref
		m["brief_ref"] = i.BriefRef
		m["brief"] = i.Brief
		m["policy"] = i.Policy
		if o.Slot != "L" || o.Incumbent == "" || i.reviewersReady() {
			allowed = []string{"accept_offer", "decline"}
		}
	default:
		return nil, fail(404, "unavailable")
	}
	m["allowed_actions"] = allowed
	return m, nil
}
func readOffer(c *command) (M, error) {
	i, o, e := c.getOffer(str(c.target, "offer_id"))
	if e != nil {
		return nil, e
	}
	return c.applicantView(i, o)
}
func listOffers(c *command) (M, error) {
	if view := c.query.Get("view"); view != "" && view != "mine" {
		return nil, fail(422, "invalid_view")
	}
	rows, e := c.tx.Query(c.ctx, `SELECT id::text FROM work_offers WHERE applicant_id=$1 AND applicant_epoch=$2 AND
 (closed_at IS NULL OR closed_at>$3) ORDER BY created_at DESC,id DESC`, c.actor, c.epoch, c.now.Add(-30*day))
	if e != nil {
		return nil, e
	}
	ids, e := pgx.CollectRows(rows, pgx.RowTo[string])
	if e != nil {
		return nil, e
	}
	out := []M{}
	for _, key := range ids {
		i, o, err := c.getOffer(key)
		if err != nil {
			if p := knownProblem(err); p != nil && p.status == 404 {
				continue
			}
			return nil, err
		}
		row, err := c.applicantView(i, o)
		if err != nil {
			if p := knownProblem(err); p != nil && p.status == 404 {
				continue
			}
			return nil, err
		}
		out = append(out, row)
	}
	return c.page(out)
}
func staffing(c *command) (M, error) {
	i, err := c.myItem(str(c.target, "item_id"))
	if err != nil {
		return nil, err
	}
	o := c.mine(i, "O")
	if o == nil || i.State == "draft" || i.Frozen {
		return nil, fail(404, "unavailable")
	}
	if i.cleared(c.now) {
		return nil, fail(410, "body_removed")
	}
	child, err := c.childActions(i)
	if err != nil {
		return nil, err
	}
	rows, err := c.tx.Query(c.ctx, offerColumns+`WHERE o.item_id=$1 AND (o.closed_at IS NULL OR (o.stage='accepted' AND o.handover IS NOT NULL))
 ORDER BY o.closed_at NULLS FIRST,o.slot,o.id`, i.ID)
	if err != nil {
		return nil, err
	}
	offers, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (M, error) {
		v, e := readOfferRow(r)
		if e != nil {
			return nil, e
		}
		actions := []string{}
		if v.ClosedAt == nil && c.mode == "on" && child.canInvite() {
			actions = append(actions, "offer.revoke")
			if v.Stage == "applied" {
				actions = append(actions, "offer.verify")
			}
		}
		m := M{"offer_id": v.ID, "slot": v.Slot, "stage": v.Stage, "version": v.Version, "expires_at": v.ExpiresAt.UTC(), "closure_ref": v.ClosureRef,
			"handover": v.Handover, "incumbent": nullableID(v.Incumbent), "reason_code": v.Reason, "allowed_actions": actions}
		if v.Stage == "applied" {
			m["check_code"] = v.Code
			m["applicant_ref"] = v.ApplicantRef
		}
		return m, nil
	})
	if err != nil {
		return nil, err
	}
	return M{"item_id": i.ID, "revision": c.revision(i), "owner_term": o.ID, "terms": c.termViews(i), "slots": i.slots(), "offers": offers, "allowed_actions": c.itemActions(i, child)}, nil
}
