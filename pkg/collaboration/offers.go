package collaboration

import (
	"crypto/hmac"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

type offer struct {
	ID, ItemID, Slot, OwnerTerm, Incumbent, Stage, Applicant, ApplicantRef, Code, Reason, AcceptedTerm, ClosureRef string
	Version, Epoch, InviteEpoch                                                                                    int64
	CreatedAt, ExpiresAt                                                                                           time.Time
	ClosedAt                                                                                                       *time.Time
	Handover                                                                                                       *string
}

func init() {
	addRead("/offers", "", listOffers)
	addRead("/offers/:offer_id", "", readOffer)
	addRead("/items/:item_id/staffing", "", staffing)
	addAction("offer.issue", "POST", "/items/:item_id/offers", 201, "J", "", issueOffer)
	addAction("offer.apply", "POST", "/offers/apply", 200, "", "", applyOffer)
	addAction("seat.take", "POST", "/items/:item_id/take-review", 200, "J", "", takeSeat)
	for _, s := range []string{"verify", "accept", "decline", "revoke"} {
		addAction("offer."+s, "POST", "/offers/:offer_id/"+s, 200, "F", "", updateOffer)
		addGuard("offer."+s, offerGuard)
	}
	addGuard("offer.apply", offerGuard)
}

const offerColumns = `SELECT o.id::text,o.item_id::text,o.slot,o.owner_term::text,COALESCE(o.incumbent::text,''),
 o.stage,COALESCE(o.applicant_id::text,''),COALESCE(a.applicant_ref,''),COALESCE(o.check_code,''),o.reason,
 COALESCE(o.accepted_term::text,''),o.closure_ref,o.version,COALESCE(o.applicant_epoch,0),o.invite_epoch,o.created_at,o.expires_at,o.closed_at,o.handover
 FROM work_offers o LEFT JOIN work_accounts a ON a.user_id=o.applicant_id AND a.epoch=o.applicant_epoch AND a.eligible `

func readOfferRow(row pgx.Row) (*offer, error) {
	o := &offer{}
	err := row.Scan(&o.ID, &o.ItemID, &o.Slot, &o.OwnerTerm, &o.Incumbent, &o.Stage, &o.Applicant, &o.ApplicantRef, &o.Code, &o.Reason, &o.AcceptedTerm, &o.ClosureRef, &o.Version, &o.Epoch, &o.InviteEpoch, &o.CreatedAt, &o.ExpiresAt, &o.ClosedAt, &o.Handover)
	return o, err
}
func (c *command) getOffer(offerID string) (*item, *offer, error) {
	if !isID(offerID) {
		return nil, nil, fail(404, "unavailable")
	}
	var itemID string
	if err := c.tx.QueryRow(c.ctx, "SELECT item_id::text FROM work_offers WHERE id=$1", offerID).Scan(&itemID); err != nil {
		return nil, nil, err
	}
	i, err := c.item(itemID)
	if err != nil {
		return nil, nil, err
	}
	o, err := readOfferRow(c.tx.QueryRow(c.ctx, offerColumns+"WHERE o.id=$1 FOR UPDATE OF o", offerID))
	if err != nil {
		return nil, nil, err
	}
	return i, o, nil
}
func (c *command) tokenOffer() (*item, *offer, error) {
	token := str(c.input, "token")
	var oid string
	err := c.tx.QueryRow(c.ctx, `SELECT id::text FROM work_offers WHERE token_digest=$1 AND stage='issued' AND invite_epoch=$2`, c.digest("offer", token), c.inviteEpoch).Scan(&oid)
	if err != nil {
		return nil, nil, err
	}
	i, o, err := c.getOffer(oid)
	if err != nil {
		return nil, nil, err
	}
	if o.Stage != "issued" || o.InviteEpoch != c.inviteEpoch || !c.now.Before(o.ExpiresAt) || i.Frozen || !i.inProgress() {
		return nil, nil, fail(404, "unavailable")
	}
	return i, o, nil
}

func (c *command) canOccupy(i *item, slot, actor string) error {
	if !slices.Contains(i.slots(), slot) {
		return fail(422, "invalid_slot")
	}
	if i.OwnerID == actor {
		return fail(409, "role_conflict")
	}
	for _, t := range i.Terms {
		if t.UserID == actor {
			return fail(409, "role_conflict")
		}
	}
	if slot != "L" {
		var prior bool
		e := c.tx.QueryRow(c.ctx, `SELECT EXISTS(SELECT 1 FROM work_terms WHERE item_id=$1 AND user_id=$2 AND slot='L')`, i.ID, actor).Scan(&prior)
		if e != nil {
			return e
		}
		if prior {
			return fail(409, "role_conflict")
		}
	}
	return nil
}
func (c *command) checkOffer(i *item, o *offer) error {
	if i.Frozen {
		return fail(409, "frozen")
	}
	if !i.inProgress() || i.cleared(c.now) {
		return fail(409, "item_closed")
	}
	if o.Stage == "expired" || !c.now.Before(o.ExpiresAt) {
		return fail(410, "offer_expired")
	}
	if o.ClosedAt != nil || o.InviteEpoch != c.inviteEpoch || i.seat("O") == nil || i.seat("O").ID != o.OwnerTerm {
		return fail(409, "role_conflict")
	}
	old := i.seat(o.Slot)
	if o.Incumbent == "" && old != nil || o.Incumbent != "" && (old == nil || old.ID != o.Incumbent) {
		return fail(409, "role_conflict")
	}
	if o.Applicant != "" {
		if o.ApplicantRef == "" {
			return fail(409, "role_conflict")
		}
		if e := c.canOccupy(i, o.Slot, o.Applicant); e != nil {
			return e
		}
	}
	return partsChildCheck(c, i)
}
func offerGuard(c *command, result M) error {
	if c.kind == "offer.apply" && result == nil {
		if len(c.input) == 0 {
			return nil
		}
		i, _, err := c.tokenOffer()
		if err != nil {
			return err
		}
		c.bind(i.ID, "")
		return nil
	}
	key := str(c.target, "offer_id")
	if c.kind == "offer.apply" {
		key = str(result, "offer_id")
	}
	i, o, err := c.getOffer(key)
	if err != nil {
		return err
	}
	if c.kind == "offer.verify" || c.kind == "offer.revoke" {
		t := c.mine(i, "O")
		if t == nil || t.ID != o.OwnerTerm || c.termID != "" && c.termID != t.ID {
			return fail(404, "unavailable")
		}
		c.bind(i.ID, t.ID)
	} else {
		if o.Applicant != c.actor || o.Epoch != c.epoch || o.ClosedAt != nil && !c.now.Before(o.ClosedAt.Add(30*day)) {
			return fail(404, "unavailable")
		}
		if c.kind == "offer.accept" && result != nil {
			t := i.byTerm(str(result, "term_id"))
			if t == nil || t.UserID != c.actor || t.Epoch != c.epoch || t.ID != o.AcceptedTerm {
				return fail(404, "unavailable")
			}
		}
		c.bind(i.ID, o.AcceptedTerm)
	}
	return nil
}

func (c *command) replaceOffer(i *item, slot string, value any, stage string) error {
	old, err := readOfferRow(c.tx.QueryRow(c.ctx, offerColumns+"WHERE o.item_id=$1 AND o.slot=$2 AND o.closed_at IS NULL FOR UPDATE OF o", i.ID, slot))
	if errors.Is(err, pgx.ErrNoRows) {
		if value != nil {
			return fail(409, "stale_revision")
		}
		return nil
	}
	if err != nil {
		return err
	}
	m, _ := value.(M)
	if !exact(m, "offer_id", "version") || str(m, "offer_id") != old.ID || num(m, "version") != old.Version {
		return fail(409, "stale_revision")
	}
	_, err = c.tx.Exec(c.ctx, `UPDATE work_offers SET stage=$2,closed_at=$3,version=version+1,token_digest=NULL,check_code=NULL,handover=NULL WHERE id=$1`, old.ID, stage, c.now)
	return err
}
func issueOffer(c *command) (M, error) {
	i, e := c.owned()
	if e != nil {
		return nil, e
	}
	if !i.inProgress() {
		return nil, fail(409, "item_closed")
	}
	if err := partsChildCheck(c, i); err != nil {
		return nil, err
	}
	m := c.input
	slot := str(m, "slot")
	if !slices.Contains(i.slots(), slot) {
		return nil, fail(422, "invalid_slot")
	}
	if val, ok := m["handover"]; ok && (slot != "L" || val == nil || !validText(str(m, "handover"), 1000)) {
		return nil, fail(422, "invalid_handover")
	}
	reason := str(m, "reason_code")
	original := ""
	old := i.seat(slot)
	if old != nil {
		incumbent := obj(m, "incumbent")
		if !exact(incumbent, "term_id", "term_version") {
			return nil, fail(422, "invalid_incumbent")
		}
		if str(incumbent, "term_id") != old.ID || num(incumbent, "term_version") != old.Version {
			return nil, fail(409, "role_conflict")
		}
		if reason != "handoff" && reason != "availability" {
			return nil, fail(422, "invalid_reason")
		}
		if slot == "L" && !i.reviewersReady() {
			return nil, fail(409, "missing_reviewers")
		}
		original = old.ID
	} else {
		if m["incumbent"] != nil {
			return nil, fail(409, "role_conflict")
		}
		if reason != "initial" && reason != "vacancy" && reason != "availability" {
			return nil, fail(422, "invalid_reason")
		}
		if reason == "initial" {
			var prior bool
			if err := c.tx.QueryRow(c.ctx, "SELECT EXISTS(SELECT 1 FROM work_terms WHERE item_id=$1 AND slot=$2)", i.ID, slot).Scan(&prior); err != nil {
				return nil, err
			}
			if prior || m["replace"] != nil {
				return nil, fail(422, "invalid_reason")
			}
		}
	}
	if e = c.replaceOffer(i, slot, m["replace"], "superseded"); e != nil {
		return nil, e
	}
	token := randomKey()
	key := id()
	expiry := c.now.Add(7 * day)
	if _, e = c.tx.Exec(c.ctx, `INSERT INTO work_offers(id,item_id,slot,owner_term,incumbent,stage,invite_epoch,token_digest,reason,handover,created_at,expires_at)
 VALUES($1,$2,$3,$4,$5,'issued',$6,$7,$8,$9,$10,$11)`, key, i.ID, slot, c.termID, nullableID(original), c.inviteEpoch, c.digest("offer", token), reason, m["handover"], c.now, expiry); e != nil {
		return nil, e
	}
	if e = c.bump(i); e != nil {
		return nil, e
	}
	c.once("fragment")
	return M{"item_id": i.ID, "revision": c.revision(i), "offer_id": key, "version": 1, "expires_at": expiry, "fragment": token}, nil
}

func applyOffer(c *command) (M, error) {
	i, o, e := c.tokenOffer()
	if e != nil {
		return nil, e
	}
	if e = c.checkOffer(i, o); e != nil {
		return nil, e
	}
	if e = c.canOccupy(i, o.Slot, c.actor); e != nil {
		return nil, e
	}
	check := strings.ToUpper(strings.ReplaceAll(id(), "-", "")[:8])
	_, e = c.tx.Exec(c.ctx, `UPDATE work_offers SET stage='applied',version=version+1,applicant_id=$2,applicant_epoch=$3,check_code=$4,token_digest=NULL WHERE id=$1`, o.ID, c.actor, c.epoch, check)
	if e != nil {
		return nil, e
	}
	if e = c.bump(i); e != nil {
		return nil, e
	}
	c.bind(i.ID, "")
	return M{"offer_id": o.ID, "stage": "applied", "version": o.Version + 1}, nil
}

func (c *command) effects(i *item, o *offer) (M, string, error) {
	rows, err := c.tx.Query(c.ctx, `SELECT id::text,slot FROM work_offers WHERE item_id=$1 AND id<>$2 AND applicant_id=$3 AND applicant_epoch=$4
 AND closed_at IS NULL AND expires_at>$5 AND invite_epoch=$6 ORDER BY id`, i.ID, o.ID, o.Applicant, o.Epoch, c.now, c.inviteEpoch)
	if err != nil {
		return nil, "", err
	}
	others, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (M, error) {
		var v, slot string
		if e := r.Scan(&v, &slot); e != nil {
			return nil, e
		}
		return M{"offer_id": v, "slot": slot}, nil
	})
	if err != nil {
		return nil, "", err
	}
	ready := true
	for _, s := range i.slots()[1:] {
		if s != o.Slot && i.seat(s) == nil {
			ready = false
		}
	}
	effects := M{"slot": o.Slot, "replacing": o.Incumbent != "", "has_lead_after": o.Slot == "L" || i.seat("L") != nil,
		"reviewers_ready_after": ready, "can_submit_after": o.Slot == "L" && ready, "prior_read_after": false, "closes_mine": others}
	child, e := partsChildView(c, i)
	if e != nil {
		return nil, "", e
	}
	if child != nil {
		effects["child"] = child
	}
	ref := c.digest("effects", []any{o.ID, o.Version, o.Applicant, o.Epoch, o.InviteEpoch, i.BriefRef, o.Incumbent, effects})
	return effects, ref, nil
}

func updateOffer(c *command) (M, error) {
	i, o, err := c.getOffer(str(c.target, "offer_id"))
	if err != nil {
		return nil, err
	}
	if err = c.checkOffer(i, o); err != nil {
		return nil, err
	}
	if err = c.match("F", o.Version); err != nil {
		return nil, err
	}
	if (c.kind == "offer.verify" || c.kind == "offer.revoke") && str(c.input, "owner_term") != o.OwnerTerm {
		return nil, fail(409, "role_conflict")
	}
	var stage string
	switch c.kind {
	case "offer.verify":
		if o.Stage != "applied" || str(c.input, "slot") != o.Slot || str(c.input, "applicant_ref") != o.ApplicantRef ||
			!hmac.Equal([]byte(o.Code), []byte(str(c.input, "check_code"))) {
			return nil, fail(409, "verification_failed")
		}
		stage = "verified"
	case "offer.revoke":
		stage = "revoked"
	case "offer.decline":
		if o.Stage != "verified" && o.Stage != "applied" {
			return nil, fail(409, "role_conflict")
		}
		stage = "declined"
	case "offer.accept":
		if o.Slot == "L" {
			if err = requiredLegacyGuard(c, i, "offer.accept"); err != nil {
				return nil, err
			}
		}
		if o.Stage != "verified" || o.Slot != str(c.input, "slot") || str(c.input, "brief_ref") != i.BriefRef {
			return nil, fail(409, "effects_changed")
		}
		_, ref, e := c.effects(i, o)
		if e != nil {
			return nil, e
		}
		if !hmac.Equal([]byte(ref), []byte(str(c.input, "effects_ref"))) {
			return nil, fail(409, "effects_changed")
		}
		if o.Slot == "L" && o.Incumbent != "" && !i.reviewersReady() {
			return nil, fail(409, "missing_reviewers")
		}
		return c.accept(i, o)
	default:
		return nil, fail(422, "invalid_operation")
	}
	_, err = c.tx.Exec(c.ctx, `UPDATE work_offers SET version=version+1,stage=$2,token_digest=NULL,check_code=NULL,
 handover=CASE WHEN $2='verified' THEN handover ELSE NULL END,closed_at=CASE WHEN $2='verified' THEN NULL ELSE $3::timestamptz END WHERE id=$1`, o.ID, stage, c.now)
	if err != nil {
		return nil, err
	}
	if err = c.bump(i); err != nil {
		return nil, err
	}
	return M{"offer_id": o.ID, "stage": stage, "version": o.Version + 1}, nil
}

func (c *command) accept(i *item, o *offer) (M, error) {
	if o.Incumbent != "" {
		if _, e := c.tx.Exec(c.ctx, "UPDATE work_offers SET incumbent=NULL WHERE id=$1", o.ID); e != nil {
			return nil, e
		}
		if err := c.endTerm(i, o.Incumbent, o.Slot, "handoff"); err != nil {
			return nil, err
		}
	}
	if err := c.bump(i); err != nil {
		return nil, err
	}
	t, e := c.newTerm(i, o.Slot, c.actor, c.epoch)
	if e != nil {
		return nil, e
	}
	if _, e = c.tx.Exec(c.ctx, `UPDATE work_offers SET stage='accepted',incumbent=$2,accepted_term=$3,version=version+1,closed_at=$4,check_code=NULL,token_digest=NULL WHERE id=$1`,
		o.ID, nullableID(o.Incumbent), t.ID, c.now); e != nil {
		return nil, e
	}
	if _, e = c.tx.Exec(c.ctx, `UPDATE work_offers SET stage='role_conflict',version=version+1,closed_at=$4,check_code=NULL,token_digest=NULL,handover=NULL
 WHERE item_id=$1 AND applicant_id=$2 AND applicant_epoch=$3 AND closed_at IS NULL`, i.ID, c.actor, c.epoch, c.now); e != nil {
		return nil, e
	}
	if e = c.reflectAssignment(i); e != nil {
		return nil, e
	}
	c.bind(i.ID, t.ID)
	return M{"offer_id": o.ID, "item_id": i.ID, "revision": c.revision(i), "term_id": t.ID, "term_version": t.Version}, nil
}
func takeSeat(c *command) (M, error) {
	i, e := c.owned()
	if e != nil {
		return nil, e
	}
	slot := str(c.input, "slot")
	if !i.inProgress() || i.Policy != "assignable" || i.Mode != "request" || !slices.Contains(i.slots()[1:], slot) || i.seat(slot) != nil {
		return nil, fail(409, "role_conflict")
	}
	if str(c.input, "reason_code") != "owner_take" {
		return nil, fail(422, "invalid_reason")
	}
	if e = partsChildCheck(c, i); e != nil {
		return nil, e
	}
	if e = c.replaceOffer(i, slot, c.input["close_offer"], "revoked"); e != nil {
		return nil, e
	}
	if e = c.bump(i); e != nil {
		return nil, e
	}
	t, e := c.newTerm(i, slot, c.actor, c.epoch)
	if e != nil {
		return nil, e
	}
	return M{"item_id": i.ID, "revision": c.revision(i), "term_id": t.ID, "term_version": t.Version}, nil
}
