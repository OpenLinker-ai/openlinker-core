package collaboration

import (
	"bytes"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
)

func requiredReadItem(c *command, itemID string) (*item, error) {
	if !isID(itemID) {
		return nil, fail(404, "unavailable")
	}
	i := &item{ID: itemID}
	err := c.tx.QueryRow(c.ctx, `SELECT revision,state,owner_id::text,mode,policy,review_mode,reviewer_count,
 COALESCE(brief_ref,''),brief,extensions,next_version,frozen_at IS NOT NULL,closed_at,body_until,cleared_at
 FROM work_items WHERE id=$1`, itemID).Scan(&i.Revision, &i.State, &i.OwnerID, &i.Mode, &i.Policy, &i.ReviewMode,
		&i.ReviewerCount, &i.BriefRef, &i.Brief, &i.Extensions, &i.NextVersion, &i.Frozen, &i.ClosedAt, &i.BodyUntil, &i.ClearedAt)
	if err != nil {
		return nil, err
	}
	if i.cleared(c.now) {
		return nil, fail(404, "unavailable")
	}
	if err = c.reloadTerms(i); err != nil {
		return nil, err
	}
	if !c.member(i) {
		return nil, fail(404, "unavailable")
	}
	return i, nil
}

func requiredReviewStatus(c *command, deliveryIDs []string) (map[string]string, error) {
	out := map[string]string{}
	if len(deliveryIDs) == 0 {
		return out, nil
	}
	ok, err := requiredInstalled(c)
	if err != nil || !ok {
		return out, err
	}
	rows, err := c.tx.Query(c.ctx, `SELECT d.id::text,COALESCE(a.proof_ref::text,''),a.scopes,a.corrected_at IS NOT NULL,
  COALESCE(g.id=m.group_id AND a.cleared_at IS NULL AND a.manifest_ref=d.manifest_ref AND EXISTS(
    SELECT 1 FROM work_recipients p JOIN work_terms t ON t.item_id=p.item_id AND t.id=p.term_id
    WHERE p.delivery_id=d.id AND t.ended_at IS NULL AND t.user_id=$2 AND t.epoch=$3 AND t.slot LIKE 'R%'),false)
 FROM work_deliveries d LEFT JOIN work_required_items m ON m.item_id=d.item_id
 LEFT JOIN work_check_groups g ON g.item_id=d.item_id AND g.required
 LEFT JOIN work_delivery_attestations a ON a.delivery_id=d.id AND a.group_id=m.group_id AND a.version=d.version
 WHERE d.id=ANY($1::uuid[]) AND (g.id IS NOT NULL OR m.item_id IS NOT NULL)`, deliveryIDs, c.actor, c.epoch)
	if err != nil {
		return nil, err
	}
	type record struct {
		delivery, proof       string
		scopes                []string
		corrected, applicable bool
	}
	records, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (record, error) {
		var r record
		err := row.Scan(&r.delivery, &r.proof, &r.scopes, &r.corrected, &r.applicable)
		return r, err
	})
	if err != nil {
		return nil, err
	}
	refs := make(map[string][]string, len(records))
	for _, r := range records {
		if r.proof != "" {
			refs[r.proof] = r.scopes
		}
	}
	states, err := requiredProofStates(c, refs)
	if err != nil {
		return nil, err
	}
	enabled := c.nextMode(requiredFeature) != "disabled"
	for _, r := range records {
		status := "pending"
		if r.corrected || states[r.proof] == "invalid" {
			status = "invalid"
		} else if enabled && r.applicable && states[r.proof] == "ok" && slices.Equal(r.scopes, refs[r.proof]) {
			status = "ok"
		}
		out[r.delivery] = status
	}
	return out, nil
}

func requiredReviewDetail(c *command, itemID, reviewID, deliveryID, roundID string) (M, error) {
	group, err := requiredMarker(c, itemID)
	if err != nil || group == "" {
		return nil, err
	}
	if c.nextMode(requiredFeature) == "disabled" {
		return nil, fail(404, "unavailable")
	}
	i, err := requiredReadItem(c, itemID)
	if err != nil {
		return nil, err
	}
	q, err := c.reviewLookup(i, M{"delivery_id": deliveryID}, false)
	if err != nil {
		return nil, err
	}
	if q.id != reviewID || q.round != roundID || !q.canDecide() {
		return nil, fail(404, "unavailable")
	}
	return requiredReviewView(c, i, q)
}

func requiredVersionBody(c *command, i *item, q *reviewRequest, r *requiredContext) (M, []any, error) {
	body, err := c.reviewBody(i, q)
	if err != nil {
		return nil, nil, err
	}
	audience, _, err := c.reviewAudience(i, q)
	if err != nil {
		return nil, nil, err
	}
	shadow := *c
	shadow.required = r
	if q.manifestRef != shadow.reviewManifest(i, q.version, audience, body) {
		return nil, nil, fail(409, "proof_mismatch")
	}
	return body, audience, nil
}

func requiredReviewView(c *command, i *item, q *reviewRequest) (M, error) {
	if !q.canDecide() || q.status != "pending" || i.State != "review" || i.Frozen {
		return nil, fail(404, "unavailable")
	}
	if err := c.reviewRoster(i); err != nil {
		return nil, err
	}
	r, err := requiredAttestation(c, i, q, false)
	if err != nil {
		return nil, err
	}
	body, audience, err := requiredVersionBody(c, i, q, r)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(canonical(c.audience(i)), canonical(audience)) || q.round != "" && q.setRef != c.reviewSetRef(i, q.round, q.delivery) {
		return nil, fail(409, "changed_audience")
	}
	state, err := requiredProofState(c, r.ref, r.scopes, false)
	if err != nil {
		return nil, err
	}
	if state == "invalid" {
		return nil, fail(409, "proof_revoked")
	}
	view := M{"required": true, "item_id": i.ID, "base": q.base(), "proof_ref": r.ref, "projection": r.projection, "findings": body["findings"], "allowed_actions": []any{}}
	if q.round == "" {
		view["review_id"], view["J"] = q.id, c.revision(i)
	} else {
		view["round_id"], view["V"], view["voted"] = q.round, requiredTag("V", q.seatVersion), q.seatVersion > 1
	}
	if state == "ok" {
		view["allowed_actions"], err = c.reviewActions(i, q, body)
		if err != nil {
			return nil, err
		}
	}
	return view, nil
}

type requiredRecord struct {
	delivery  string
	corrected *time.Time
}

func nextRequiredDetails(c *command, i *item, out M) error {
	group, err := requiredMarker(c, i.ID)
	if err != nil {
		return err
	}
	out["protected"], out["item_revision"] = group != "", c.revision(i)
	if group == "" || i.Frozen || i.cleared(c.now) || c.nextMode(requiredFeature) == "disabled" {
		return nil
	}
	if lead := c.mine(i, "L"); lead != nil && c.feature("parts") != "disabled" {
		var draft *string
		err = c.tx.QueryRow(c.ctx, `SELECT (SELECT a.draft_id::text FROM work_protected_assemblies a
    JOIN assembly_drafts d ON d.id=a.draft_id WHERE a.item_id=$1 AND a.lead_term=$2 AND a.closed_at IS NULL
    AND d.closed_at IS NULL AND d.expires_at>$3 ORDER BY d.target_version LIMIT 1)`, i.ID, lead.ID, c.now).Scan(&draft)
		if err != nil {
			return err
		}
		if draft != nil {
			out["draft_id"] = *draft
		}
	}
	rows, err := c.tx.Query(c.ctx, `SELECT a.delivery_id::text,a.corrected_at FROM work_delivery_attestations a
 WHERE a.item_id=$1 AND a.group_id=$2 AND a.cleared_at IS NULL AND EXISTS(
 SELECT 1 FROM work_recipients p WHERE p.delivery_id=a.delivery_id AND p.term_id=ANY($3::uuid[]))
 ORDER BY a.version DESC`, i.ID, group, c.reviewTerms(i))
	if err != nil {
		return err
	}
	records, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (requiredRecord, error) {
		var v requiredRecord
		err := row.Scan(&v.delivery, &v.corrected)
		return v, err
	})
	if err != nil {
		return err
	}
	summaries := make([]M, 0, len(records))
	for _, v := range records {
		q, err := c.reviewLookup(i, M{"delivery_id": v.delivery}, false)
		if err != nil {
			return err
		}
		r, err := requiredAttestation(c, i, q, false)
		if err != nil {
			return err
		}
		state, err := requiredProofState(c, r.ref, r.scopes, false)
		if err != nil {
			return err
		}
		entry := M{"delivery_id": q.delivery, "version": q.version, "manifest_version": 2, "manifest_ref": q.manifestRef,
			"proof_ref": r.ref, "projection": nil, "status": q.status, "corrected": v.corrected != nil, "corrected_at": nil}
		if v.corrected != nil {
			entry["corrected_at"] = v.corrected.UTC()
		}
		if state != "invalid" && v.corrected == nil {
			if _, _, err = requiredVersionBody(c, i, q, r); err != nil {
				return err
			}
			entry["projection"] = r.projection
		}
		summaries = append(summaries, entry)
		if q.status == "pending" && q.canDecide() && state != "invalid" {
			out["review"], err = requiredReviewView(c, i, q)
			if err != nil {
				return err
			}
		}
	}
	out["attestations"] = summaries
	return nil
}

func nextReceivedProof(c *command, groupID, proofRef string) (M, error) {
	ok, err := requiredInstalled(c)
	if err != nil || !ok {
		return nil, err
	}
	var itemID, delivery string
	err = c.tx.QueryRow(c.ctx, `SELECT a.item_id::text,a.delivery_id::text FROM work_delivery_attestations a
 WHERE a.group_id=$1 AND a.proof_ref=$2 AND a.cleared_at IS NULL AND EXISTS(
 SELECT 1 FROM work_recipients p JOIN work_terms t ON p.item_id=t.item_id AND p.term_id=t.id
 WHERE p.delivery_id=a.delivery_id AND t.ended_at IS NULL AND t.user_id=$3 AND t.epoch=$4)
 ORDER BY a.version DESC LIMIT 1`, groupID, proofRef, c.actor, c.epoch).Scan(&itemID, &delivery)
	if requiredAbsent(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if c.nextMode(requiredFeature) == "disabled" {
		return nil, fail(404, "unavailable")
	}
	i, err := c.myItem(itemID)
	if err != nil {
		return nil, err
	}
	if i.Frozen || i.cleared(c.now) {
		return nil, fail(404, "unavailable")
	}
	q, err := c.reviewLookup(i, M{"delivery_id": delivery}, false)
	if err != nil {
		return nil, err
	}
	r, err := requiredAttestation(c, i, q, false)
	if err != nil {
		return nil, err
	}
	if _, _, err = requiredVersionBody(c, i, q, r); err != nil {
		return nil, err
	}
	state, err := requiredProofState(c, r.ref, r.scopes, false)
	if err != nil {
		return nil, err
	}
	if state == "invalid" {
		return nil, fail(404, "unavailable")
	}
	return M{"proof_ref": r.ref, "projection": r.projection, "expires_at": r.ended.Add(day).UTC(), "applicable": false}, nil
}
