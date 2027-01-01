package collaboration

import (
	"maps"
)

func requiredDelivery(c *command) (M, error) {
	i := c.loaded[c.itemID]
	group, err := requiredGroupForItem(c, i)
	if err != nil {
		return nil, err
	}
	kind := "delivery.preview"
	if c.kind == "required.submit" {
		kind = "delivery.submit"
	}
	input := maps.Clone(c.input)
	delete(input, "proof_ref")
	input["lead_term"] = c.termID
	c.required = &requiredContext{action: kind, itemID: i.ID, group: group, ref: str(c.input, "proof_ref")}
	out, err := requiredOriginal(c, kind, input, c.condition, reviewPrepare)
	if err != nil {
		return nil, err
	}
	if kind == "delivery.preview" {
		return M{"preview_id": out["preview_id"], "expires_at": out["expires_at"], "confirmation": out["confirmation"], "disclosure": out["disclosure"]}, nil
	}
	var receipt string
	err = c.tx.QueryRow(c.ctx, `SELECT receipt_ref::text FROM work_deliveries WHERE item_id=$1 AND id=$2`, i.ID, out["delivery_id"]).Scan(&receipt)
	if err != nil {
		return nil, err
	}
	return M{"delivery_id": out["delivery_id"], "version": out["version"], "receipt_ref": receipt}, nil
}

func requiredPrepareDelivery(c *command, i *item, draft M, p reviewPreview, closures reviewClosures, origin reviewOrigin) error {
	r := c.required
	gen, err := requiredGenerations(c)
	if err != nil {
		return err
	}
	r.generations = gen
	r.hardUntil = checkEarlier(p.expires, closures.until)
	r.materialUntil = origin.expires
	var d *partsDraft
	if assembly := obj(obj(draft, "extensions"), "assembly"); assembly != nil {
		d, err = partsOpenDraft(c, i)
		if err != nil {
			return err
		}
		if d == nil || d.id != str(assembly, "draft_id") || partsSubmission(c, i, d) == nil {
			return fail(409, "permission_changed")
		}
		r.materialUntil = checkEarlier(r.materialUntil, requiredMaterialLimit(d))
	}
	if err = requiredFiles(c, i, draft); err != nil {
		return err
	}
	if err = r.useProof(c, i); err != nil {
		return err
	}
	if !r.hardUntil.IsZero() && !c.now.Before(r.hardUntil) {
		return fail(410, "preview_expired")
	}
	if !requiredSourcesAccepted(d) {
		return fail(409, "source_unavailable")
	}
	if d != nil && (d.requiredBinding != r.binding || partsSubmission(c, i, d) == nil) {
		return fail(409, "permission_changed")
	}
	return nil
}

func requiredAttest(c *command, i *item, delivery string, version int64, manifest string) error {
	r := c.required
	if r.itemID != i.ID || r.action != "delivery.submit" || r.binding != r.seal(c, i) || manifest == "" ||
		str(r.projection, "version_alias") != requiredTag("v", version) {
		return fail(409, "proof_mismatch")
	}
	disclosed := c.now
	if err := r.check(c, i); err != nil {
		return err
	}
	_, err := c.tx.Exec(c.ctx, `INSERT INTO work_delivery_attestations
 (delivery_id,item_id,version,group_id,run_id,proof_ref,manifest_version,manifest_ref,scopes,projection,binding,proof_ended_at,disclosed_at)
 VALUES($1,$2,$3,$4,$5,$6,2,$7,$8,$9,$10,$11,$12)`, delivery, i.ID, version, r.group, r.run, r.ref, manifest, r.scopes, r.projection, r.binding, r.ended, disclosed)
	return err
}

func requiredAttestation(c *command, i *item, q *reviewRequest, lock bool) (*requiredContext, error) {
	r := &requiredContext{itemID: i.ID, frozen: true}
	query := `SELECT a.group_id::text,a.run_id::text,a.proof_ref::text,a.scopes,a.projection,a.binding,a.proof_ended_at
 FROM work_delivery_attestations a JOIN work_required_items m ON m.item_id=a.item_id AND m.group_id=a.group_id
 WHERE a.item_id=$1 AND a.delivery_id=$2 AND a.version=$3 AND a.manifest_version=2 AND a.manifest_ref=$4 AND a.cleared_at IS NULL`
	if lock {
		query += " FOR SHARE OF a,m"
	}
	err := c.tx.QueryRow(c.ctx, query, i.ID, q.delivery, q.version, q.manifestRef).Scan(&r.group, &r.run, &r.ref, &r.scopes, &r.projection, &r.binding, &r.ended)
	if requiredAbsent(err) {
		return nil, fail(503, "proof_unavailable")
	}
	if err != nil {
		return nil, err
	}
	if r.seal(c, i) != r.binding || str(r.projection, "version_alias") != requiredTag("v", q.version) {
		return nil, fail(409, "proof_mismatch")
	}
	return r, nil
}

func requiredDecision(c *command) (M, error) {
	i := c.loaded[c.itemID]
	q, err := c.reviewLookup(i, c.target, true)
	if err != nil {
		return nil, err
	}
	if !q.canDecide() || q.myTerm != c.termID {
		return nil, fail(404, "unavailable")
	}
	if i.State != "review" || q.status != "pending" || i.Frozen {
		return nil, fail(409, "review_closed")
	}
	r, err := requiredAttestation(c, i, q, true)
	if err != nil {
		return nil, err
	}
	if str(c.input, "proof_ref") != r.ref {
		return nil, fail(409, "proof_mismatch")
	}
	r.action = "review.decide"
	if c.kind == "required.vote" {
		r.action = "round.vote"
	}
	c.required = r
	input := M{"base": c.input["base"], "decision": c.input["decision"]}
	out, err := requiredOriginal(c, r.action, input, c.condition, reviewAnswer)
	if err != nil {
		return nil, err
	}
	if err = r.check(c, i); err != nil {
		return nil, err
	}
	_, err = c.tx.Exec(c.ctx, `INSERT INTO work_required_ballots
  (item_id,delivery_id,term_id,vote_id,decision_id,verified_at) VALUES($1,$2,$3,$4,$5,$6)`,
		i.ID, q.delivery, q.myTerm, out["vote_id"], out["decision_id"], c.now)
	if err != nil {
		return nil, err
	}
	if q.round != "" {
		return M{"recorded": true}, nil
	}
	var ref string
	err = c.tx.QueryRow(c.ctx, "SELECT decision_ref::text FROM work_decisions WHERE id=$1 AND item_id=$2 AND review_id=$3 AND actor_term=$4",
		out["decision_id"], i.ID, q.id, q.myTerm).Scan(&ref)
	if err != nil {
		return nil, err
	}
	return M{"decision_ref": ref, "outcome": out["outcome"]}, nil
}

func requiredFinal(c *command) error {
	r := c.required
	if r == nil {
		return nil
	}
	i := c.loaded[r.itemID]
	if i == nil {
		return fail(503, "required_unavailable")
	}
	if r.ref != "" {
		if err := r.check(c, i); err != nil {
			return err
		}
	} else if err := c.resample(); err != nil {
		return err
	}
	if !r.hardUntil.IsZero() && !c.now.Before(r.hardUntil) {
		return fail(410, "required_expired")
	}
	return nil
}
