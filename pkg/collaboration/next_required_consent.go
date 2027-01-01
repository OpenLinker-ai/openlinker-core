package collaboration

func requiredConsentAdmission(c *command) error {
	i, _, err := requiredForDraft(c)
	if err != nil {
		return err
	}
	d, err := partsOpenDraft(c, i)
	if err != nil {
		return err
	}
	if d == nil || d.lead != c.termID || d.id != str(c.target, "draft_id") {
		return fail(409, "draft_closed")
	}
	saved, revision, err := requiredDraftProof(c, i, d)
	if err != nil {
		return err
	}
	if err = c.match("A", revision); err != nil {
		return err
	}
	if saved.ref != str(c.input, "proof_ref") || saved.binding != d.requiredBinding {
		return fail(409, "proof_mismatch")
	}
	if err = c.reviewRoster(i); err != nil {
		return err
	}
	return requiredConsentTicket(c, i, d, saved, true)
}

func requiredMuted(c *command, d *partsDraft) (bool, error) {
	var muted bool
	err := c.tx.QueryRow(c.ctx, `SELECT EXISTS(
  SELECT 1 FROM inclusions k JOIN assembly_selections s ON s.draft_id=k.draft_id
  JOIN part_candidates p ON p.child_id=s.child_id AND p.delivery_id=s.delivery_id
  JOIN work_terms t ON t.item_id=p.child_id AND t.id=p.author_term
  WHERE k.draft_id=$1 AND k.muted AND k.author_id=t.user_id AND k.author_epoch=p.author_epoch
 )`, d.id).Scan(&muted)
	return muted, err
}

func requiredConsentTicket(c *command, i *item, d *partsDraft, r *requiredContext, issue bool) error {
	pending, current := requiredRequests(d)
	if len(pending) == 0 || !requiredSourcesAccepted(d) {
		return fail(409, "permission_conflict")
	}
	muted, err := requiredMuted(c, d)
	if err != nil {
		return err
	}
	if muted {
		return fail(409, "permission_unavailable")
	}
	evidence := make([]any, 0, len(d.choices))
	for _, row := range d.choices {
		evidence = append(evidence, []any{row.seat.ID, row.seat.Generation, row.source.id, row.source.ref, row.source.authorTerm, row.source.epoch})
	}
	seal := c.digest("required.consent.v1", []any{c.opRef, c.actor, c.epoch, c.condition, i.ID, d.lead, d.id, d.version, d.rev, d.content, d.recipients, r.binding, pending, current, evidence})
	gen := c.nextState.versions[requiredFeature]
	if err = c.resample(); err != nil {
		return err
	}
	if issue {
		until := checkEarlier(c.now.Add(day), requiredMaterialLimit(d))
		if !c.now.Before(until) {
			return fail(410, "draft_expired")
		}
		_, err = c.tx.Exec(c.ctx, `INSERT INTO work_next_previews(preview_ref,purpose,user_id,epoch,feature,generation,binding,created_at,expires_at)
   VALUES($1,'required.consent',$2,$3,'required_checks',$4,$5,$6,$7)`, c.opRef, c.actor, c.epoch, gen, seal, c.now, until)
		return err
	}
	tag, err := c.tx.Exec(c.ctx, `UPDATE work_next_previews SET consumed_at=$6
 WHERE preview_ref=$1 AND purpose='required.consent' AND user_id=$2 AND epoch=$3 AND feature='required_checks'
 AND generation=$4 AND binding=$5 AND created_at<=$6 AND expires_at>$6 AND consumed_at IS NULL`, c.opRef, c.actor, c.epoch, gen, seal, c.now)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fail(409, "permission_changed")
	}
	return nil
}
