package collaboration

import (
	"maps"
	"time"
)

func requiredDraftProof(c *command, i *item, d *partsDraft) (*requiredContext, int64, error) {
	return requiredDraftEvidence(c, i, d, true)
}

func requiredDraftEvidence(c *command, i *item, d *partsDraft, lock bool) (*requiredContext, int64, error) {
	r := &requiredContext{itemID: i.ID, frozen: true}
	var revision int64
	query := `SELECT group_id::text,run_id::text,proof_ref::text,scopes,projection,binding,submit_until,revision
 FROM work_protected_assemblies WHERE draft_id=$1 AND item_id=$2 AND lead_term=$3 AND content_rev=$4 AND original_version=$5 AND closed_at IS NULL`
	if lock {
		query += " FOR UPDATE"
	}
	err := c.tx.QueryRow(c.ctx, query,
		d.id, i.ID, d.lead, d.rev, d.version).Scan(&r.group, &r.run, &r.ref, &r.scopes, &r.projection, &r.binding, &r.expires, &revision)
	if requiredAbsent(err) {
		return nil, 0, fail(503, "proof_unavailable")
	}
	if err != nil {
		return nil, 0, err
	}
	if r.binding != r.seal(c, i) || str(r.projection, "version_alias") != requiredTag("v", d.target) {
		return nil, 0, fail(409, "proof_mismatch")
	}
	return r, revision, nil
}

func requiredDraftBinding(c *command, i *item, d *partsDraft) error {
	return requiredLoadBinding(c, i, d, true)
}

func requiredDraftBindingRead(c *command, i *item, d *partsDraft) error {
	return requiredLoadBinding(c, i, d, false)
}

func requiredLoadBinding(c *command, i *item, d *partsDraft, lock bool) error {
	group, err := requiredMarker(c, i.ID)
	if err != nil || group == "" {
		return err
	}
	r, _, err := requiredDraftEvidence(c, i, d, lock)
	if err != nil {
		return err
	}
	if r.group != group {
		return fail(503, "proof_unavailable")
	}
	if !lock {
		state, err := requiredProofState(c, r.ref, r.scopes, false)
		if err != nil {
			return err
		}
		if state == "invalid" {
			return fail(409, "proof_revoked")
		}
		if state != "ok" {
			return fail(503, "proof_unavailable")
		}
	}
	d.requiredBinding = r.binding
	return nil
}

func requiredMaterialLimit(d *partsDraft) time.Time {
	end := checkEarlier(d.expires, d.materialEnd)
	for _, choice := range d.choices {
		end = checkEarlier(end, partsTime(choice.source.bodyUntil))
		if k, ok := d.permissions[choice.seat.ID]; ok && k.active() {
			end = checkEarlier(end, k.Expires)
		}
	}
	return end
}

func requiredSourcesAccepted(d *partsDraft) bool {
	if d == nil {
		return true
	}
	for _, choice := range d.choices {
		if choice.source.status != "accepted" {
			return false
		}
	}
	return true
}

func requiredFreezeDraft(c *command, i *item, d *partsDraft) error {
	if err := requiredLegacyGuard(c, i, c.kind); err != nil {
		return err
	}
	r := c.required
	if r == nil {
		return nil
	}
	if err := c.reviewRoster(i); err != nil {
		return err
	}
	r.materialUntil = requiredMaterialLimit(d)
	if err := requiredFiles(c, i, d.body); err != nil {
		return err
	}
	if err := r.useProof(c, i); err != nil {
		return err
	}
	if !requiredSourcesAccepted(d) {
		return fail(409, "source_unavailable")
	}
	d.requiredBinding = r.binding
	return nil
}

func requiredAuthorCheck(c *command, i *item, d *partsDraft) error {
	if c.nextMode(requiredFeature) != "on" {
		return fail(409, "required_unavailable")
	}
	r, _, err := requiredDraftProof(c, i, d)
	if err != nil {
		return err
	}
	if d.requiredBinding != r.binding {
		return fail(409, "proof_mismatch")
	}
	return r.check(c, i)
}

func requiredRequests(d *partsDraft) ([]string, []M) {
	pending := make([]string, 0, len(d.choices))
	entries := make([]M, 0, len(d.choices))
	blocked := false
	for _, choice := range d.choices {
		part := choice.seat.ID
		if k, ok := d.permissions[part]; ok {
			row := k.row()
			row["part_id"] = part
			entries = append(entries, row)
			if !k.active() {
				blocked = true
			}
		} else {
			pending = append(pending, part)
		}
	}
	if blocked {
		pending = pending[:0]
	}
	return pending, entries
}

func (r *requiredContext) submitUntil() time.Time {
	until := checkEarlier(r.expires, r.materialUntil)
	if !r.ended.IsZero() {
		until = checkEarlier(until, r.ended.Add(day))
	}
	return until.UTC()
}

func requiredAssembly(c *command) (M, error) {
	i := c.loaded[c.itemID]
	group, err := requiredGroupForItem(c, i)
	if err != nil {
		return nil, err
	}
	ref := str(c.input, "proof_ref")
	if !isID(ref) {
		return nil, fail(422, "invalid_proof")
	}
	create, request := c.kind == "required.assembly", c.kind == "required.consent"
	r := &requiredContext{itemID: i.ID, group: group, ref: ref, action: "assembly.create"}
	c.required = r
	kind, condition := r.action, c.condition
	var d *partsDraft
	var prior *requiredContext
	if !create {
		d, err = partsOpenDraft(c, i)
		if err != nil {
			return nil, err
		}
		if d == nil || d.id != str(c.target, "draft_id") || d.lead != c.termID {
			return nil, fail(409, "draft_closed")
		}
		var revision int64
		prior, revision, err = requiredDraftProof(c, i, d)
		if err != nil {
			return nil, err
		}
		if err = c.match("A", revision); err != nil {
			return nil, err
		}
		kind = "assembly.edit"
		if request {
			kind = "assembly.request"
		}
		r.action = kind
		condition = requiredTag("A", d.version)
	}
	var out M
	var revision int64
	if request {
		pending, _ := requiredRequests(d)
		if len(pending) == 0 {
			return nil, fail(409, "permission_conflict")
		}
		if prior.ref != ref {
			return nil, fail(409, "proof_mismatch")
		}
		if err = c.reviewRoster(i); err != nil {
			return nil, err
		}
		r.materialUntil = requiredMaterialLimit(d)
		if err = requiredFiles(c, i, d.body); err != nil {
			return nil, err
		}
		if err = r.useProof(c, i); err != nil {
			return nil, err
		}
		if !requiredSourcesAccepted(d) || prior.binding != r.binding {
			return nil, fail(409, "proof_mismatch")
		}
		if err = requiredConsentTicket(c, i, d, prior, false); err != nil {
			return nil, err
		}
		input := M{"lead_term": d.lead, "content_rev": d.rev, "part_ids": pending}
		out, err = requiredOriginal(c, kind, input, condition, partsRequest)
	} else {
		wrapper := obj(c.input, "draft")
		if !exact(wrapper, "target_version", "draft", "selections") {
			return nil, fail(422, "invalid_assembly_draft")
		}
		input := maps.Clone(wrapper)
		input["lead_term"] = c.termID
		out, err = requiredOriginal(c, kind, input, condition, partsSave)
	}
	if err != nil {
		return nil, err
	}
	draftID := str(out, "draft_id")
	args := []any{draftID, i.ID, group, c.termID, num(out, "version"), num(out, "content_rev"), r.run, r.ref, r.scopes, r.projection, r.binding, r.submitUntil(), c.now}
	query := `UPDATE work_protected_assemblies SET run_id=$7,proof_ref=$8,scopes=$9,projection=$10,binding=$11,submit_until=$12,updated_at=$13
 WHERE draft_id=$1 AND item_id=$2 AND group_id=$3 AND lead_term=$4 AND original_version=$5 AND content_rev=$6 AND closed_at IS NULL RETURNING revision`
	if create {
		query = `INSERT INTO work_protected_assemblies(draft_id,item_id,group_id,lead_term,original_version,content_rev,revision,run_id,proof_ref,scopes,projection,binding,submit_until,updated_at)
   VALUES($1,$2,$3,$4,$5,$6,1,$7,$8,$9,$10,$11,$12,$13) RETURNING revision`
	}
	if err = c.tx.QueryRow(c.ctx, query, args...).Scan(&revision); err != nil {
		return nil, err
	}
	result := M{"revision": revision}
	if create {
		result["draft_id"] = draftID
	}
	return result, nil
}

func requiredDraftDeadline(c *command, d *partsDraft, r *requiredContext) error {
	err := c.tx.QueryRow(c.ctx, "SELECT ended_at FROM work_regression_runs WHERE id=$1 AND proof_ref=$2 AND group_id=$3",
		r.run, r.ref, r.group).Scan(&r.ended)
	if err != nil {
		return err
	}
	r.materialUntil = requiredMaterialLimit(d)
	return nil
}

func requiredAssemblyRead(c *command) (M, error) {
	if len(c.query) != 0 {
		return nil, fail(400, "invalid_query")
	}
	i, group, err := requiredForDraft(c)
	if err != nil {
		return nil, err
	}
	d, err := partsOpenDraft(c, i)
	if err != nil {
		return nil, err
	}
	if d == nil || d.id != str(c.target, "draft_id") || i.Frozen || c.feature("parts") == "disabled" {
		return nil, fail(404, "unavailable")
	}
	saved, rev, err := requiredDraftProof(c, i, d)
	if err != nil {
		return nil, err
	}
	if err = requiredDraftDeadline(c, d, saved); err != nil {
		return nil, err
	}
	requested, entries := requiredRequests(d)
	assembly := M{"target_version": d.target, "draft": d.body, "selections": d.selections()}
	until := saved.submitUntil()
	view := M{"item_id": i.ID, "draft_id": d.id, "A": requiredTag("A", rev), "J": c.revision(i), "content_rev": d.rev, "state": d.state,
		"assembly": assembly, "requested_parts": requested[:0], "inclusions": entries, "proof_ref": saved.ref, "projection": nil, "audience": c.audience(i),
		"display": c.display(i), "permitted": false, "draft": nil, "expires_at": d.expires.UTC(), "submit_until": until,
		"request_by": until.Add(-time.Hour), "applicable": false}
	current := &requiredContext{itemID: i.ID, group: group, ref: saved.ref, materialUntil: saved.materialUntil}
	if err = current.useProof(c, i); err != nil {
		if knownProblem(err) != nil || requiredAbsent(err) {
			return view, nil
		}
		return nil, err
	}
	if !requiredSourcesAccepted(d) || saved.binding != current.binding || !c.now.Before(until) {
		return view, nil
	}
	view["projection"], view["applicable"] = saved.projection, true
	if c.nextMode(requiredFeature) == "on" {
		muted, err := requiredMuted(c, d)
		if err != nil {
			return nil, err
		}
		if !muted {
			view["requested_parts"] = requested
		}
	}
	if submission := partsSubmission(c, i, d); submission != nil {
		draft, ex := maps.Clone(d.body), maps.Clone(obj(d.body, "extensions"))
		ex["assembly"] = submission
		draft["extensions"] = ex
		view["draft"], view["permitted"], view["state"] = draft, true, "ready"
	}
	return view, nil
}

func requiredInclusionRead(c *command) (M, error) {
	if len(c.query) != 0 {
		return nil, fail(400, "invalid_query")
	}
	if !c.eligible || c.feature("parts") == "disabled" {
		return nil, fail(404, "unavailable")
	}
	i, d, k, err := partsAuthorView(c)
	if err != nil {
		return nil, err
	}
	group, err := requiredMarker(c, i.ID)
	if err != nil {
		return nil, err
	}
	view := M{"required": group != "", "version": k.Version, "content_rev": k.Revision, "proof_ref": nil, "projection": nil, "submit_until": nil}
	mode := c.nextMode(requiredFeature)
	if group == "" || !k.active() || mode == "disabled" || mode != "on" && k.State == "proposed" {
		return view, nil
	}
	r, _, err := requiredDraftProof(c, i, d)
	if err != nil {
		return nil, err
	}
	if err = requiredDraftDeadline(c, d, r); err != nil {
		return nil, err
	}
	if err = r.check(c, i); err != nil {
		if knownProblem(err) != nil {
			return view, nil
		}
		return nil, err
	}
	view["proof_ref"], view["projection"], view["submit_until"] = r.ref, r.projection, r.submitUntil()
	return view, nil
}
