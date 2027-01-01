package collaboration

import (
	"maps"
	"time"
)

func requiredPublication(c *command, i *item, pub, coord M) error {
	if i.State != "draft" || i.PublishedAt != nil || i.Frozen || i.ClosedAt != nil {
		return fail(409, "published")
	}
	if !c.enabled(actions["item.publish"]) || str(pub, "owner_term") != c.termID {
		return fail(409, "role_conflict")
	}
	if err := c.match("J", i.Revision); err != nil {
		return err
	}
	var restricted bool
	err := c.tx.QueryRow(c.ctx, `SELECT EXISTS(SELECT 1 FROM part_children WHERE child_id=$1)
 OR EXISTS(SELECT 1 FROM work_plan_occurrences WHERE item_id=$1)
 OR EXISTS(SELECT 1 FROM work_check_groups WHERE item_id=$1 AND required)`, i.ID).Scan(&restricted)
	if err != nil {
		return err
	}
	if restricted {
		return fail(409, "required_restricted")
	}
	shadow, copyItem := *c, *i
	if _, flow := obj(pub, "extensions")["flow"]; flow {
		return fail(409, "required_restricted")
	}
	shadow.input = pub
	if _, err = publication(&copyItem, &shadow); err != nil {
		return err
	}
	parts := list(copyItem.Extensions, "parts")
	if _, provided := copyItem.Extensions["parts"]; provided {
		if c.feature("parts") != "on" {
			return fail(409, "parts_disabled")
		}
		if parts == nil || len(parts) > 10 {
			return fail(422, "invalid_part")
		}
		for _, entry := range parts {
			part, _ := entry.(M)
			ids, ok := partsStrings(list(part, "criterion_ids"))
			if !ok || !exact(part, "criterion_ids", "requirement") || !partsOrderedCriteria(partsCriteria(i.Brief), ids) || !validText(str(part, "requirement"), 1000) {
				return fail(422, "invalid_part")
			}
		}
	}
	if num(coord, "source_count") < int64(len(parts)) || num(coord, "source_count") > 10 || coord["planning_ref"] != nil {
		return fail(422, "invalid_coordination")
	}
	return nil
}

func requiredPublish(c *command) (M, error) {
	i := c.loaded[c.itemID]
	pub, coord := obj(c.input, "publication"), obj(c.input, "coordination")
	if err := requiredPublication(c, i, pub, coord); err != nil {
		return nil, err
	}
	gen, err := requiredGenerations(c)
	if err != nil {
		return nil, err
	}
	in := c.input
	preview := str(in, "preview_ref")
	var saved string
	var expires time.Time
	if c.kind == "required.publish" {
		if !isID(preview) {
			return nil, fail(422, "invalid_preview")
		}
		var consumed bool
		err = c.tx.QueryRow(c.ctx, `SELECT settings,binding,expires_at,used_at IS NOT NULL FROM work_required_previews
   WHERE preview_ref=$1 AND item_id=$2 AND owner_term=$3 AND actor=$4 AND epoch=$5 AND revision=$6 AND generations=$7 FOR UPDATE`,
			preview, i.ID, c.termID, c.actor, c.epoch, i.Revision, gen).Scan(&in, &saved, &expires, &consumed)
		if err != nil {
			return nil, err
		}
		if consumed {
			return nil, fail(409, "preview_used")
		}
		in["publication"], in["coordination"] = pub, coord
	}
	policy, err := nextCheckPolicy(c, i, in, str(pub, "mode") == "self")
	if err != nil {
		return nil, err
	}
	fingerprint, limit := str(policy, "fingerprint"), requiredTime(policy, "expires_at")
	if fingerprint == "" || limit.IsZero() {
		return nil, fail(503, "required_unavailable")
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	binding := c.digest("required.policy.v1", []any{c.actor, c.epoch, i.ID, i.Revision, c.termID, gen, in, fingerprint})
	if c.kind == "required.policy" {
		var count int
		if err = c.tx.QueryRow(c.ctx, `SELECT count(*) FROM work_required_previews WHERE item_id=$1 AND actor=$2 AND epoch=$3 AND revision=$4 AND used_at IS NULL AND expires_at>$5`,
			i.ID, c.actor, c.epoch, i.Revision, c.now).Scan(&count); err != nil {
			return nil, err
		}
		if count >= 5 {
			return nil, retryAfter(60)
		}
		settings := maps.Clone(in)
		delete(settings, "publication")
		delete(settings, "coordination")
		preview = id()
		expires = partsEarlier(c.now.Add(10*time.Minute), limit)
		if !c.now.Before(expires) {
			return nil, fail(410, "preview_expired")
		}
		_, err = c.tx.Exec(c.ctx, `INSERT INTO work_required_previews(preview_ref,item_id,owner_term,actor,epoch,revision,generations,binding,settings,created_at,expires_at)
   VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`, preview, i.ID, c.termID, c.actor, c.epoch, i.Revision, gen, binding, settings, c.now, expires)
		if err != nil {
			return nil, err
		}
		c.required = &requiredContext{itemID: i.ID, hardUntil: expires}
		c.once("display")
		return M{"preview_ref": preview, "expires_at": expires.UTC(), "display": policy["display"]}, nil
	}
	if saved != binding {
		return nil, fail(409, "policy_changed")
	}
	expires = partsEarlier(expires, limit)
	if !c.now.Before(expires) {
		return nil, fail(410, "preview_expired")
	}
	c.required = &requiredContext{itemID: i.ID, action: "item.publish", hardUntil: expires}
	result, err := requiredOriginal(c, "item.publish", pub, c.condition, publishItem)
	if err != nil {
		return nil, err
	}
	group, err := nextCreateRequired(c, i, in, fingerprint)
	if err != nil {
		return nil, err
	}
	if !isID(group) {
		return nil, fail(503, "required_unavailable")
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	if !c.now.Before(expires) {
		return nil, fail(410, "preview_expired")
	}
	tag, err := c.tx.Exec(c.ctx, `INSERT INTO work_required_items(item_id,group_id,owner_term,policy_binding,published_at)
  SELECT $1,$2,$3,$4,$5 WHERE EXISTS(SELECT 1 FROM work_check_groups WHERE id=$2 AND item_id=$1 AND required AND ended_at IS NULL)`, i.ID, group, c.termID, binding, i.PublishedAt)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != 1 {
		return nil, fail(409, "required_mismatch")
	}
	tag, err = c.tx.Exec(c.ctx, "UPDATE work_required_previews SET used_at=$2 WHERE preview_ref=$1 AND used_at IS NULL AND expires_at>$2", preview, c.now)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != 1 {
		return nil, fail(410, "preview_expired")
	}
	return M{"item_id": i.ID, "revision": result["revision"], "group_id": group}, nil
}

func requiredTime(in M, key string) time.Time {
	t, _ := in[key].(time.Time)
	return t.UTC()
}

func requiredOfferRead(c *command) (M, error) {
	if !c.eligible {
		return nil, fail(404, "unavailable")
	}
	if len(c.query) != 0 {
		return nil, fail(400, "invalid_query")
	}
	i, o, err := c.getOffer(str(c.target, "offer_id"))
	if err != nil {
		return nil, err
	}
	if o.Applicant != c.actor || o.Epoch != c.epoch || o.Slot != "L" || o.Stage != "verified" || o.ClosedAt != nil {
		return nil, fail(404, "unavailable")
	}
	if err = c.checkOffer(i, o); err != nil {
		return nil, err
	}
	group, err := requiredMarker(c, i.ID)
	if err != nil {
		return nil, err
	}
	out := M{"F": requiredTag("F", o.Version), "required": group != "", "requirements": nil}
	if group != "" && c.nextMode(requiredFeature) == "on" {
		out["requirements"], err = nextRequiredSummary(c, group)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func requiredEligibility(c *command) (M, error) {
	candidate := c.kind == "required.eligibility" || c.kind == "required.take"
	checking := c.kind == "required.eligibility" || c.kind == "required.recheck"
	i := c.loaded[c.itemID]
	group, err := requiredGroupForItem(c, i)
	if err != nil {
		return nil, err
	}
	var offerID, lead, expected string
	var rev int64
	var limit time.Time
	if candidate {
		_, o, e := c.getOffer(str(c.target, "offer_id"))
		if e != nil {
			return nil, e
		}
		if err = c.match("F", o.Version); err != nil {
			return nil, err
		}
		offerID, rev, limit = o.ID, o.Version, o.ExpiresAt
	} else {
		if i.Frozen || !i.inProgress() {
			return nil, fail(409, "role_conflict")
		}
		itemID, x, e := nextRequiredGroupItem(c, group)
		if e != nil {
			return nil, e
		}
		if itemID != i.ID {
			return nil, fail(404, "unavailable")
		}
		if err = c.match("X", x); err != nil {
			return nil, err
		}
		lead, rev = c.termID, x
	}
	gen, err := requiredGenerations(c)
	if err != nil {
		return nil, err
	}
	ref, conn := str(c.input, "eligibility_ref"), str(c.input, "connection_ref")
	if !checking {
		if !isID(ref) {
			return nil, fail(422, "invalid_eligibility")
		}
		var used bool
		var expires time.Time
		var chosen string
		err = c.tx.QueryRow(c.ctx, `SELECT connection_ref::text,binding,expires_at,used_at IS NOT NULL FROM work_required_eligibilities
   WHERE eligibility_ref=$1 AND item_id=$2 AND group_id=$3 AND actor=$4 AND epoch=$5 AND revision=$6 AND generations=$7
    AND offer_id IS NOT DISTINCT FROM $8::uuid AND lead_term IS NOT DISTINCT FROM $9::uuid FOR UPDATE`,
			ref, i.ID, group, c.actor, c.epoch, rev, gen, nullableID(offerID), nullableID(lead)).Scan(&chosen, &expected, &expires, &used)
		if err != nil {
			return nil, err
		}
		if used || !candidate && conn != chosen {
			return nil, fail(409, "eligibility_changed")
		}
		conn = chosen
		limit = checkEarlier(limit, expires)
	}
	if !isID(conn) {
		return nil, fail(422, "invalid_connection")
	}
	verified, err := nextCheckEligibility(c, group, conn)
	if err != nil {
		return nil, err
	}
	fingerprint, until := str(verified, "fingerprint"), requiredTime(verified, "expires_at")
	if fingerprint == "" || until.IsZero() {
		return nil, fail(503, "required_unavailable")
	}
	limit = checkEarlier(limit, until)
	if err = c.resample(); err != nil {
		return nil, err
	}
	if !c.now.Before(limit) {
		return nil, fail(410, "eligibility_expired")
	}
	binding := c.digest("required.eligibility.v1", []any{group, c.actor, c.epoch, rev, offerID, lead, gen, conn, fingerprint})
	if checking {
		var count int
		if err = c.tx.QueryRow(c.ctx, `SELECT count(*) FROM work_required_eligibilities WHERE item_id=$1 AND actor=$2 AND epoch=$3 AND expires_at>$4 AND used_at IS NULL`, i.ID, c.actor, c.epoch, c.now).Scan(&count); err != nil {
			return nil, err
		}
		if count >= 5 {
			return nil, retryAfter(30)
		}
		ref = id()
		expires := partsEarlier(c.now.Add(5*time.Minute), limit)
		_, err = c.tx.Exec(c.ctx, `INSERT INTO work_required_eligibilities
  (eligibility_ref,item_id,group_id,offer_id,lead_term,actor,epoch,revision,generations,connection_ref,binding,created_at,expires_at)
  VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`, ref, i.ID, group, nullableID(offerID), nullableID(lead), c.actor, c.epoch, rev, gen, conn, binding, c.now, expires)
		if err != nil {
			return nil, err
		}
		c.required = &requiredContext{itemID: i.ID, group: group, hardUntil: expires}
		return M{"eligibility_ref": ref, "expires_at": expires.UTC()}, nil
	}
	if binding != expected {
		return nil, fail(409, "eligibility_changed")
	}
	var accepted string
	var result M
	c.required = &requiredContext{itemID: i.ID, group: group, hardUntil: limit}
	if candidate {
		c.required.action = "offer.accept"
		out, e := requiredOriginal(c, "offer.accept", obj(c.input, "acceptance"), c.condition, updateOffer)
		if e != nil {
			return nil, e
		}
		accepted = str(out, "term_id")
		result = M{"item_id": i.ID, "term_id": accepted}
	} else {
		revision, e := nextBindRequired(c, i, group, conn, fingerprint)
		if e != nil {
			return nil, e
		}
		result = M{"revision": revision}
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	if !c.now.Before(limit) {
		return nil, fail(410, "eligibility_expired")
	}
	tag, err := c.tx.Exec(c.ctx, `UPDATE work_required_eligibilities SET used_at=$2,accepted_term=$3 WHERE eligibility_ref=$1 AND expires_at>$2 AND used_at IS NULL`,
		ref, c.now, nullableID(accepted))
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != 1 {
		return nil, fail(410, "eligibility_expired")
	}
	return result, nil
}
