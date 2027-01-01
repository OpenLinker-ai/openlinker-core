package collaboration

import (
	"bytes"
	"crypto/hmac"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

type reviewClosures struct {
	offers  []any
	blocker M
	until   time.Time
}

func (c *command) reviewClosures(i *item) (reviewClosures, error) {
	out := reviewClosures{offers: []any{}}
	rows, err := c.tx.Query(c.ctx, `SELECT closure_ref,slot,version,expires_at
		FROM work_offers WHERE item_id=$1 AND closed_at IS NULL
		ORDER BY slot,closure_ref FOR UPDATE`, i.ID)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var ref, slot string
		var version int64
		var until time.Time
		if err = rows.Scan(&ref, &slot, &version, &until); err != nil {
			return out, err
		}
		if out.until.IsZero() || until.Before(out.until) {
			out.until = until
		}
		out.offers = append(out.offers, M{"closure_ref": ref, "slot": slot, "version": version})
	}
	if err = rows.Err(); err != nil {
		return out, err
	}
	var ref, state, owner, lead string
	var version int64
	err = c.tx.QueryRow(c.ctx, `SELECT id::text,state,version,owner_term::text,lead_term::text
		FROM work_blockers WHERE item_id=$1 AND state<>'closed' FOR UPDATE`, i.ID).
		Scan(&ref, &state, &version, &owner, &lead)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, nil
	}
	if err != nil {
		return out, err
	}
	if owner != i.seat("O").ID || lead != i.seat("L").ID {
		return out, fail(409, "role_conflict")
	}
	out.blocker = M{"id": ref, "state": state, "version": version}
	return out, nil
}

type reviewPreview struct {
	id, binding string
	expires     time.Time
}

func (c *command) reviewPreview(i *item, lead string) (reviewPreview, error) {
	if c.kind == "delivery.preview" {
		return reviewPreview{id: id()}, nil
	}
	p := reviewPreview{id: str(c.input, "preview_id")}
	var revision, epoch int64
	var used bool
	err := c.tx.QueryRow(c.ctx, `SELECT revision,mode_epoch,bindings,expires_at,used_at IS NOT NULL
		FROM work_previews WHERE id=$1 AND item_id=$2 AND lead_term=$3 FOR UPDATE`, p.id, i.ID, lead).
		Scan(&revision, &epoch, &p.binding, &p.expires, &used)
	if err != nil {
		return p, err
	}
	if used || revision != i.Revision || epoch != c.modeEpoch {
		return p, fail(409, "stale_revision")
	}
	return p, nil
}

func (c *command) reviewManifest(i *item, version int64, audience []any, body M) string {
	values := []any{i.ID, version, i.BriefRef, i.Brief, i.Mode, i.Policy, i.ReviewMode, audience,
		body["summary"], body["findings"], body["source_fact"], body["files"], body["contributions"]}
	if r := c.required; r != nil && r.ref != "" {
		return c.digest("delivery-manifest.v2", append(values, 2, r.ref, r.projection, r.binding))
	}
	return c.digest("delivery-manifest", values)
}

func (c *command) reviewConfirmation(i *item, closures reviewClosures, draft, extensions M, origin reviewOrigin) (M, M) {
	audience := c.audience(i)
	versions := make([]any, 0, len(i.Terms))
	for _, t := range i.Terms {
		versions = append(versions, []any{t.ID, t.DisplayVersion, t.DisplayName})
	}
	body := M{
		"brief": i.Brief, "policy": i.Policy, "display": c.display(i), "summary": draft["summary"],
		"findings": draft["findings"], "source_fact": origin.fact, "files": extensions["files"], "contributions": extensions["contributions"],
	}
	confirmation := M{
		"version": i.NextVersion, "brief_ref": i.BriefRef, "audience": audience,
		"manifest_ref":     c.reviewManifest(i, i.NextVersion, audience, body),
		"display_revision": c.digest("delivery-display", versions),
		"close_offers":     closures.offers, "close_blocker": closures.blocker,
		"dependencies_ref": c.digest("delivery-dependencies", []any{i.ID, i.NextVersion, origin.binding, draft["extensions"], extensions["dependencies"]}),
	}
	if r := c.required; r != nil {
		confirmation["manifest_version"] = 2
		confirmation["dependencies_ref"] = c.digest("delivery-dependencies.v2", []any{confirmation["dependencies_ref"], r.binding, r.generations, r.ended.UnixMicro(), r.expires.UnixMicro()})
		body["proof_ref"], body["projection"], body["submit_until"] = r.ref, r.projection, r.submitUntil()
	}
	return confirmation, body
}

func reviewPrepare(c *command) (M, error) {
	if err := reviewLeadGuard(c, nil); err != nil {
		return nil, err
	}
	i := c.loaded[c.itemID]
	if err := partsChildCheck(c, i); err != nil {
		return nil, err
	}
	if err := c.match("J", i.Revision); err != nil {
		return nil, err
	}
	if i.State != "working" {
		return nil, fail(409, "role_conflict")
	}
	if err := c.reviewRoster(i); err != nil {
		return nil, err
	}
	draft := obj(c.input, "draft")
	if !reviewDraftValid(i.Brief, draft) {
		return nil, fail(422, "invalid_delivery")
	}
	closures, err := c.reviewClosures(i)
	if err != nil {
		return nil, err
	}
	lead := c.termID
	p, err := c.reviewPreview(i, lead)
	if err != nil {
		return nil, err
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	extensions, err := c.deliveryHooks(i, draft, "")
	if err != nil {
		return nil, err
	}
	origin, err := c.reviewOrigin(str(draft, "source_ref"))
	if err != nil {
		return nil, err
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	if c.kind == "delivery.preview" && len(obj(draft, "extensions")) != 0 {
		extensions, err = c.deliveryHooks(i, draft, "")
		if err != nil {
			return nil, err
		}
	}
	if !closures.until.IsZero() && !c.now.Before(closures.until) {
		if err = c.normalize(i); err != nil {
			return nil, err
		}
		return nil, errNormalized
	}
	if !p.expires.IsZero() && !c.now.Before(p.expires) {
		return nil, fail(410, "preview_expired")
	}
	if origin.runID != "" && !c.now.Before(origin.expires) {
		return nil, fail(409, "source_unavailable")
	}
	if c.required != nil {
		if err = requiredPrepareDelivery(c, i, draft, p, closures, origin); err != nil {
			return nil, err
		}
	}
	confirmation, body := c.reviewConfirmation(i, closures, draft, extensions, origin)
	expected := M{"lead_term": lead, "draft": draft, "preview_id": p.id, "confirmation": confirmation}
	if len(canonical(expected)) > maxInput {
		return nil, fail(413, "too_large")
	}
	binding := c.digest("delivery-preview", []any{i.ID, c.actor, c.epoch, i.Revision, c.modeEpoch, c.incarnation, expected})
	if c.kind == "delivery.preview" {
		return c.saveReviewPreview(i, lead, p.id, binding, confirmation, body)
	}
	if !hmac.Equal([]byte(binding), []byte(p.binding)) || !bytes.Equal(canonical(confirmation), canonical(c.input["confirmation"])) {
		return nil, fail(409, "changed_audience")
	}
	tag, err := c.tx.Exec(c.ctx, `UPDATE work_previews SET used_at=$2
		WHERE id=$1 AND used_at IS NULL AND expires_at>$2`, p.id, c.now)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != 1 {
		return nil, fail(410, "preview_expired")
	}
	return c.submitReview(i, lead, draft, confirmation, body, origin)
}

func (c *command) saveReviewPreview(i *item, lead, preview, binding string, confirmation, body M) (M, error) {
	var count int
	var earliest *time.Time
	err := c.tx.QueryRow(c.ctx, `SELECT count(*),min(expires_at) FROM work_previews
		WHERE item_id=$1 AND lead_term=$2 AND used_at IS NULL AND expires_at>$3 AND revision=$4 AND mode_epoch=$5`,
		i.ID, lead, c.now, i.Revision, c.modeEpoch).Scan(&count, &earliest)
	if err != nil {
		return nil, err
	}
	if count >= 5 {
		return nil, retryAfter(int((earliest.Sub(c.now) + time.Second - 1) / time.Second))
	}
	expires := c.now.Add(10 * time.Minute)
	if r := c.required; r != nil {
		expires = partsEarlier(partsEarlier(expires, r.submitUntil()), r.hardUntil)
		r.hardUntil = expires
	}
	_, err = c.tx.Exec(c.ctx, `INSERT INTO work_previews
		(id,item_id,lead_term,revision,mode_epoch,bindings,expires_at,created_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8)`,
		preview, i.ID, lead, i.Revision, c.modeEpoch, binding, expires, c.now)
	if err != nil {
		return nil, err
	}
	c.once("confirmation", "disclosure")
	return M{"preview_id": preview, "version": i.NextVersion, "expires_at": expires, "confirmation": confirmation, "disclosure": body}, nil
}

func (c *command) submitReview(i *item, lead string, draft, confirmation, body M, origin reviewOrigin) (M, error) {
	delivery, request, version := id(), id(), i.NextVersion
	_, err := c.tx.Exec(c.ctx, `INSERT INTO work_deliveries
		(id,item_id,version,lead_term,brief_ref,summary,findings,manifest_ref,receipt_ref,source_fact,files,contributions,created_at)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`,
		delivery, i.ID, version, lead, i.BriefRef, body["summary"], body["findings"], confirmation["manifest_ref"], id(),
		body["source_fact"], body["files"], body["contributions"], c.now)
	if err != nil {
		return nil, err
	}
	if c.required != nil {
		if err = requiredAttest(c, i, delivery, version, str(confirmation, "manifest_ref")); err != nil {
			return nil, err
		}
	}
	for _, t := range i.Terms {
		if _, err = c.tx.Exec(c.ctx, `INSERT INTO work_recipients(item_id,delivery_id,term_id,slot,person_ref)
			VALUES($1,$2,$3,$4,$5)`, i.ID, delivery, t.ID, t.Slot, t.PersonRef); err != nil {
			return nil, err
		}
	}
	if origin.runID != "" {
		if _, err = c.tx.Exec(c.ctx, `INSERT INTO work_sources(delivery_id,item_id,run_id)
			VALUES($1,$2,$3)`, delivery, i.ID, origin.runID); err != nil {
			return nil, err
		}
	}
	var reviewer any
	if i.ReviewMode == "single" {
		reviewer = i.seat("R1").ID
	}
	if _, err = c.tx.Exec(c.ctx, `INSERT INTO work_reviews
		(id,item_id,delivery_id,lead_term,reviewer_term,review_mode,status,created_at)
		VALUES($1,$2,$3,$4,$5,$6,'pending',$7)`, request, i.ID, delivery, lead, reviewer, i.ReviewMode, c.now); err != nil {
		return nil, err
	}
	result := M{"item_id": i.ID, "delivery_id": delivery, "version": version}
	if i.ReviewMode == "unanimous" {
		round, err := c.createReviewRound(i, request, delivery)
		if err != nil {
			return nil, err
		}
		result["round_id"] = round
	} else {
		result["review_id"] = request
	}
	if _, err = c.deliveryHooks(i, draft, delivery); err != nil {
		return nil, err
	}
	if err = c.closeOffers(i, "item_closed"); err != nil {
		return nil, err
	}
	if err = c.closeBlockers(i, "submitted"); err != nil {
		return nil, err
	}
	tag, err := c.tx.Exec(c.ctx, `UPDATE work_items SET state='review',next_version=next_version+1
		WHERE id=$1 AND state='working' AND next_version=$2`, i.ID, version)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != 1 {
		return nil, fail(409, "stale_revision")
	}
	i.State = "review"
	i.NextVersion++
	if err = c.bump(i); err != nil {
		return nil, err
	}
	c.deliveryExtraBytes = deliveryExtraBytes(draft, body)
	result["revision"] = c.revision(i)
	return result, nil
}

func (c *command) reviewSetRef(i *item, round, delivery string) string {
	seats := make([]any, 0, len(i.Terms))
	for _, t := range i.Terms {
		seats = append(seats, []any{t.Slot, t.ID, t.UserID, t.Epoch, t.PersonRef})
	}
	return c.digest("review-set", []any{round, delivery, i.ID, i.Mode, i.Policy, seats})
}

func (c *command) createReviewRound(i *item, request, delivery string) (string, error) {
	round := id()
	_, err := c.tx.Exec(c.ctx, `INSERT INTO review_rounds(id,item_id,review_id,round_ref,set_ref)
		VALUES($1,$2,$3,$4,$5)`, round, i.ID, request, id(), c.reviewSetRef(i, round, delivery))
	if err != nil {
		return "", err
	}
	for _, slot := range i.slots()[1:] {
		r := i.seat(slot)
		if _, err = c.tx.Exec(c.ctx, `INSERT INTO round_members(round_id,slot,term_id,user_id,epoch)
			VALUES($1,$2,$3,$4,$5)`, round, slot, r.ID, r.UserID, r.Epoch); err != nil {
			return "", err
		}
	}
	return round, nil
}
