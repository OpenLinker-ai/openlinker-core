package collaboration

import (
	"bytes"
	"maps"

	"github.com/jackc/pgx/v5"
)

func partsAuthorKey(c *command, itemID, actor string) string {
	return c.digest("parts.author", []string{itemID, actor})
}

func partsContributions(c *command, i *item, d *partsDraft) []any {
	out := make([]any, 0, len(d.choices))
	for _, choice := range d.choices {
		segments := make([]any, len(choice.segments))
		for n, raw := range choice.segments {
			segment := raw.(M)
			segments[n] = M{"text": segment["text"]}
		}
		out = append(out, M{"criterion_ids": choice.seat.Criteria, "purpose": choice.raw["purpose"], "segments": segments,
			"author_ref": c.digest("parts.contributor", []any{i.ID, d.id, d.target, choice.source.authorID})})
	}
	return out
}

func partsSubmission(c *command, i *item, d *partsDraft) M {
	if d == nil || d.state != "collecting" || len(d.choices) == 0 || len(d.permissions) != len(d.choices) ||
		i.NextVersion != d.target || !i.reviewersReady() || c.mode != "on" || c.feature("parts") == "disabled" {
		return nil
	}
	refs := make([]any, 0, len(d.choices))
	witness := make([]any, 0, len(d.choices))
	for n := range d.choices {
		choice := &d.choices[n]
		k := d.permissions[choice.seat.ID]
		if choice.source.status != "accepted" || k.State != "agreed" || !k.valid(c, d, choice) || !c.now.Before(d.cutoff(choice)) {
			return nil
		}
		refs = append(refs, M{"id": k.ID, "version": k.Version})
		witness = append(witness, []any{choice.seat.ID, k.Disclosure, k.Expires.UnixMicro()})
	}
	return M{"draft_id": d.id, "content_rev": d.rev, "target_version": d.target, "inclusion_refs": refs,
		"dependencies_ref": c.digest("parts.submission", []any{d.content, d.recipients, d.expires.UnixMicro(), refs, witness})}
}

func partsDelivery(c *command, i *item, draft M, deliveryID string) (M, error) {
	extensions := obj(draft, "extensions")
	assembly, provided := extensions["assembly"]
	required := len(list(i.Extensions, "parts"))
	installed, err := partsInstalled(c)
	if err != nil {
		return nil, err
	}
	if !installed {
		if provided || required > 0 {
			return nil, fail(409, "parts_disabled")
		}
		return nil, nil
	}
	child, err := partsChildState(c, i)
	if err != nil {
		return nil, err
	}
	if child != nil {
		return partsChildDelivery(c, i, draft, deliveryID, child)
	}
	var count int
	var active bool
	if err = c.tx.QueryRow(c.ctx, `SELECT (SELECT count(*) FROM work_parts WHERE item_id=$1 AND required),
		EXISTS (SELECT 1 FROM assembly_drafts WHERE item_id=$1 AND closed_at IS NULL)`, i.ID).Scan(&count, &active); err != nil {
		return nil, err
	}
	if !provided && !active && required == 0 && count == 0 {
		return nil, nil
	}
	if c.mode != "on" || c.feature("parts") == "disabled" || count != required {
		return nil, fail(409, "parts_disabled")
	}
	if c.mine(i, "L") == nil {
		return nil, fail(404, "unavailable")
	}
	if err = c.reviewRoster(i); err != nil {
		return nil, err
	}
	d, err := partsLoadDraft(c, i, deliveryID)
	if err != nil {
		return nil, err
	}
	if !provided && count == 0 && d == nil {
		return nil, nil
	}
	if d == nil || !provided {
		return nil, fail(409, "assembly_required")
	}
	body := maps.Clone(draft)
	plain := maps.Clone(extensions)
	delete(plain, "assembly")
	body["extensions"] = plain
	if !bytes.Equal(canonical(body), canonical(d.body)) {
		return nil, fail(409, "assembly_changed")
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	submission := partsSubmission(c, i, d)
	if submission == nil || !bytes.Equal(canonical(submission), canonical(assembly)) {
		return nil, fail(409, "permission_changed")
	}
	contributions := partsContributions(c, i, d)
	if deliveryID != "" {
		var actual []any
		if err = c.tx.QueryRow(c.ctx, `SELECT contributions FROM work_deliveries
			WHERE item_id=$1 AND id=$2 AND lead_term=$3 AND version=$4`, i.ID, deliveryID, d.lead, d.target).Scan(&actual); err != nil {
			return nil, err
		}
		if !bytes.Equal(canonical(contributions), canonical(actual)) {
			return nil, fail(409, "assembly_changed")
		}
		for n, choice := range d.choices {
			if _, err = c.tx.Exec(c.ctx, `INSERT INTO part_delivery_authors
				(item_id,delivery_id,part_id,ordinal,author_key) VALUES($1,$2,$3,$4,$5)`,
				i.ID, deliveryID, choice.seat.ID, n+1, partsAuthorKey(c, i.ID, choice.source.authorID)); err != nil {
				return nil, err
			}
		}
		if err = c.resample(); err != nil {
			return nil, err
		}
		if partsSubmission(c, i, d) == nil {
			return nil, fail(409, "permission_expired")
		}
		if err = partsSeal(c, d.id, "consumed", c.now); err != nil {
			return nil, err
		}
	}
	return M{"dependencies": submission["dependencies_ref"], "contributions": contributions}, nil
}

func partsDecision(c *command, i *item, deliveryID string) error {
	var contributions []any
	if err := c.tx.QueryRow(c.ctx, `SELECT contributions FROM work_deliveries WHERE id=$1 AND item_id=$2`, deliveryID, i.ID).Scan(&contributions); err != nil {
		return err
	}
	required := len(list(i.Extensions, "parts"))
	installed, err := partsInstalled(c)
	if err != nil {
		return err
	}
	if !installed {
		if len(contributions)+required > 0 {
			return fail(409, "parts_disabled")
		}
		return nil
	}
	child, err := partsChildState(c, i)
	if err != nil {
		return err
	}
	if child != nil {
		if c.feature("parts") == "disabled" {
			return fail(409, "parts_disabled")
		}
		r := i.seat("R1")
		if r == nil || r.UserID != i.OwnerID || i.ReviewerCount != 1 || i.ReviewMode != "single" ||
			i.Mode != "request" || i.Policy != "assignable" || len(contributions)+required > 0 {
			return fail(409, "role_conflict")
		}
		return nil
	}
	rows, err := c.tx.Query(c.ctx, `SELECT a.author_key,p.required,p.criterion_ids FROM part_delivery_authors a
		JOIN work_parts p ON p.id=a.part_id AND p.item_id=a.item_id
		WHERE a.item_id=$1 AND a.delivery_id=$2 ORDER BY a.ordinal`, i.ID, deliveryID)
	if err != nil {
		return err
	}
	type proof struct {
		Key      string
		Required bool
		Criteria []string
	}
	proofs, err := pgx.CollectRows(rows, pgx.RowToStructByPos[proof])
	if err != nil {
		return err
	}
	if len(proofs)+len(contributions)+required == 0 {
		return nil
	}
	if c.feature("parts") == "disabled" || len(proofs) != len(contributions) {
		return fail(409, "parts_disabled")
	}
	for n, p := range proofs {
		if p.Required {
			required--
		}
		entry, _ := contributions[n].(M)
		if len(list(entry, "segments")) == 0 || !bytes.Equal(canonical(p.Criteria), canonical(entry["criterion_ids"])) {
			return fail(409, "missing_part")
		}
		for _, slot := range i.slots()[1:] {
			reviewer := i.seat(slot)
			if reviewer == nil || partsAuthorKey(c, i.ID, reviewer.UserID) == p.Key {
				return fail(409, "role_conflict")
			}
		}
	}
	if required != 0 {
		return fail(409, "missing_part")
	}
	return nil
}
