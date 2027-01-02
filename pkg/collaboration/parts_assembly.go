package collaboration

import (
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
)

type partsSelection struct {
	seat     partsSeat
	source   *partsCandidate
	raw      M
	segments []any
}

type partsDraft struct {
	id, lead, state, content, recipients string
	requiredBinding                      string
	version, rev, target                 int64
	created, expires, materialEnd        time.Time
	body                                 M
	choices                              []partsSelection
	permissions                          map[string]partsPermission
}

func partsTime(t *time.Time) time.Time {
	if t != nil {
		return *t
	}
	return time.Time{}
}

func (d *partsDraft) result() M {
	return M{"draft_id": d.id, "version": d.version, "content_rev": d.rev, "state": d.state}
}

func (d *partsDraft) selection(partID string) *partsSelection {
	for n := range d.choices {
		if d.choices[n].seat.ID == partID {
			return &d.choices[n]
		}
	}
	return nil
}

func (d *partsDraft) selections() []any {
	rows := make([]any, len(d.choices))
	for n, choice := range d.choices {
		rows[n] = choice.raw
	}
	return rows
}

func partsSelections(c *command, i *item, raw []any) ([]partsSelection, error) {
	return partsSelectionsFor(c, i, raw, partsSeats)
}

func partsSelectionsFor(c *command, i *item, raw []any, readSeats func(*command, string) ([]partsSeat, error)) ([]partsSelection, error) {
	if len(raw) == 0 || len(raw) > 10 {
		return nil, fail(422, "invalid_selections")
	}
	seats, err := readSeats(c, i.ID)
	if err != nil {
		return nil, err
	}
	available := map[string]partsSeat{}
	for _, seat := range seats {
		available[seat.ID] = seat
	}
	lead := i.seat("L")
	out := make([]partsSelection, 0, len(raw))
	for _, entry := range raw {
		row, _ := entry.(M)
		if !exact(row, "part_id", "generation", "delivery_id", "purpose", "ranges") || !validText(str(row, "purpose"), 1000) ||
			!isID(str(row, "part_id")) || !isID(str(row, "delivery_id")) || num(row, "generation") < 1 {
			return nil, fail(422, "invalid_selections")
		}
		seat, ok := available[str(row, "part_id")]
		if !ok || seat.ChildID == "" || seat.Generation != num(row, "generation") || lead == nil || seat.Coordinator != lead.ID {
			return nil, fail(409, "part_detached")
		}
		delete(available, seat.ID)
		src, err := partsSource(c, seat.ChildID)
		if err != nil {
			return nil, err
		}
		if src == nil || src.id != str(row, "delivery_id") {
			return nil, fail(409, "source_unavailable")
		}
		for _, slot := range i.slots()[1:] {
			if t := i.seat(slot); t != nil && t.UserID == src.authorID {
				return nil, fail(409, "role_conflict")
			}
		}
		ranges, err := partsParseRanges(row["ranges"])
		if err != nil || len(ranges) == 0 {
			return nil, fail(422, "invalid_ranges")
		}
		segments, err := partsSegments(src.fields, ranges, src.ranges)
		if err != nil {
			return nil, err
		}
		out = append(out, partsSelection{seat, src, row, segments})
	}
	for _, seat := range available {
		if seat.Required {
			return nil, fail(409, "missing_part")
		}
	}
	return out, nil
}

func partsStoredSelections(c *command, draftID string) ([]any, error) {
	rows, err := c.tx.Query(c.ctx, `SELECT part_id::text,generation,delivery_id::text,purpose,ranges
		FROM assembly_selections WHERE draft_id=$1 ORDER BY ordinal`, draftID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (any, error) {
		var partID, deliveryID, purpose string
		var ranges []any
		var generation int64
		if err := row.Scan(&partID, &generation, &deliveryID, &purpose, &ranges); err != nil {
			return nil, err
		}
		return M{"part_id": partID, "generation": generation, "delivery_id": deliveryID, "purpose": purpose, "ranges": ranges}, nil
	})
}

func partsStoreSelections(c *command, i *item, d *partsDraft) error {
	for n, choice := range d.choices {
		if _, err := c.tx.Exec(c.ctx, `INSERT INTO assembly_selections
			(item_id,draft_id,part_id,generation,child_id,delivery_id,ordinal,purpose,ranges)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`, i.ID, d.id, choice.seat.ID, choice.seat.Generation,
			choice.seat.ChildID, choice.source.id, n+1, choice.raw["purpose"], choice.raw["ranges"]); err != nil {
			return err
		}
	}
	return nil
}

func partsMaterials(c *command, i *item, d *partsDraft, deliveryID string) (string, error) {
	return partsMaterialBinding(c, i, d, deliveryID, true)
}

func partsMaterialBinding(c *command, i *item, d *partsDraft, deliveryID string, lock bool) (string, error) {
	sourceLock, fileLock := "", ""
	if lock {
		sourceLock, fileLock = " FOR SHARE", " FOR UPDATE OF f"
	}
	var origin string
	if source := str(d.body, "source_ref"); source != "" {
		if !c.sources || c.mode != "on" {
			return "", fail(409, "source_unavailable")
		}
		lead := i.seat("L")
		err := c.tx.QueryRow(c.ctx, "SELECT run_id::text,expires_at"+reviewOriginWhere+" AND source_id=$5"+sourceLock,
			lead.UserID, lead.Epoch, c.incarnation, c.p1Sources, source).Scan(&origin, &d.materialEnd)
		if errors.Is(err, pgx.ErrNoRows) {
			return "", fail(409, "source_unavailable")
		}
		if err != nil {
			return "", err
		}
	}
	refs, err := fileReferences(obj(d.body, "extensions"))
	if err != nil {
		return "", err
	}
	required, err := fileRequirements(i.Brief, i.Extensions)
	if err != nil {
		return "", err
	}
	var manifest []any
	if len(refs)+len(required) > 0 {
		if c.feature("files") == "disabled" {
			return "", fail(409, "files_disabled")
		}
		if deliveryID != "" {
			err = c.tx.QueryRow(c.ctx, `SELECT files FROM work_deliveries WHERE item_id=$1 AND id=$2 AND lead_term=$3 AND version=$4`,
				i.ID, deliveryID, d.lead, d.target).Scan(&manifest)
		} else {
			ids := make([]string, len(refs))
			for n, ref := range refs {
				ids[n] = ref.ID
			}
			files, e := fileRows(c, "WHERE f.item_id=$1 AND f.lead_term=$2 AND f.id=ANY($3::uuid[]) ORDER BY f.id"+fileLock, i.ID, d.lead, ids)
			if e != nil {
				return "", e
			}
			records := map[string]*fileRecord{}
			for _, f := range files {
				records[f.ID] = f
				if f.ReadyUntil != nil && (d.materialEnd.IsZero() || f.ReadyUntil.Before(d.materialEnd)) {
					d.materialEnd = *f.ReadyUntil
				}
			}
			if lock {
				if err = c.resample(); err != nil {
					return "", err
				}
			}
			manifest, err = fileCheckSelection(required, refs, records, i.ID, d.lead, d.target, c.now, i.DueAt)
		}
		if err != nil {
			return "", err
		}
	}
	return c.digest("parts.material", []any{origin, manifest}), nil
}

func partsContent(c *command, i *item, d *partsDraft, material string) string {
	sources := make([]any, 0, len(d.choices))
	for _, row := range d.choices {
		sources = append(sources, []any{row.seat.ID, row.seat.Generation, row.seat.Criteria,
			row.source.ref, row.source.authorTerm, row.source.epoch, row.raw})
	}
	values := []any{i.ID, i.BriefRef, i.Policy, i.ReviewMode, d.lead,
		d.target, d.id, d.rev, d.body, sources, d.recipients, material}
	if d.requiredBinding != "" {
		return c.digest("required.assembly.v1", append(values, d.requiredBinding))
	}
	return c.digest("parts.content", values)
}

func partsBuild(c *command, i *item, d *partsDraft, selections []any, deliveryID string) (string, error) {
	if err := partsValidateDraft(d.body, partsCriteria(i.Brief)); err != nil {
		return "", err
	}
	choices, err := partsSelections(c, i, selections)
	if err != nil {
		return "", err
	}
	d.choices = choices
	material, err := partsMaterials(c, i, d, deliveryID)
	if err != nil {
		return "", err
	}
	if err = c.resample(); err != nil {
		return "", err
	}
	if !d.materialEnd.IsZero() && !c.now.Before(d.materialEnd) {
		return "", fail(409, "source_unavailable")
	}
	for _, choice := range choices {
		if reached(c.now, choice.source.bodyUntil) {
			return "", fail(409, "source_unavailable")
		}
	}
	if len(canonical([]any{d.body, selections, partsContributions(c, i, d), c.audience(i)})) > maxInput {
		return "", fail(413, "too_large")
	}
	return material, nil
}

func partsOpenDraft(c *command, i *item) (*partsDraft, error) {
	return partsLoadDraft(c, i, "")
}

func partsLoadDraft(c *command, i *item, deliveryID string) (*partsDraft, error) {
	if err := partsRefreshLinks(c, i.ID); err != nil {
		return nil, err
	}
	d := &partsDraft{}
	err := c.tx.QueryRow(c.ctx, `SELECT id::text,coordinator_term::text,target_version,version,content_rev,
		state,draft,content_ref,recipient_ref,created_at,expires_at FROM assembly_drafts
		WHERE item_id=$1 AND closed_at IS NULL ORDER BY target_version LIMIT 1 FOR UPDATE`, i.ID).
		Scan(&d.id, &d.lead, &d.target, &d.version, &d.rev, &d.state, &d.body, &d.content, &d.recipients, &d.created, &d.expires)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err = partsLockPermissions(c, d.id); err != nil {
		return nil, err
	}
	if err = requiredDraftBinding(c, i, d); err != nil {
		return nil, err
	}
	if !c.now.Before(d.expires) {
		return nil, partsSeal(c, d.id, "expired", d.expires)
	}
	lead := i.seat("L")
	if i.State != "working" || i.Frozen || i.cleared(c.now) || i.seat("O") == nil || lead == nil || lead.ID != d.lead || d.target != i.NextVersion {
		return nil, partsSeal(c, d.id, "invalidated", c.now)
	}
	selections, err := partsStoredSelections(c, d.id)
	if err != nil {
		return nil, err
	}
	material, err := partsBuild(c, i, d, selections, deliveryID)
	if err != nil {
		p := knownProblem(err)
		if p == nil || p.status >= 500 || p.status == 429 {
			return nil, err
		}
		shared := c.storedPolicy()
		if p.reason == "source_unavailable" && str(d.body, "source_ref") != "" && (shared.sources != c.sources || shared.p1Sources != c.p1Sources) ||
			p.reason == "files_disabled" && (shared.extensions["files"] == "on" || shared.extensions["files"] == "finishing") {
			return nil, err
		}
		return nil, partsSeal(c, d.id, "invalidated", c.now)
	}
	if !c.now.Before(d.expires) {
		return nil, partsSeal(c, d.id, "expired", d.expires)
	}
	if partsContent(c, i, d, material) != d.content {
		return nil, partsSeal(c, d.id, "invalidated", c.now)
	}
	if current := partsRecipientRef(c, i); current != d.recipients {
		if err = partsEndInclusions(c, d.id, "invalidated", c.now); err != nil {
			return nil, err
		}
		d.rev++
		d.version++
		d.state = "editing"
		d.recipients = current
		d.content = partsContent(c, i, d, material)
		d.expires = partsEarlier(d.expires, partsDraftEnd(d.created, c.now, false, partsTime(i.BodyUntil)))
		if _, err = c.tx.Exec(c.ctx, `UPDATE assembly_drafts SET version=$2,content_rev=$3,state=$4,
			content_ref=$5,recipient_ref=$6,expires_at=$7,edited_at=$8 WHERE id=$1`, d.id, d.version, d.rev, d.state, d.content, d.recipients, d.expires, c.now); err != nil {
			return nil, err
		}
	}
	if err = partsPermissions(c, d); err != nil {
		return nil, err
	}
	return d, nil
}

func partsTarget(c *command, d *partsDraft) error {
	if d == nil || d.id != str(c.target, "draft_id") || d.lead != c.termID {
		return fail(409, "draft_closed")
	}
	if err := c.match("A", d.version); err != nil {
		return err
	}
	if c.kind != "assembly.edit" && num(c.input, "content_rev") != d.rev {
		return fail(409, "stale_revision")
	}
	return nil
}

func partsSave(c *command) (M, error) {
	create := c.kind == "assembly.create"
	i, err := partsParent(c, create)
	if err != nil {
		return nil, err
	}
	if i.NextVersion != num(c.input, "target_version") {
		return nil, fail(409, "stale_revision")
	}
	prior, err := partsOpenDraft(c, i)
	if err != nil {
		return nil, err
	}
	if create {
		if prior != nil {
			return nil, fail(409, "draft_exists")
		}
	} else if err = partsTarget(c, prior); err != nil {
		return nil, err
	}
	d := &partsDraft{id: id(), lead: c.termID, version: 1, rev: 1, state: "editing", target: i.NextVersion, created: c.now,
		body: obj(c.input, "draft"), recipients: partsRecipientRef(c, i)}
	if prior != nil {
		d.id, d.rev, d.version, d.created = prior.id, prior.rev, prior.version, prior.created
	}
	material, err := partsBuild(c, i, d, list(c.input, "selections"), "")
	if err != nil {
		return nil, err
	}
	if err = requiredFreezeDraft(c, i, d); err != nil {
		return nil, err
	}
	d.content = partsContent(c, i, d, material)
	d.expires = partsEarlier(partsDraftEnd(d.created, c.now, false, partsTime(i.BodyUntil)), d.materialEnd)
	if prior == nil {
		d.created = c.now
		_, err = c.tx.Exec(c.ctx, `INSERT INTO assembly_drafts (id,item_id,coordinator_term,target_version,state,draft,
			content_ref,recipient_ref,created_at,edited_at,expires_at) VALUES($1,$2,$3,$4,'editing',$5,$6,$7,$8,$8,$9)`,
			d.id, i.ID, d.lead, d.target, d.body, d.content, d.recipients, d.created, d.expires)
	} else {
		if !c.now.Before(prior.expires) {
			return nil, fail(410, "draft_expired")
		}
		if d.content == prior.content {
			c.unchanged = true
			return prior.result(), nil
		}
		d.rev++
		d.version++
		d.content = partsContent(c, i, d, material)
		if err = partsEndInclusions(c, d.id, "invalidated", c.now); err != nil {
			return nil, err
		}
		if _, err = c.tx.Exec(c.ctx, "DELETE FROM assembly_selections WHERE draft_id=$1", d.id); err != nil {
			return nil, err
		}
		_, err = c.tx.Exec(c.ctx, `UPDATE assembly_drafts SET state='editing',version=$2,content_rev=$3,draft=$4,
			content_ref=$5,recipient_ref=$6,edited_at=$7,expires_at=$8 WHERE id=$1`,
			d.id, d.version, d.rev, d.body, d.content, d.recipients, c.now, d.expires)
	}
	if err != nil {
		return nil, err
	}
	if err = partsStoreSelections(c, i, d); err != nil {
		return nil, err
	}
	return d.result(), nil
}

func partsAbandon(c *command) (M, error) {
	i, err := partsParent(c, false)
	if err != nil {
		return nil, err
	}
	d, err := partsOpenDraft(c, i)
	if err != nil {
		return nil, err
	}
	if err = partsTarget(c, d); err != nil {
		return nil, err
	}
	d.version++
	d.state = "abandoned"
	return d.result(), partsSeal(c, d.id, d.state, c.now)
}

func partsCurrent(c *command) (M, error) {
	if len(c.query) != 0 {
		return nil, fail(400, "invalid_query")
	}
	i, err := c.myItem(str(c.target, "item_id"))
	if err != nil {
		return nil, err
	}
	if c.mine(i, "L") == nil || i.Frozen {
		return nil, fail(404, "unavailable")
	}
	if i.cleared(c.now) {
		return nil, fail(410, "body_removed")
	}
	d, err := partsOpenDraft(c, i)
	if err != nil {
		return nil, err
	}
	out := M{"item_id": i.ID, "revision": c.revision(i), "assembly": nil}
	if d == nil {
		return out, nil
	}
	view := d.result()
	view["draft"] = d.body
	view["target_version"] = d.target
	view["selections"] = d.selections()
	view["expires_at"] = d.expires.UTC()
	permissions := make([]any, 0, len(d.choices))
	for _, choice := range d.choices {
		if k, ok := d.permissions[choice.seat.ID]; ok {
			row := k.row()
			row["part_id"] = choice.seat.ID
			permissions = append(permissions, row)
		}
	}
	view["inclusions"] = permissions
	view["submission"] = nil
	if submission := partsSubmission(c, i, d); submission != nil {
		view["submission"] = submission
		view["state"] = "ready"
	}
	out["assembly"] = view
	return out, nil
}

func partsMappedCriteria(i *item, seat partsSeat) []any {
	criteria := make([]any, 0, len(seat.Criteria))
	for _, raw := range list(i.Brief, "criteria") {
		entry, _ := raw.(M)
		if slices.Contains(seat.Criteria, str(entry, "id")) {
			criteria = append(criteria, M{"id": entry["id"], "text": entry["text"]})
		}
	}
	return criteria
}
