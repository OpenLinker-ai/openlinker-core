package collaboration

import (
	"time"

	"github.com/jackc/pgx/v5"
)

type partsPermission struct {
	ID, DraftID, PartID, AuthorID, State, Disclosure string
	Epoch, Version, Revision                         int64
	Expires                                          time.Time
}

const partsPermissionProjection = `id::text,draft_id::text,part_id::text,author_id::text,state,
	coalesce(disclosure_ref,''),author_epoch,version,content_rev,expires_at`

func (k partsPermission) row() M {
	return M{"inclusion_id": k.ID, "version": k.Version, "state": k.State, "expires_at": k.Expires.UTC()}
}

func (k partsPermission) active() bool {
	return k.State == "proposed" || k.State == "agreed"
}

func (k partsPermission) binding(c *command, d *partsDraft) string {
	return c.digest("parts.disclosure", []any{k.ID, k.Version, k.State, k.DraftID, k.PartID,
		k.Revision, k.AuthorID, k.Epoch, d.content, d.target, d.recipients, k.Expires.UnixMicro(), 90})
}

func (k partsPermission) valid(c *command, d *partsDraft, choice *partsSelection) bool {
	return k.active() && k.DraftID == d.id && k.Revision == d.rev && choice != nil &&
		k.PartID == choice.seat.ID && k.AuthorID == choice.source.authorID && k.Epoch == choice.source.epoch &&
		c.now.Before(k.Expires) && c.now.Before(d.expires) && !reached(c.now, choice.source.bodyUntil) &&
		k.Disclosure == k.binding(c, d)
}

func partsLockPermissions(c *command, draftID string) error {
	rows, err := c.tx.Query(c.ctx, "SELECT id FROM inclusions WHERE draft_id=$1 AND closed_at IS NULL ORDER BY id FOR UPDATE", draftID)
	if err != nil {
		return err
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return err
	}
	return c.resample()
}

func (d *partsDraft) cutoff(choice *partsSelection) time.Time {
	end := partsEarlier(d.expires, d.materialEnd)
	return partsEarlier(end, partsTime(choice.source.bodyUntil))
}

func partsPermissions(c *command, d *partsDraft) error {
	if err := partsEndInclusions(c, d.id, "expired", c.now); err != nil {
		return err
	}
	rows, err := c.tx.Query(c.ctx, "SELECT DISTINCT ON (part_id) "+partsPermissionProjection+`
		FROM inclusions WHERE draft_id=$1 AND content_rev=$2 AND (retire_at IS NULL OR retire_at>$3)
		ORDER BY part_id,(closed_at IS NULL) DESC,created_at DESC,id DESC`, d.id, d.rev, c.now)
	if err != nil {
		return err
	}
	keys, err := pgx.CollectRows(rows, pgx.RowToStructByPos[partsPermission])
	if err != nil {
		return err
	}
	d.permissions = make(map[string]partsPermission, len(keys))
	for _, k := range keys {
		choice := d.selection(k.PartID)
		if k.active() {
			if !k.valid(c, d, choice) {
				return fail(409, "permission_changed")
			}
			if end := d.cutoff(choice); end.Before(k.Expires) {
				k.Version++
				k.Expires = end
				k.Disclosure = k.binding(c, d)
				if _, err = c.tx.Exec(c.ctx, `UPDATE inclusions SET expires_at=$2,version=$3,disclosure_ref=$4
					WHERE id=$1 AND closed_at IS NULL`, k.ID, end, k.Version, k.Disclosure); err != nil {
					return err
				}
			}
		}
		d.permissions[k.PartID] = k
	}
	return nil
}

func partsRequest(c *command) (M, error) {
	ids, _ := partsStrings(list(c.input, "part_ids"))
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
	if err = c.reviewRoster(i); err != nil {
		return nil, err
	}
	selected := make([]*partsSelection, 0, len(ids))
	for _, partID := range ids {
		choice := d.selection(partID)
		if choice == nil || d.permissions[partID].active() {
			return nil, fail(409, "permission_conflict")
		}
		var muted bool
		if err = c.tx.QueryRow(c.ctx, `SELECT EXISTS (SELECT 1 FROM inclusions
			WHERE draft_id=$1 AND author_id=$2 AND author_epoch=$3 AND muted)`,
			d.id, choice.source.authorID, choice.source.epoch).Scan(&muted); err != nil {
			return nil, err
		}
		if muted {
			return nil, fail(409, "permission_unavailable")
		}
		selected = append(selected, choice)
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	if !c.now.Before(d.expires) {
		return nil, fail(410, "draft_expired")
	}
	if d.state == "editing" {
		d.expires = partsEarlier(partsDraftEnd(d.created, c.now, true, partsTime(i.BodyUntil)), d.materialEnd)
		d.state = "collecting"
	}
	d.version++
	if _, err = c.tx.Exec(c.ctx, `UPDATE assembly_drafts SET version=$2,state='collecting',expires_at=$3 WHERE id=$1`, d.id, d.version, d.expires); err != nil {
		return nil, err
	}
	for _, choice := range selected {
		k := partsPermission{ID: id(), DraftID: d.id, PartID: choice.seat.ID, AuthorID: choice.source.authorID,
			Epoch: choice.source.epoch, State: "proposed", Version: 1, Revision: d.rev,
			Expires: partsInclusionEnd(c.now, d.expires, d.cutoff(choice))}
		if !c.now.Before(k.Expires) {
			return nil, fail(410, "source_unavailable")
		}
		_, err = c.tx.Exec(c.ctx, `INSERT INTO inclusions
			(id,item_id,draft_id,part_id,content_rev,author_id,author_epoch,state,disclosure_ref,created_at,expires_at)
			VALUES($1,$2,$3,$4,$5,$6,$7,'proposed',$8,$9,$10)`,
			k.ID, i.ID, d.id, k.PartID, d.rev, k.AuthorID, k.Epoch, k.binding(c, d), c.now, k.Expires)
		if err != nil {
			return nil, err
		}
	}
	return d.result(), nil
}

func partsInclusionGuard(c *command, result M) error {
	if _, err := partsAuthorItem(c); err != nil {
		return err
	}
	return partsPermissionShape(c)
}

func partsAuthorItem(c *command) (*item, error) {
	key := str(c.target, "inclusion_id")
	if !isID(key) || !isID(c.actor) || c.query.Get("item_code") != "" {
		return nil, fail(404, "unavailable")
	}
	var itemID string
	err := c.tx.QueryRow(c.ctx, `SELECT item_id::text FROM inclusions WHERE id=$1 AND author_id=$2
		AND author_epoch=$3 AND (retire_at IS NULL OR retire_at>$4)`, key, c.actor, c.epoch, c.now).Scan(&itemID)
	if err != nil {
		return nil, err
	}
	i, err := c.item(itemID)
	if err != nil {
		return nil, err
	}
	if i.cleared(c.now) {
		return nil, fail(404, "unavailable")
	}
	return i, nil
}

func partsAuthorView(c *command) (*item, *partsDraft, partsPermission, error) {
	var k partsPermission
	i, err := partsAuthorItem(c)
	if err != nil {
		return nil, nil, k, err
	}
	d, err := partsOpenDraft(c, i)
	if err != nil {
		return nil, nil, k, err
	}
	rows, err := c.tx.Query(c.ctx, "SELECT "+partsPermissionProjection+` FROM inclusions
		WHERE id=$1 AND author_id=$2 AND author_epoch=$3 AND (retire_at IS NULL OR retire_at>$4)`,
		str(c.target, "inclusion_id"), c.actor, c.epoch, c.now)
	if err != nil {
		return nil, nil, k, err
	}
	k, err = pgx.CollectOneRow(rows, pgx.RowToStructByPos[partsPermission])
	if err != nil {
		return nil, nil, k, err
	}
	if k.active() {
		if d == nil || d.state != "collecting" || !k.valid(c, d, d.selection(k.PartID)) {
			return nil, nil, k, fail(409, "permission_changed")
		}
		if err = c.reviewRoster(i); err != nil {
			return nil, nil, k, err
		}
	}
	return i, d, k, nil
}

func partsInclusionRead(c *command) (M, error) {
	if len(c.query) != 0 {
		return nil, fail(400, "invalid_query")
	}
	i, d, k, err := partsAuthorView(c)
	if err != nil {
		return nil, err
	}
	row := k.row()
	row["disclosure"] = nil
	if k.active() {
		choice := d.selection(k.PartID)
		lead := i.seat("L")
		name := lead.DisplayName
		if name == "" {
			name = lead.Code
		}
		row["disclosure"] = M{"draft_id": d.id, "content_rev": d.rev, "target_version": d.target,
			"parent_code": "P-" + c.digest("parts.alias", []any{i.ID, c.actor, c.epoch})[:16],
			"criteria":    partsMappedCriteria(i, choice.seat), "purpose": choice.raw["purpose"], "coordinator": name,
			"segments": choice.segments, "audience": c.audience(i), "display": c.display(i), "retention_days": 90,
			"content_ref": d.content, "disclosure_ref": k.Disclosure}
	}
	return row, nil
}

func partsInclusions(c *command) (M, error) {
	for key, values := range c.query {
		if key != "view" && key != "cursor" && key != "limit" || len(values) != 1 || values[0] == "" {
			return nil, fail(400, "invalid_query")
		}
	}
	if c.query.Get("view") != "mine" {
		return nil, fail(422, "invalid_view")
	}
	rows, err := c.tx.Query(c.ctx, `SELECT DISTINCT item_id::text FROM inclusions
		WHERE author_id=$1 AND author_epoch=$2 AND closed_at IS NULL ORDER BY 1`, c.actor, c.epoch)
	if err != nil {
		return nil, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	for _, key := range ids {
		i, err := c.item(key)
		if err != nil {
			if p := knownProblem(err); p != nil && p.status == 404 {
				continue
			}
			return nil, err
		}
		if _, err = partsOpenDraft(c, i); err != nil {
			return nil, err
		}
	}
	rows, err = c.tx.Query(c.ctx, "SELECT "+partsPermissionProjection+` FROM inclusions k
		WHERE author_id=$1 AND author_epoch=$2 AND (retire_at IS NULL OR retire_at>$3)
		AND EXISTS (SELECT 1 FROM work_items i WHERE i.id=k.item_id AND i.cleared_at IS NULL AND (i.body_until IS NULL OR i.body_until>$3))
		ORDER BY k.created_at DESC,k.id`, c.actor, c.epoch, c.now)
	if err != nil {
		return nil, err
	}
	keys, err := pgx.CollectRows(rows, pgx.RowToStructByPos[partsPermission])
	if err != nil {
		return nil, err
	}
	items := make([]M, len(keys))
	for n, k := range keys {
		items[n] = k.row()
	}
	return c.page(items)
}

func partsChoose(c *command) (M, error) {
	mute, _ := c.input["mute"].(bool)
	i, d, k, err := partsAuthorView(c)
	if err != nil {
		return nil, err
	}
	if err = c.match("K", k.Version); err != nil {
		return nil, err
	}
	if !k.active() || str(c.input, "draft_id") != k.DraftID || num(c.input, "content_rev") != k.Revision ||
		str(c.input, "disclosure_ref") != k.Disclosure || (c.kind == "inclusion.revoke") != (k.State == "agreed") {
		return nil, fail(409, "permission_changed")
	}
	if c.kind == "inclusion.agree" && d.requiredBinding != "" {
		if err = requiredAuthorCheck(c, i, d); err != nil {
			return nil, err
		}
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	choice := d.selection(k.PartID)
	if !k.valid(c, d, choice) || !c.now.Before(d.cutoff(choice)) {
		return nil, fail(410, "permission_expired")
	}
	k.Version++
	switch c.kind {
	case "inclusion.agree":
		k.State = "agreed"
		k.Expires = partsInclusionEnd(c.now, d.expires, d.cutoff(choice))
		_, err = c.tx.Exec(c.ctx, `UPDATE inclusions SET state='agreed',version=$2,agreed_at=$3,
			expires_at=$4,disclosure_ref=$5 WHERE id=$1`, k.ID, k.Version, c.now, k.Expires, k.binding(c, d))
	case "inclusion.decline", "inclusion.revoke":
		k.State = "declined"
		if c.kind == "inclusion.revoke" {
			k.State = "revoked"
		}
		_, err = c.tx.Exec(c.ctx, `UPDATE inclusions SET state=$2,version=$3,closed_at=$4,
			retire_at=$4::timestamptz+interval '720 hours',disclosure_ref=NULL,muted=$5 WHERE id=$1`,
			k.ID, k.State, k.Version, c.now, mute)
	default:
		return nil, fail(422, "invalid_permission")
	}
	if err != nil {
		return nil, err
	}
	c.bind(i.ID, "")
	err = c.charge()
	c.bind("", "")
	return M{"inclusion_id": k.ID, "version": k.Version, "state": k.State}, err
}
