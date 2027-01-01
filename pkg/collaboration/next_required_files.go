package collaboration

import (
	"context"

	"github.com/jackc/pgx/v5"
)

func requiredFilePreflight(c *command) error {
	kind := map[string]string{
		"required.assembly": "assembly.create", "required.edit": "assembly.edit", "required.consent": "assembly.request",
		"required.preview": "delivery.preview", "required.submit": "delivery.submit",
		"required.decide": "review.decide", "required.vote": "round.vote",
	}[c.kind]
	p := &filePreparation{deployment: c.deployment, actor: c.actor, kind: kind, incarnation: c.incarnation, modeEpoch: c.modeEpoch, epoch: c.epoch, objects: map[string]fileObjectRead{}}
	c.http.Set(filePreparedKey, p)
	if kind == "" || !isID(c.itemID) || !isID(c.termID) || c.feature("files") == "disabled" {
		return nil
	}
	var draft M
	switch kind {
	case "assembly.create", "assembly.edit":
		draft = obj(obj(c.input, "draft"), "draft")
	case "delivery.preview", "delivery.submit":
		draft = obj(c.input, "draft")
	}
	if draft != nil && len(list(obj(draft, "extensions"), "files")) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(c.ctx, fileStorageTimeout)
	defer cancel()
	var files []*fileRecord
	probe := *c
	probe.ctx = ctx
	err := pgx.BeginFunc(ctx, c.pool, func(tx pgx.Tx) error {
		probe.tx = tx
		i, err := requiredReadItem(&probe, c.itemID)
		if err != nil {
			return err
		}
		if i.Frozen || i.cleared(c.now) {
			return nil
		}
		if kind == "review.decide" || kind == "round.vote" {
			q, err := probe.reviewLookup(i, c.target, false)
			if err != nil {
				return err
			}
			if i.State != "review" || q.status != "pending" || !q.canDecide() || q.myTerm != c.termID || q.round != "" && q.seatVersion != 1 ||
				q.delivery != str(obj(c.input, "base"), "delivery_id") {
				return nil
			}
			files, err = fileBound(&probe, i, q.delivery)
			return err
		}
		lead := probe.mine(i, "L")
		if lead == nil || lead.ID != c.termID || i.State != "working" {
			return nil
		}
		if kind == "assembly.request" {
			err = tx.QueryRow(ctx, `SELECT draft FROM assembly_drafts
    WHERE id=$1 AND item_id=$2 AND coordinator_term=$3 AND closed_at IS NULL`, str(c.target, "draft_id"), i.ID, lead.ID).Scan(&draft)
			if err != nil {
				return err
			}
		}
		files, err = requiredDraftFiles(&probe, i, draft, false)
		return err
	})
	if err != nil || len(files) > fileMaxCount {
		return nil
	}
	for _, f := range files {
		if f.availability(c.now) != "available" {
			continue
		}
		read, err := fileReadObject(ctx, c.pool, f, -1)
		if err != nil {
			return nil
		}
		p.objects[f.ID] = read
	}
	return nil
}

func requiredDraftFiles(c *command, i *item, draft M, lock bool) ([]*fileRecord, error) {
	refs, err := fileReferences(obj(draft, "extensions"))
	if err != nil || len(refs) == 0 {
		return nil, err
	}
	ids := make([]string, len(refs))
	for n, f := range refs {
		ids[n] = f.ID
	}
	query := `WHERE f.item_id=$1 AND f.lead_term=$2 AND f.id=ANY($3::uuid[]) AND f.target_version=$4 AND f.status='ready' ORDER BY f.id`
	if lock {
		query += " FOR UPDATE OF f"
	}
	files, err := fileRows(c, query, i.ID, c.termID, ids, i.NextVersion)
	if err != nil {
		return nil, err
	}
	if len(files) != len(ids) {
		return nil, fail(409, "file_unavailable")
	}
	return files, nil
}

func requiredFiles(c *command, i *item, draft M) error {
	files, err := requiredDraftFiles(c, i, draft, true)
	if err != nil {
		return err
	}
	r := c.required
	r.files = files
	for _, f := range files {
		if f.ReadyUntil == nil || f.availability(c.now) != "available" {
			return fail(503, "file_storage_unavailable")
		}
		r.materialUntil = checkEarlier(r.materialUntil, *f.ReadyUntil)
		r.materialUntil = checkEarlier(r.materialUntil, f.ExpiresAt)
	}
	return nil
}
