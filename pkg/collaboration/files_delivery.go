package collaboration

import (
	"bytes"
	"net/http"
	"time"
)

func fileDelivery(c *command, i *item, draft M, deliveryID string) (M, error) {
	required, err := fileRequirements(i.Brief, i.Extensions)
	if err != nil {
		return nil, err
	}
	refs, err := fileReferences(obj(draft, "extensions"))
	if err != nil {
		return nil, err
	}
	if len(refs) == 0 && len(required) == 0 {
		return nil, nil
	}
	if c.feature("files") == "disabled" {
		return nil, fail(409, "files_disabled")
	}
	lead := c.mine(i, "L")
	if lead == nil || i.Frozen || i.cleared(c.now) {
		return nil, fail(404, "unavailable")
	}
	if len(refs) == 0 {
		return nil, fail(422, "file_requirement_unmet")
	}
	if c.feature("files") == "finishing" {
		var total int64
		for _, n := range required {
			total += n
		}
		if int64(len(refs)) > total {
			return nil, fail(409, "files_finishing")
		}
	}
	target := i.NextVersion
	var manifest []any
	if deliveryID != "" {
		if err = c.tx.QueryRow(c.ctx, `SELECT version,files FROM work_deliveries WHERE id=$1 AND item_id=$2 AND lead_term=$3`,
			deliveryID, i.ID, lead.ID).Scan(&target, &manifest); err != nil {
			return nil, err
		}
	}
	ids := make([]string, 0, len(refs))
	for _, ref := range refs {
		if !fileHasCriterion(i.Brief, ref.CriterionID) {
			return nil, fail(422, "invalid_file_list")
		}
		ids = append(ids, ref.ID)
	}
	found, err := fileRows(c, `WHERE f.item_id=$1 AND f.lead_term=$2 AND f.id=ANY($3::uuid[]) ORDER BY f.id FOR UPDATE OF f`, i.ID, lead.ID, ids)
	if err != nil {
		return nil, err
	}
	byID := make(map[string]*fileRecord, len(found))
	deps := make([]any, 0, len(found))
	for _, f := range found {
		byID[f.ID] = f
		deps = append(deps, []any{f.ID, f.ObjectID, f.Generation, f.Version, f.ScanVersion, f.AvailabilityVersion, f.SHA256})
	}
	files, err := fileCheckSelection(required, refs, byID, i.ID, lead.ID, target, c.now, i.DueAt)
	if err != nil {
		return nil, err
	}
	if deliveryID != "" {
		if !bytes.Equal(canonical(manifest), canonical(files)) {
			return nil, fail(409, "file_manifest_changed")
		}
		for ordinal, ref := range refs {
			f := byID[ref.ID]
			tag, err := c.tx.Exec(c.ctx, `UPDATE work_files SET status='bound' WHERE id=$1 AND version=$2 AND status='ready'
				AND availability='available' AND ready_until>$3 AND released_at IS NULL`, f.ID, f.Version, c.now)
			if err != nil {
				return nil, fileDBError(err)
			}
			if tag.RowsAffected() != 1 {
				return nil, fail(409, "file_unavailable")
			}
			if _, err = c.tx.Exec(c.ctx, `INSERT INTO work_delivery_files(item_id,delivery_id,file_id,version,criterion_id,ordinal)
				VALUES($1,$2,$3,$4,$5,$6)`, i.ID, deliveryID, f.ID, f.Version, f.CriterionID, ordinal); err != nil {
				return nil, err
			}
		}
	}
	return M{"files": files, "dependencies": c.digest("files.selection", []any{i.ID, lead.ID, target, files, deps, c.audience(i)})}, nil
}

func fileInvalidations(c *command, i *item) ([]loss, error) {
	if i.State != "review" || i.cleared(c.now) {
		return nil, nil
	}
	if ok, err := fileInstalled(c); err != nil || !ok {
		return nil, err
	}
	rows, err := fileRows(c, `JOIN work_delivery_files b ON b.file_id=f.id AND b.item_id=f.item_id
		JOIN work_reviews q ON q.item_id=b.item_id AND q.delivery_id=b.delivery_id
		WHERE q.item_id=$1 AND q.status='pending' ORDER BY f.id FOR UPDATE OF f`, i.ID)
	if err != nil {
		return nil, err
	}
	var losses []loss
	for _, f := range rows {
		if !f.ExpiresAt.After(c.now) {
			losses = append(losses, loss{at: f.ExpiresAt.UTC(), ref: f.ID, slot: "file"})
		}
		if (f.Availability == "missing" || f.Availability == "revoked") && f.UnavailableAt != nil && f.UnavailableAt.Before(f.ExpiresAt) {
			losses = append(losses, loss{at: f.UnavailableAt.UTC(), order: f.FactOrder, ref: f.ID, slot: "file"})
		}
	}
	if prepared := filePrepared(c); len(losses) == 0 && prepared != nil && prepared.decision.itemID == i.ID {
		if err := prepared.decision.verify(rows, c.now); err != nil {
			return nil, err
		}
	}
	return losses, nil
}

func fileBound(c *command, i *item, deliveryID string) ([]*fileRecord, error) {
	return fileRows(c, `JOIN work_delivery_files b ON b.item_id=f.item_id AND b.file_id=f.id AND b.version=f.version AND b.criterion_id=f.criterion_id
		WHERE b.item_id=$1 AND b.delivery_id=$2 AND f.status='bound' ORDER BY b.ordinal`, i.ID, deliveryID)
}

type fileDecisionProofs struct {
	itemID    string
	witnesses map[string]fileWitness
}

func (p fileDecisionProofs) verify(files []*fileRecord, now time.Time) error {
	if len(files) != len(p.witnesses) {
		return fail(409, "file_unavailable")
	}
	for _, f := range files {
		if f.ItemID != p.itemID || f.Status != "bound" || !now.Before(f.ExpiresAt) {
			return fail(409, "file_unavailable")
		}
		if !p.witnesses[f.ID].covers(f, now) {
			return fail(503, "file_storage_unavailable")
		}
	}
	return nil
}

func fileDecision(c *command, i *item, deliveryID string) error {
	var manifest []any
	if err := c.tx.QueryRow(c.ctx, `SELECT files FROM work_deliveries WHERE item_id=$1 AND id=$2`, i.ID, deliveryID).Scan(&manifest); err != nil {
		return err
	}
	if len(manifest) == 0 {
		if len(list(i.Extensions, "file_requirements")) != 0 {
			return fail(409, "file_unavailable")
		}
		return nil
	}
	if c.feature("files") == "disabled" {
		return fail(409, "files_disabled")
	}
	if i.State != "review" || i.cleared(c.now) || i.Frozen {
		return fail(409, "review_closed")
	}
	records, err := fileBound(c, i, deliveryID)
	if err != nil {
		return err
	}
	if len(records) != len(manifest) || len(records) > fileMaxCount {
		return fail(409, "file_unavailable")
	}
	proofs := fileDecisionProofs{itemID: i.ID, witnesses: make(map[string]fileWitness, len(records))}
	for n, f := range records {
		if !bytes.Equal(canonical(manifest[n]), canonical(f.manifest())) {
			return fail(409, "file_manifest_changed")
		}
		switch f.availability(c.now) {
		case "available":
		case "unknown":
			return fail(503, "file_storage_unavailable")
		default:
			return fail(409, "file_unavailable")
		}
		read, err := fileAccessObject(c, f, -1)
		if err != nil {
			return err
		}
		proofs.witnesses[f.ID] = read.proof
	}
	locked, err := fileRows(c, `JOIN work_delivery_files b ON b.item_id=f.item_id AND b.file_id=f.id
		WHERE b.item_id=$1 AND b.delivery_id=$2 ORDER BY f.id FOR UPDATE OF f`, i.ID, deliveryID)
	if err != nil {
		return err
	}
	if i.cleared(c.now) {
		return fail(409, "file_unavailable")
	}
	if err = proofs.verify(locked, c.now); err != nil {
		return err
	}
	if prepared := filePrepared(c); prepared != nil {
		prepared.decision = proofs
	}
	if c.required != nil {
		c.required.files = locked
	}
	return nil
}

func fileReadable(c *command) (*item, string, error) {
	if c.feature("files") == "disabled" {
		return nil, "", fail(404, "unavailable")
	}
	if len(c.query) != 0 {
		return nil, "", fail(400, "invalid_query")
	}
	i, err := c.myItem(str(c.target, "item_id"))
	if err != nil {
		return nil, "", err
	}
	q, err := c.reviewLookup(i, M{"delivery_id": c.target["delivery_id"]}, false)
	if err != nil {
		return nil, "", err
	}
	if i.cleared(c.now) {
		return nil, "", fail(410, "body_removed")
	}
	return i, q.delivery, nil
}

func fileEvidence(c *command) (M, error) {
	i, d, err := fileReadable(c)
	if err != nil {
		return nil, err
	}
	records, err := fileBound(c, i, d)
	if err != nil {
		return nil, err
	}
	if i.cleared(c.now) {
		return nil, fail(410, "body_removed")
	}
	files := make([]any, 0, len(records))
	for _, f := range records {
		v := f.manifest()
		state := f.availability(c.now)
		v["availability"] = state
		v["attention"] = state == "unknown" && f.UnavailableAt != nil && !c.now.Before(f.UnavailableAt.Add(24*time.Hour))
		files = append(files, v)
	}
	return M{"item_id": i.ID, "delivery_id": d, "files": files}, nil
}

func fileDownload(c *command) error {
	i, d, err := fileReadable(c)
	if err != nil {
		return err
	}
	fid, index := str(c.target, "file_id"), fileChunkIndex(str(c.target, "index"))
	if !isID(fid) {
		return fail(404, "unavailable")
	}
	f, err := fileFromRow(c.tx.QueryRow(c.ctx, fileSelect+`JOIN work_delivery_files b ON (b.item_id,b.file_id,b.version,b.criterion_id)
		=(f.item_id,f.id,f.version,f.criterion_id) WHERE b.item_id=$1 AND b.delivery_id=$2 AND b.file_id=$3 AND f.status='bound'
		FOR SHARE OF f`, i.ID, d, fid))
	if err != nil {
		return err
	}
	if err = c.resample(); err != nil {
		return err
	}
	if i.cleared(c.now) {
		return fail(410, "body_removed")
	}
	if fileChunkLength(f.ByteSize, index) == 0 {
		return fail(422, "invalid_chunk")
	}
	switch f.availability(c.now) {
	case "available":
	case "unknown":
		return fail(503, "file_storage_unavailable")
	default:
		return fail(410, "file_unavailable")
	}
	read, err := fileAccessObject(c, f, index)
	if err != nil {
		return err
	}
	defer clear(read.data)
	if err = c.resample(); err != nil {
		return err
	}
	if i.cleared(c.now) || !c.now.Before(f.ExpiresAt) {
		return fail(410, "file_unavailable")
	}
	if !read.proof.covers(f, c.now) {
		return fail(503, "file_storage_unavailable")
	}
	h := c.http.Response().Header()
	h.Set("Cache-Control", "private, no-store")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Content-Disposition", "attachment")
	h.Set("Content-Security-Policy", "default-src 'none'; sandbox")
	return c.http.Blob(http.StatusOK, "application/octet-stream", read.data)
}
