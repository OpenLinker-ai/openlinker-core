package collaboration

import (
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func init() {
	const uploads = "/items/:item_id/files"
	const upload = uploads + "/:file_id"
	const evidence = "/items/:item_id/deliveries/:delivery_id/files"
	addAction("file.reserve", "POST", uploads, 201, "J", "files", fileReserve)
	addAction("file.chunk", "PUT", upload+"/chunks/:index", 200, "C", "files", filePutChunk)
	addAction("file.complete", "POST", upload+"/complete", 200, "U", "files", fileComplete)
	addAction("file.cancel", "POST", upload+"/cancel", 200, "U", "", fileCancel)
	addRead(uploads, "files", fileList)
	addRead(upload, "files", fileGet)
	addRead(evidence, "files", fileEvidence)
	addBinary("GET", fileDownloadPath, "files", fileDownload)
	for _, kind := range []string{"file.reserve", "file.chunk", "file.complete", "file.cancel"} {
		addGuard(kind, fileGuard)
		allowDrain(kind)
		allowFinishing(kind)
	}
	onPublish(filePublish)
	onDelivery(fileDelivery)
	onDecision(fileDecision)
	onChange(fileChange)
	onTick(fileTick)
}

const fileSelect = `SELECT f.id::text,f.item_id::text,f.lead_term::text,f.target_version,f.criterion_id,f.name,
	f.media_type,f.byte_size,f.sha256,f.object_id::text,f.upload_generation,f.version,f.status,f.created_at,
	f.upload_until,f.expires_at,f.scan_until,f.scanned_at,f.ready_until,f.closed_at,f.scan_version,f.availability,
	f.availability_version,f.unavailable_at,f.released_at,coalesce(f.fact_order,0) FROM work_files f `

func fileFromRow(row pgx.Row) (*fileRecord, error) {
	var f fileRecord
	if err := row.Scan(&f.ID, &f.ItemID, &f.LeadTerm, &f.TargetVersion, &f.CriterionID, &f.Name, &f.MediaType,
		&f.ByteSize, &f.SHA256, &f.ObjectID, &f.Generation, &f.Version, &f.Status, &f.CreatedAt, &f.UploadUntil,
		&f.ExpiresAt, &f.ScanUntil, &f.ScannedAt, &f.ReadyUntil, &f.ClosedAt, &f.ScanVersion, &f.Availability,
		&f.AvailabilityVersion, &f.UnavailableAt, &f.ReleasedAt, &f.FactOrder); err != nil {
		return nil, err
	}
	return &f, nil
}

func fileRows(c *command, where string, args ...any) ([]*fileRecord, error) {
	rows, err := c.tx.Query(c.ctx, fileSelect+where, args...)
	if err != nil {
		return nil, err
	}
	files, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*fileRecord, error) { return fileFromRow(row) })
	if err != nil {
		return nil, err
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	return files, nil
}

func fileDBError(err error) error {
	var e *pgconn.PgError
	if errors.As(err, &e) {
		switch e.Code {
		case "P1161":
			return fail(413, "file_limit")
		case "P1162":
			return retryAfter(60)
		case "P1163":
			return fail(409, "file_unavailable")
		}
	}
	return err
}

func filePublish(c *command, i *item) error {
	required, err := fileRequirements(i.Brief, i.Extensions)
	if err != nil {
		return err
	}
	if len(required) > 0 && c.feature("files") != "on" {
		return fail(409, "files_disabled")
	}
	return nil
}

func fileLead(c *command) (*item, *term, error) {
	i, err := c.item(str(c.target, "item_id"))
	if err != nil {
		return nil, nil, err
	}
	lead := c.mine(i, "L")
	if lead == nil || i.Frozen || i.cleared(c.now) || c.feature("files") == "disabled" && c.kind != "file.cancel" ||
		c.itemID != "" && c.itemID != i.ID || c.termID != "" && c.termID != lead.ID {
		return nil, nil, fail(404, "unavailable")
	}
	if c.kind == "file.cancel" && c.feature("files") == "disabled" {
		ok, err := fileInstalled(c)
		if err != nil {
			return nil, nil, err
		}
		if !ok {
			return nil, nil, fail(404, "unavailable")
		}
	}
	c.bind(i.ID, lead.ID)
	return i, lead, nil
}

func fileOwned(c *command, i *item, lead *term, fileID string, lock bool) (*fileRecord, error) {
	if !isID(fileID) {
		return nil, fail(404, "unavailable")
	}
	q := fileSelect + "WHERE f.item_id=$1 AND f.lead_term=$2 AND f.id=$3"
	if lock {
		q += " FOR UPDATE OF f"
	}
	f, err := fileFromRow(c.tx.QueryRow(c.ctx, q, i.ID, lead.ID, fileID))
	if err != nil {
		return nil, err
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	if i.cleared(c.now) {
		return nil, fail(404, "unavailable")
	}
	return f, nil
}

func fileGuard(c *command, result M) error {
	i, lead, err := fileLead(c)
	if err != nil {
		return err
	}
	fid := str(c.target, "file_id")
	if fid == "" {
		fid = str(result, "file_id")
	}
	if fid == "" {
		if c.kind != "file.reserve" {
			return fail(404, "unavailable")
		}
		if c.opRef == "" || len(c.input) > 0 {
			_, err = fileReserveFields(c, i, lead)
			return err
		}
		return nil
	}
	f, err := fileOwned(c, i, lead, fid, false)
	if err != nil {
		return err
	}
	if result != nil && str(result, "file_id") != fid {
		return fail(404, "unavailable")
	}
	if result == nil && (c.opRef == "" || len(c.input) > 0) {
		switch c.kind {
		case "file.chunk":
			if err = fileValidateChunk(f, fileChunkIndex(str(c.target, "index")), c.input); err != nil {
				return err
			}
			return c.match("C", f.Generation)
		case "file.complete", "file.cancel":
			return fileFinishInput(c, f)
		}
	}
	return nil
}

func fileReserveFields(c *command, i *item, lead *term) (time.Time, error) {
	in := c.input
	if !exact(in, "lead_term", "target_version", "criterion_id", "name", "media_type", "size", "sha256", "expires_at") ||
		num(in, "target_version") < 1 {
		return time.Time{}, fail(422, "invalid_file")
	}
	if str(in, "lead_term") != lead.ID {
		return time.Time{}, fail(404, "unavailable")
	}
	criterion, media, size := str(in, "criterion_id"), str(in, "media_type"), num(in, "size")
	if size > fileMaxBytes {
		return time.Time{}, fail(413, "file_too_large")
	}
	expiry, ok := fileExpiry(str(in, "expires_at"))
	if !ok || size < 1 || !fileHashAllowed(str(in, "sha256")) || !fileNameAllowed(str(in, "name")) ||
		(media != "text/plain" && media != "image/png") || !fileHasCriterion(i.Brief, criterion) {
		return time.Time{}, fail(422, "invalid_file")
	}
	return expiry, nil
}

func fileReserve(c *command) (M, error) {
	i, lead, err := fileLead(c)
	if err != nil {
		return nil, err
	}
	if err = c.match("J", i.Revision); err != nil {
		return nil, err
	}
	in := c.input
	expiry, err := fileReserveFields(c, i, lead)
	if err != nil {
		return nil, err
	}
	if i.State != "working" || num(in, "target_version") != i.NextVersion {
		return nil, fail(409, "stale_revision")
	}
	criterion, media, size := str(in, "criterion_id"), str(in, "media_type"), num(in, "size")
	if err = fileCloseStale(c, i); err != nil {
		return nil, err
	}
	if c.feature("files") == "finishing" {
		need, err := fileRequirements(i.Brief, i.Extensions)
		if err != nil {
			return nil, err
		}
		var prepared int64
		if err = c.tx.QueryRow(c.ctx, `SELECT count(*) FROM work_files WHERE item_id=$1 AND lead_term=$2
			AND target_version=$3 AND criterion_id=$4 AND closed_at IS NULL AND status<>'bound'`,
			i.ID, lead.ID, i.NextVersion, criterion).Scan(&prepared); err != nil {
			return nil, err
		}
		if prepared >= need[criterion] {
			return nil, fail(409, "files_finishing")
		}
	}
	if _, err = c.tx.Exec(c.ctx, `SELECT singleton FROM work_file_limits WHERE singleton FOR UPDATE`); err != nil {
		return nil, err
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	if !expiry.After(c.now) {
		return nil, fail(422, "invalid_file_expiry")
	}
	until := c.now.Add(time.Hour)
	if expiry.Before(until) {
		until = expiry
	}
	fid := id()
	_, err = c.tx.Exec(c.ctx, `INSERT INTO work_files(id,item_id,lead_term,target_version,criterion_id,name,media_type,
		byte_size,sha256,created_at,expires_at,upload_until)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`, fid, i.ID, lead.ID, i.NextVersion, criterion, str(in, "name"),
		media, size, str(in, "sha256"), c.now, expiry, until)
	if err != nil {
		return nil, fileDBError(err)
	}
	return M{"item_id": i.ID, "file_id": fid, "upload_generation": int64(1), "version": int64(1),
		"chunk_count": fileChunkCount(size), "upload_until": until, "expires_at": expiry, "status": "reserved"}, nil
}

func fileUpload(c *command) (*fileRecord, error) {
	i, lead, err := fileLead(c)
	if err != nil {
		return nil, err
	}
	f, err := fileOwned(c, i, lead, str(c.target, "file_id"), true)
	if err != nil {
		return nil, err
	}
	if i.State != "working" || f.TargetVersion != i.NextVersion || f.stage(c.now) != f.Status || f.ClosedAt != nil || f.Status == "bound" {
		return nil, fail(409, "file_unavailable")
	}
	return f, nil
}

func fileInfo(c *command, f *fileRecord) (M, error) {
	var confirmed []int64
	err := c.tx.QueryRow(c.ctx, `SELECT ARRAY(SELECT chunk_index FROM work_file_chunks
		WHERE object_id=$1 AND upload_generation=$2 ORDER BY chunk_index)`, f.ObjectID, f.Generation).Scan(&confirmed)
	if err != nil {
		return nil, err
	}
	m := f.manifest()
	m["item_id"] = f.ItemID
	m["target_version"] = f.TargetVersion
	m["upload_generation"] = f.Generation
	m["upload_until"] = f.UploadUntil.UTC()
	m["scan_until"] = f.ScanUntil
	m["ready_until"] = f.ReadyUntil
	m["received"] = confirmed
	m["status"] = f.stage(c.now)
	return m, nil
}

func fileGet(c *command) (M, error) {
	if len(c.query) != 0 {
		return nil, fail(400, "invalid_query")
	}
	i, lead, err := fileLead(c)
	if err != nil {
		return nil, err
	}
	f, err := fileOwned(c, i, lead, str(c.target, "file_id"), false)
	if err != nil {
		return nil, err
	}
	return fileInfo(c, f)
}

func fileList(c *command) (M, error) {
	if len(c.query) != 0 {
		return nil, fail(400, "invalid_query")
	}
	i, lead, err := fileLead(c)
	if err != nil {
		return nil, err
	}
	rows, err := fileRows(c, `WHERE f.item_id=$1 AND f.lead_term=$2 AND f.target_version=$3
		AND f.closed_at IS NULL AND f.status<>'bound' ORDER BY f.created_at,f.id`, i.ID, lead.ID, i.NextVersion)
	if err != nil {
		return nil, err
	}
	out := make([]M, 0, len(rows))
	for _, f := range rows {
		if f.stage(c.now) != f.Status {
			continue
		}
		info, err := fileInfo(c, f)
		if err != nil {
			return nil, err
		}
		out = append(out, info)
	}
	return M{"items": out, "next_cursor": nil, "as_of": c.now}, nil
}

func filePutChunk(c *command) (M, error) {
	f, err := fileUpload(c)
	if err != nil {
		return nil, err
	}
	if err = c.match("C", f.Generation); err != nil {
		return nil, err
	}
	if f.Status != "reserved" && f.Status != "uploaded" {
		return nil, fail(409, "file_unavailable")
	}
	index := fileChunkIndex(str(c.target, "index"))
	if err = fileValidateChunk(f, index, c.input); err != nil {
		return nil, err
	}
	data, ok := c.http.Get(fileBodyKey).([]byte)
	if !ok || int64(len(data)) != num(c.input, "length") || fileDigest(data) != str(c.input, "sha256") {
		return nil, fail(422, "invalid_chunk")
	}
	var count int64
	var prior string
	err = c.tx.QueryRow(c.ctx, `SELECT count(*),coalesce(max(chunk_sha256) FILTER (WHERE chunk_index=$3),'')
		FROM work_file_chunks WHERE object_id=$1 AND upload_generation=$2`, f.ObjectID, f.Generation, index).Scan(&count, &prior)
	if err != nil {
		return nil, err
	}
	switch {
	case prior != "":
		if prior != str(c.input, "sha256") {
			return nil, fail(409, "chunk_conflict")
		}
	case count != index || f.Status != "reserved":
		return nil, fail(422, "chunk_out_of_order")
	default:
		if _, err = c.tx.Exec(c.ctx, `INSERT INTO work_file_chunks(object_id,upload_generation,chunk_index,content)
			VALUES ($1,$2,$3,$4)`, f.ObjectID, f.Generation, index, data); err != nil {
			return nil, fileDBError(err)
		}
		if count+1 == fileChunkCount(f.ByteSize) {
			if _, err = c.tx.Exec(c.ctx, `UPDATE work_files SET version=version+1,status='uploaded' WHERE id=$1`, f.ID); err != nil {
				return nil, fileDBError(err)
			}
		}
	}
	return M{"item_id": f.ItemID, "file_id": f.ID, "index": str(c.target, "index"), "upload_generation": f.Generation, "status": "stored"}, nil
}

func fileFinishInput(c *command, f *fileRecord) error {
	if !exact(c.input, "upload_generation") || num(c.input, "upload_generation") != f.Generation {
		return fail(422, "invalid_upload_generation")
	}
	return nil
}

func fileFinishRequest(c *command) (*fileRecord, error) {
	f, err := fileUpload(c)
	if err != nil {
		return nil, err
	}
	if err = c.match("U", f.Version); err != nil {
		return nil, err
	}
	return f, fileFinishInput(c, f)
}

func fileResult(f *fileRecord, status string) M {
	return M{"item_id": f.ItemID, "file_id": f.ID, "version": f.Version + 1, "status": status}
}

func fileCancel(c *command) (M, error) {
	f, err := fileFinishRequest(c)
	if err != nil {
		return nil, err
	}
	if err = fileCloseUpload(c, f, "canceled"); err != nil {
		return nil, err
	}
	return fileResult(f, "canceled"), nil
}

func fileComplete(c *command) (M, error) {
	f, err := fileFinishRequest(c)
	if err != nil {
		return nil, err
	}
	if f.Status != "uploaded" {
		return nil, fail(409, "upload_incomplete")
	}
	read, err := fileAccessObject(c, f, -1)
	if err != nil {
		return nil, err
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	if !read.valid {
		if err = fileCloseUpload(c, f, "rejected"); err != nil {
			return nil, err
		}
		return fileResult(f, "rejected"), nil
	}
	if !c.now.Before(f.UploadUntil) {
		return nil, fail(409, "file_unavailable")
	}
	_, err = c.tx.Exec(c.ctx, `UPDATE work_files SET status='scanning',version=version+1,
		scan_until=least($2::timestamptz+interval '15 minutes',expires_at) WHERE id=$1`, f.ID, c.now)
	if err != nil {
		return nil, fileDBError(err)
	}
	return fileResult(f, "scanning"), nil
}
