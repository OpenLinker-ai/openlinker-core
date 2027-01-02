package collaboration

import (
	"context"
	"crypto/hmac"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	filePreparedKey  = "collaboration.file.prepared"
	fileDownloadPath = "/items/:item_id/deliveries/:delivery_id/files/:file_id/chunks/:index"
)

type filePreparation struct {
	deployment, actor, kind       string
	incarnation, modeEpoch, epoch int64
	objects                       map[string]fileObjectRead
	decision                      fileDecisionProofs
}

type fileObjectRead struct {
	proof fileWitness
	index int64
	data  []byte
	valid bool
}

func filePrepared(c *command) *filePreparation {
	if c.http == nil {
		return nil
	}
	p, _ := c.http.Get(filePreparedKey).(*filePreparation)
	return p
}

func prepareFileAccess(c *command) {
	switch c.kind {
	case fileDownloadPath, "file.complete", "review.decide", "round.vote":
	default:
		return
	}
	p := &filePreparation{objects: make(map[string]fileObjectRead)}
	c.http.Set(filePreparedKey, p)
	if c.cfg == nil || !c.cfg.WorkItemsOn() || c.cfg.WorkExtension("files") == "disabled" ||
		len(c.query) != 0 || !isID(str(c.target, "item_id")) {
		return
	}
	ctx, cancel := context.WithTimeout(c.ctx, fileStorageTimeout)
	defer cancel()
	probe := *c
	probe.ctx = ctx
	var records []*fileRecord
	if err := pgx.BeginFunc(ctx, c.pool, func(tx pgx.Tx) error {
		probe.tx = tx
		var err error
		records, err = fileCandidates(&probe)
		return err
	}); err != nil || len(records) == 0 || len(records) > fileMaxCount {
		return
	}
	p.deployment, p.actor, p.kind = probe.deployment, probe.actor, probe.kind
	p.incarnation, p.modeEpoch, p.epoch = probe.incarnation, probe.modeEpoch, probe.epoch
	for _, f := range records {
		index := int64(-1)
		if c.kind == fileDownloadPath {
			index = fileChunkIndex(str(c.target, "index"))
			if f.ID != str(c.target, "file_id") || fileChunkLength(f.ByteSize, index) == 0 {
				continue
			}
		}
		if f.Status != "uploaded" && f.availability(probe.now) != "available" {
			continue
		}
		read, err := fileReadObject(ctx, c.pool, f, index)
		if err != nil {
			return
		}
		p.objects[f.ID] = read
	}
}

func fileCandidates(c *command) ([]*fileRecord, error) {
	if err := c.loadMode("", false); err != nil {
		return nil, err
	}
	if c.mode != "on" && c.mode != "drain" || c.feature("files") == "disabled" {
		return nil, nil
	}
	if err := c.authenticate(); err != nil {
		return nil, err
	}
	if c.kind != fileDownloadPath {
		if !c.enabled(c.action) {
			return nil, nil
		}
		o, err := scanOperation(c.tx.QueryRow(c.ctx, operationSelect+" AND key_digest=$5 AND state='open' AND admit_until>$4",
			c.realm, c.actor, c.epoch, c.now, c.digest("key", c.rawKey)))
		if err != nil {
			return nil, err
		}
		if o.Kind != c.kind || o.ModeEpoch != c.modeEpoch || o.Incarnation != c.incarnation ||
			o.ItemID != str(c.target, "item_id") || !hmac.Equal([]byte(o.Fingerprint), []byte(c.binding())) {
			return nil, nil
		}
		c.termID = o.TermID
	}
	i := &item{ID: str(c.target, "item_id")}
	err := c.tx.QueryRow(c.ctx, `SELECT state,next_version,frozen_at IS NOT NULL,body_until,cleared_at
		FROM work_items WHERE id=$1`, i.ID).Scan(&i.State, &i.NextVersion, &i.Frozen, &i.BodyUntil, &i.ClearedAt)
	if err != nil || i.cleared(c.now) {
		return nil, err
	}
	if err = c.reloadTerms(i); err != nil {
		return nil, err
	}
	if c.kind == "file.complete" {
		lead := c.mine(i, "L")
		if lead == nil || lead.ID != c.termID || i.Frozen || i.State != "working" {
			return nil, nil
		}
		f, err := fileOwned(c, i, lead, str(c.target, "file_id"), false)
		if err != nil || f.stage(c.now) != "uploaded" || f.TargetVersion != i.NextVersion || c.match("U", f.Version) != nil ||
			!exact(c.input, "upload_generation") || num(c.input, "upload_generation") != f.Generation {
			return nil, err
		}
		return []*fileRecord{f}, nil
	}
	q, err := c.reviewLookup(i, c.target, false)
	if err != nil {
		return nil, err
	}
	if c.kind != fileDownloadPath && (i.Frozen || i.State != "review" || q.status != "pending" || !q.canDecide() ||
		q.myTerm != c.termID || q.round != "" && q.seatVersion != 1 || str(obj(c.input, "base"), "delivery_id") != q.delivery) {
		return nil, nil
	}
	return fileBound(c, i, q.delivery)
}

func fileReadObject(ctx context.Context, pool *pgxpool.Pool, f *fileRecord, index int64) (fileObjectRead, error) {
	r := fileObjectRead{index: index}
	var at time.Time
	var err error
	if index < 0 {
		at, r.valid, err = fileInspectStorage(ctx, pool, f.ID, f.ObjectID, f.Generation, f.SHA256)
	} else {
		ctx, cancel := context.WithTimeout(ctx, fileStorageTimeout)
		defer cancel()
		var digest string
		err = pool.QueryRow(ctx, `SELECT clock_timestamp(),content,chunk_sha256 FROM work_file_chunks
			WHERE object_id=$1 AND upload_generation=$2 AND chunk_index=$3`, f.ObjectID, f.Generation, index).Scan(&at, &r.data, &digest)
		r.valid = int64(len(r.data)) == fileChunkLength(f.ByteSize, index) && fileDigest(r.data) == digest
	}
	if err != nil || !r.valid && f.Status != "uploaded" {
		clear(r.data)
		return fileObjectRead{}, fail(503, "file_storage_unavailable")
	}
	r.proof = f.witness(at)
	return r, nil
}

func fileAccessObject(c *command, f *fileRecord, index int64) (fileObjectRead, error) {
	p := filePrepared(c)
	if p == nil {
		if c.realm == "work" || c.realm == "next" {
			return fileObjectRead{}, fail(503, "file_storage_unavailable")
		}
		return fileReadObject(c.ctx, c.pool, f, index)
	}
	r, found := p.objects[f.ID]
	if !found || p.deployment != c.deployment || p.incarnation != c.incarnation || p.modeEpoch != c.modeEpoch ||
		p.actor != c.actor || p.epoch != c.epoch || p.kind != c.kind || r.index != index || !r.proof.matches(f) ||
		c.now.Before(r.proof.start) || !c.now.Before(r.proof.start.Add(fileProofDuration)) {
		return fileObjectRead{}, fail(503, "file_storage_unavailable")
	}
	return r, nil
}
