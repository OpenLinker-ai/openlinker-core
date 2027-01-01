package collaboration

import (
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

func init() {
	for _, kind := range []string{"proposal.reserve", "proposal.chunk", "proposal.complete", "proposal.cancel"} {
		nextAction(kind, proposalUploadPerform, proposalUploadGuard)
	}
	nextPreflight("proposal.complete", proposalInspect)
	nextRead("/proposal-uploads/:upload_id", "proposal_files", proposalUploadView)
}

type proposalUpload struct {
	id, member, state, media, digest, file string
	size, generation, revision             int64
	expires                                time.Time
}

func proposalAccess(c *command, s *sessionRecord, author bool) error {
	if s.scope == nil || !s.scope.files || s.scope.state != "sealed" {
		return sessionUnavailable()
	}
	if !author {
		if s.Role != "owner" {
			return sessionUnavailable()
		}
		return nil
	}
	if s.Role != "proposer" || !isID(s.Member) || c.termID != "" && c.termID != s.Member {
		return sessionUnavailable()
	}
	c.bind("", s.Member)
	return nil
}

func proposalUploadLoad(c *command, write bool) (*sessionRecord, *proposalUpload, error) {
	uid := str(c.target, "upload_id")
	if !isID(uid) {
		return nil, nil, sessionUnavailable()
	}
	var sid string
	if err := c.tx.QueryRow(c.ctx, `SELECT session_id::text FROM work_proposal_uploads WHERE upload_id=$1 AND user_id=$2 AND epoch=$3`, uid, c.actor, c.epoch).Scan(&sid); err != nil {
		return nil, nil, err
	}
	s, err := sessionLoad(c, sid, write, false)
	if err != nil {
		return nil, nil, err
	}
	if err = proposalAccess(c, s, true); err != nil {
		return nil, nil, err
	}
	lock := " FOR SHARE"
	if write {
		lock = " FOR UPDATE"
	}
	u := &proposalUpload{id: uid}
	err = c.tx.QueryRow(c.ctx, `SELECT member_id::text,state,media_type,digest,size_bytes,generation,revision,expires_at,coalesce(file_ref::text,'')
		FROM work_proposal_uploads WHERE upload_id=$1 AND session_id=$2 AND member_id=$3 AND user_id=$4 AND epoch=$5`+lock, uid, s.ID, s.Member, c.actor, c.epoch).
		Scan(&u.member, &u.state, &u.media, &u.digest, &u.size, &u.generation, &u.revision, &u.expires, &u.file)
	if err != nil {
		return nil, nil, err
	}
	if err = c.resample(); err != nil {
		return nil, nil, err
	}
	return s, u, nil
}

func proposalUploadGuard(c *command, result M) error {
	if result != nil {
		if c.kind == "proposal.reserve" {
			c.target = M{"upload_id": str(result, "upload_id")}
		}
		_, _, err := proposalUploadLoad(c, false)
		return freshFailure(err)
	}
	_, err := proposalUploadChange(c, false)
	return freshFailure(err)
}

func proposalUploadPerform(c *command) (M, error) {
	out, err := proposalUploadChange(c, true)
	return out, freshFailure(err)
}

func proposalUploadChange(c *command, apply bool) (M, error) {
	if c.kind == "proposal.reserve" {
		return proposalReserve(c, apply)
	}
	s, u, err := proposalUploadLoad(c, true)
	if err != nil {
		return nil, err
	}
	if c.kind != "proposal.chunk" {
		if err = c.match("U", u.revision); err != nil {
			return nil, err
		}
	}
	if c.kind == "proposal.cancel" {
		if u.state != "uploading" && u.state != "ready" {
			return nil, sessionStale()
		}
		if !apply {
			return nil, nil
		}
		_, err = c.tx.Exec(c.ctx, `UPDATE work_proposal_uploads SET state='closed',revision=revision+1,closed_at=clock_timestamp() WHERE upload_id=$1`, u.id)
		return M{"closed": true}, err
	}
	if u.state != "uploading" || u.generation != s.scope.generation {
		return nil, sessionStale()
	}
	if err = freshFindHost(c, s, true, false); err != nil {
		return nil, err
	}
	if !c.now.Before(u.expires) {
		return nil, sessionStale()
	}
	if _, err = freshCurrentAudience(c, s); err != nil {
		return nil, err
	}
	freshDeadline(c, u.expires)
	if c.kind == "proposal.chunk" {
		return u.chunk(c, apply)
	}
	return u.complete(c, apply)
}

func proposalReserve(c *command, apply bool) (M, error) {
	s, err := freshSession(c, true)
	if err != nil {
		return nil, err
	}
	if err = proposalAccess(c, s, true); err != nil {
		return nil, err
	}
	if err = c.match("S", s.Revision); err != nil {
		return nil, err
	}
	d := obj(c.input, "descriptor")
	media, size, digest := str(d, "media_type"), num(d, "size"), str(d, "digest")
	if !exact(d, "media_type", "size", "digest", "audience_ref", "purpose") || str(d, "purpose") != "session_input" ||
		media != "text/plain" && media != "image/png" || !fileHashAllowed(digest) || size <= 0 {
		return nil, sessionInvalid()
	}
	if size > fileMaxBytes {
		return nil, fail(413, "file_limit")
	}
	a, err := freshCurrentAudience(c, s)
	if err != nil {
		return nil, err
	}
	if a.pending != 0 || str(d, "audience_ref") != a.ref {
		return nil, sessionStale()
	}
	if err = freshFindHost(c, s, true, false); err != nil {
		return nil, err
	}
	if !apply {
		return nil, nil
	}
	uid := id()
	expiry := c.now.Add(30 * time.Minute)
	_, err = c.tx.Exec(c.ctx, `INSERT INTO work_proposal_uploads(upload_id,session_id,member_id,user_id,epoch,generation,media_type,size_bytes,digest,created_at,expires_at)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`, uid, s.ID, s.Member, c.actor, c.epoch, s.scope.generation, media, size, digest, c.now, expiry)
	freshDeadline(c, expiry)
	return M{"upload_id": uid, "expires_at": expiry}, err
}

func (u *proposalUpload) chunk(c *command, apply bool) (M, error) {
	index := fileChunkIndex(str(c.target, "index"))
	length := fileChunkLength(u.size, index)
	d := obj(c.input, "descriptor")
	digest := str(d, "digest")
	if index < 0 || length <= 0 || !exact(d, "offset", "size", "digest") || num(d, "size") != length || num(d, "offset") != index*fileChunkBytes || !fileHashAllowed(digest) {
		return nil, sessionInvalid()
	}
	var old string
	err := c.tx.QueryRow(c.ctx, `SELECT digest FROM work_proposal_chunks WHERE upload_id=$1 AND chunk_index=$2`, u.id, index).Scan(&old)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	if old != "" && old != digest {
		return nil, sessionStale()
	}
	if c.condition != "C1" && (old == "" || c.condition != "C2") {
		return nil, sessionStale()
	}
	if !apply {
		return nil, nil
	}
	if int64(len(c.nextBinary)) != length || fileDigest(c.nextBinary) != digest {
		return nil, sessionInvalid()
	}
	if old == "" {
		if _, err = c.tx.Exec(c.ctx, `INSERT INTO work_proposal_chunks(upload_id,chunk_index,content,digest) VALUES($1,$2,$3,$4)`, u.id, index, c.nextBinary, digest); err != nil {
			return nil, err
		}
		if _, err = c.tx.Exec(c.ctx, `UPDATE work_proposal_uploads SET revision=revision+1 WHERE upload_id=$1`, u.id); err != nil {
			return nil, err
		}
	}
	return M{"received": true}, nil
}

func (u *proposalUpload) complete(c *command, apply bool) (M, error) {
	if str(c.input, "digest") != u.digest {
		return nil, sessionStale()
	}
	var count, size int64
	if err := c.tx.QueryRow(c.ctx, `SELECT count(*),coalesce(sum(octet_length(content)),0) FROM work_proposal_chunks WHERE upload_id=$1`, u.id).Scan(&count, &size); err != nil {
		return nil, err
	}
	if count != fileChunkCount(u.size) || size != u.size {
		return nil, sessionStale()
	}
	if !apply {
		return nil, nil
	}
	chk, _ := c.metadata["proposal_checked"].(*proposalChecked)
	if chk == nil || chk.upload != u.id || chk.digest != u.digest || chk.revision != u.revision || chk.media != u.media {
		return nil, sessionStale()
	}
	if chk.rejection != nil {
		return nil, chk.rejection
	}
	if len(chk.content) == 0 || len(chk.content) > fileMaxBytes {
		return nil, fail(413, "file_limit")
	}
	if err := c.resample(); err != nil {
		return nil, err
	}
	ref, dig := id(), fileDigest(chk.content)
	until := c.now.Add(8 * 24 * time.Hour)
	expiry := c.now.Add(30 * time.Minute)
	tag, err := c.tx.Exec(c.ctx, `UPDATE work_material_uses SET content=$2,digest=$3,charged_bytes=$4,file_ref=$5,checked_until=$6
		WHERE upload_id=$1 AND kind='upload' AND file_ref IS NULL AND released_at IS NULL AND expires_at>clock_timestamp()`,
		u.id, chk.content, dig, len(chk.content), ref, until)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != 1 {
		return nil, sessionStale()
	}
	_, err = c.tx.Exec(c.ctx, `UPDATE work_proposal_uploads SET state='ready',revision=revision+1,file_ref=$2,normalized_size=$3,
		normalized_digest=$4,ready_at=$5,checked_until=$6,expires_at=$7 WHERE upload_id=$1`, u.id, ref, len(chk.content), dig, c.now, until, expiry)
	return M{"file_ref": ref}, err
}

func proposalUploadView(c *command) (M, error) {
	if err := sessionQuery(c); err != nil {
		return nil, err
	}
	s, u, err := proposalUploadLoad(c, false)
	if err != nil {
		return nil, err
	}
	var received []int32
	if err = c.tx.QueryRow(c.ctx, `SELECT coalesce(array_agg(chunk_index ORDER BY chunk_index),'{}') FROM work_proposal_chunks WHERE upload_id=$1`, u.id).Scan(&received); err != nil {
		return nil, err
	}
	allowed := []string{}
	if u.state == "uploading" || u.state == "ready" {
		allowed = append(allowed, "proposal.cancel")
	}
	chunks := []M{}
	if u.state == "uploading" {
		done := map[int64]bool{}
		for _, n := range received {
			done[int64(n)] = true
		}
		for i := int64(0); i < fileChunkCount(u.size); i++ {
			v := "C1"
			if done[i] {
				v = "C2"
			}
			chunks = append(chunks, M{"index": i, "size": fileChunkLength(u.size, i), "offset": i * fileChunkBytes, "revision": v, "received": done[i]})
		}
	}
	if u.generation == s.scope.generation && c.now.Before(u.expires) && c.nextMode("proposal_files") == "on" {
		switch u.state {
		case "uploading":
			if len(received) == len(chunks) {
				allowed = append(allowed, "proposal.complete")
			} else {
				allowed = append(allowed, "proposal.chunk")
			}
		case "ready":
			allowed = append(allowed, "proposal.create")
		}
	}
	return M{"upload_id": u.id, "session_id": s.ID, "state": u.state, "revision": sessionVersion("U", u.revision), "media_type": u.media,
		"file_ref": nullableID(u.file), "size": u.size, "digest": u.digest, "expires_at": u.expires.UTC(), "chunks": chunks, "allowed": allowed}, nil
}
