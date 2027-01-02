package collaboration

import (
	"time"

	"github.com/google/uuid"
)

func init() {
	for _, kind := range []string{"proposal.create", "proposal.withdraw", "proposal.decline", "proposal.preview", "proposal.adopt"} {
		nextAction(kind, proposalPerform, proposalGuard)
	}
	nextRead(sessionPath+"/file-proposals", "proposal_files", proposalList)
	nextRead(sessionPath+"/file-proposals/:proposal_id", "proposal_files", proposalDetail)
	nextRead(sessionPath+"/materials/:file_ref", "proposal_files", proposalMaterial)
	nextRead(sessionPath+"/input-status/:turn_id", "fresh_sessions", proposalStatus)
}

type proposalFile struct {
	upload, ref, media, digest string
	original, size             int64
	expires, checked           time.Time
	bytes                      []byte
}

func (m *proposalFile) view() M {
	return M{"file_ref": m.ref, "media_type": m.media, "size": m.size, "digest": m.digest, "expires_at": m.expires.UTC()}
}

func proposalGuard(c *command, result M) error {
	if result != nil {
		s, err := freshSession(c, false)
		if err != nil {
			return freshFailure(err)
		}
		author := c.kind == "proposal.create" || c.kind == "proposal.withdraw"
		if err = proposalAccess(c, s, author); err != nil {
			return err
		}
		pid := str(c.target, "proposal_id")
		if c.kind == "proposal.create" {
			pid = str(result, "proposal_id")
		}
		var current bool
		err = c.tx.QueryRow(c.ctx, `SELECT EXISTS(SELECT FROM work_session_proposals p JOIN work_session_proposal_scopes f ON f.proposal_id=p.id
			WHERE p.session_id=$1 AND p.id=$2 AND f.kind='files' AND ($3::text='' OR p.member_id::text=$3))`, s.ID, pid, s.Member).Scan(&current)
		if err != nil {
			return err
		}
		if !current {
			return sessionUnavailable()
		}
		return nil
	}
	_, err := proposalChange(c, false)
	return freshFailure(err)
}

func proposalPerform(c *command) (M, error) {
	out, err := proposalChange(c, true)
	return out, freshFailure(err)
}

func proposalChange(c *command, apply bool) (M, error) {
	s, err := freshSession(c, true)
	if err != nil {
		return nil, err
	}
	author := c.kind == "proposal.create" || c.kind == "proposal.withdraw"
	if err = proposalAccess(c, s, author); err != nil {
		return nil, err
	}
	if c.kind == "proposal.create" {
		return proposalCreate(c, s, apply)
	}
	p, err := freshGetProposal(c, s, str(c.target, "proposal_id"), "files")
	if err != nil {
		return nil, err
	}
	if err = c.match("Q", p.Version); err != nil {
		return nil, err
	}
	freshDeadline(c, p.Expires)
	if c.kind == "proposal.withdraw" || c.kind == "proposal.decline" {
		if !apply {
			return nil, nil
		}
		state := "revoked"
		if author {
			state = "withdrawn"
		}
		tag, err := c.tx.Exec(c.ctx, `UPDATE work_session_proposals SET state=$3,closed_at=clock_timestamp(),body=NULL
			WHERE id=$1 AND session_id=$2 AND state='pending' AND expires_at>clock_timestamp()`, p.ID, s.ID, state)
		if err != nil {
			return nil, err
		}
		if tag.RowsAffected() != 1 {
			return nil, sessionStale()
		}
		if err = s.advance(c, "changed", true); err != nil {
			return nil, err
		}
		return M{"closed": true}, nil
	}
	if err = sessionCheckTarget(c, s.Agent); err != nil {
		return nil, err
	}
	if err = freshFindHost(c, s, true, false); err != nil {
		return nil, err
	}
	a, err := freshCurrentAudience(c, s)
	if err != nil {
		return nil, err
	}
	files, err := proposalFiles(c, s, p, true, c.kind == "proposal.adopt" && apply)
	if err != nil {
		return nil, err
	}
	proof := &freshConfirmation{kind: "files", proposal: p.ID, until: p.Expires}
	for _, f := range files {
		proof.files = append(proof.files, f.view())
		if f.checked.Before(proof.until) {
			proof.until = f.checked
		}
	}
	proof.bindInput = func(c *command, s *sessionRecord, run uuid.UUID) error { return proposalBind(c, s, run, p, files) }
	return proof.commit(c, s, a, &sessionLaunch{body: p.Body, adopt: p, confirmation: proof}, apply)
}

func proposalCreate(c *command, s *sessionRecord, apply bool) (M, error) {
	if err := c.match("S", s.Revision); err != nil {
		return nil, err
	}
	body, refs := str(c.input, "text"), list(c.input, "file_refs")
	if str(c.input, "purpose") != "session_input" || len(refs) < 1 || len(refs) > 3 || !sessionPlain(body, 4000) {
		return nil, sessionInvalid()
	}
	if err := freshFindHost(c, s, true, false); err != nil {
		return nil, err
	}
	a, err := freshCurrentAudience(c, s)
	if err != nil {
		return nil, err
	}
	if a.pending != 0 || str(c.input, "audience_ref") != a.ref {
		return nil, sessionStale()
	}
	seen := map[string]bool{}
	files := make([]proposalFile, 0, len(refs))
	var raw, normalized int64
	end := c.now.Add(24 * time.Hour)
	for _, v := range refs {
		ref, _ := v.(string)
		if !isID(ref) || seen[ref] {
			return nil, sessionInvalid()
		}
		seen[ref] = true
		f := proposalFile{ref: ref}
		err = c.tx.QueryRow(c.ctx, `SELECT u.upload_id::text,u.media_type,u.size_bytes,u.normalized_size,u.normalized_digest,u.checked_until,u.expires_at
			FROM work_proposal_uploads u JOIN work_material_uses m ON m.upload_id=u.upload_id AND m.kind='upload' AND m.file_ref=u.file_ref
			WHERE u.file_ref=$1 AND u.session_id=$2 AND u.member_id=$3 AND u.user_id=$4 AND u.epoch=$5 AND u.generation=$6
			AND u.state='ready' AND u.policy_version=1 AND u.expires_at>clock_timestamp() AND u.checked_until>clock_timestamp()
			AND m.released_at IS NULL AND m.content IS NOT NULL AND m.digest=u.normalized_digest AND m.charged_bytes=u.normalized_size
			AND m.expires_at=u.expires_at AND m.checked_until=u.checked_until AND m.media_type=u.media_type AND m.purpose=u.purpose
			FOR UPDATE OF u,m`, ref, s.ID, s.Member, c.actor, c.epoch, s.scope.generation).
			Scan(&f.upload, &f.media, &f.original, &f.size, &f.digest, &f.checked, &f.expires)
		if err != nil {
			return nil, err
		}
		raw += f.original
		normalized += f.size
		if raw > fileMaxBytes || normalized > fileMaxBytes {
			return nil, fail(413, "file_limit")
		}
		if f.checked.Before(end) {
			end = f.checked
		}
		freshDeadline(c, f.expires)
		files = append(files, f)
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	if !c.now.Before(end) {
		return nil, sessionStale()
	}
	if err = freshFinal(c); err != nil {
		return nil, err
	}
	if !apply {
		return nil, nil
	}
	pid := id()
	_, err = c.tx.Exec(c.ctx, `INSERT INTO work_session_proposals(id,session_id,member_id,proposer_id,epoch,member_version,body,created_at,expires_at)
		VALUES($1,$2,$3,$4,$5,3,$6,$7,$8)`, pid, s.ID, s.Member, c.actor, c.epoch, body, c.now, end)
	if err != nil {
		return nil, err
	}
	if err = freshProposalScope(c, s, pid, "files"); err != nil {
		return nil, err
	}
	for i, f := range files {
		_, err = c.tx.Exec(c.ctx, `UPDATE work_proposal_uploads SET state='proposed',revision=revision+1,expires_at=$2 WHERE upload_id=$1`, f.upload, end)
		if err != nil {
			return nil, err
		}
		_, err = c.tx.Exec(c.ctx, `INSERT INTO work_proposal_files(proposal_id,session_id,generation,ordinal,upload_id,file_ref,media_type,size_bytes,digest,checked_until)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`, pid, s.ID, s.scope.generation, i+1, f.upload, f.ref, f.media, f.size, f.digest, f.checked)
		if err != nil {
			return nil, err
		}
	}
	if err = s.advance(c, "proposed", true); err != nil {
		return nil, err
	}
	return M{"proposal_id": pid, "revision": "Q1"}, nil
}

func proposalFiles(c *command, s *sessionRecord, p *sessionProposal, write, content bool) ([]proposalFile, error) {
	lock := " FOR SHARE OF u,m"
	if write {
		lock = " FOR UPDATE OF u,m"
	}
	rows, err := c.tx.Query(c.ctx, `SELECT f.ordinal,f.upload_id::text,f.file_ref::text,f.media_type,u.size_bytes,f.size_bytes,f.digest,f.checked_until,u.expires_at,
			CASE WHEN $5::boolean THEN m.content END,
			u.state='proposed' AND u.member_id=$3 AND u.session_id=$2 AND u.user_id=$4 AND u.generation=$6 AND u.policy_version=1 AND u.purpose='session_input'
			AND u.expires_at>clock_timestamp() AND u.checked_until>clock_timestamp() AND u.checked_until=f.checked_until
			AND u.normalized_digest=f.digest AND u.normalized_size=f.size_bytes AND u.media_type=f.media_type AND u.file_ref=f.file_ref
			AND m.released_at IS NULL AND m.content IS NOT NULL AND m.file_ref=f.file_ref AND m.digest=f.digest AND m.charged_bytes=f.size_bytes
			AND m.media_type=f.media_type AND m.expires_at=u.expires_at AND m.checked_until=u.checked_until AND m.policy_version=1 AND m.purpose=u.purpose
			AND m.digest=encode(sha256(m.content),'hex') AND octet_length(m.content)=f.size_bytes
		FROM work_proposal_files f JOIN work_proposal_uploads u ON u.upload_id=f.upload_id
		JOIN work_material_uses m ON m.upload_id=f.upload_id AND m.kind='upload'
		WHERE f.proposal_id=$1 AND f.session_id=$2 AND f.generation=$6 ORDER BY f.ordinal`+lock, p.ID, s.ID, p.Member, p.Author, content, s.scope.generation)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var files []proposalFile
	var raw, normalized int64
	for rows.Next() {
		var f proposalFile
		var ordinal int
		var active bool
		if err = rows.Scan(&ordinal, &f.upload, &f.ref, &f.media, &f.original, &f.size, &f.digest, &f.checked, &f.expires, &f.bytes, &active); err != nil {
			return nil, err
		}
		raw += f.original
		normalized += f.size
		if !active || !p.Expires.Equal(f.expires) || ordinal != len(files)+1 || ordinal > 3 || f.original <= 0 || f.size <= 0 || raw > fileMaxBytes || normalized > fileMaxBytes {
			return nil, sessionStale()
		}
		if content && (int64(len(f.bytes)) != f.size || fileDigest(f.bytes) != f.digest) {
			return nil, sessionStale()
		}
		files = append(files, f)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if len(files) == 0 {
		return nil, sessionStale()
	}
	return files, nil
}

func proposalBind(c *command, s *sessionRecord, run uuid.UUID, p *sessionProposal, files []proposalFile) error {
	if _, err := c.tx.Exec(c.ctx, `SELECT 1 FROM work_file_limits WHERE singleton FOR UPDATE`); err != nil {
		return err
	}
	if err := c.resample(); err != nil {
		return err
	}
	if err := freshFinal(c); err != nil {
		return err
	}
	start := c.now
	if len(files) < 1 || len(files) > 3 {
		return sessionStale()
	}
	for _, f := range files {
		tag, err := c.tx.Exec(c.ctx, `UPDATE work_proposal_uploads SET state='closed',revision=revision+1,closed_at=clock_timestamp()
			WHERE upload_id=$1 AND file_ref=$2 AND state='proposed' AND expires_at>clock_timestamp() AND checked_until>clock_timestamp()`, f.upload, f.ref)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return sessionStale()
		}
	}
	_, err := c.tx.Exec(c.ctx, `INSERT INTO work_input_claims(run_id) VALUES($1)`, run)
	if err != nil {
		return err
	}
	record := func(index int, f proposalFile, kind string) error {
		lifetime := 24 * time.Hour
		if kind == "copy" {
			lifetime = 7 * 24 * time.Hour
		}
		expiry := start.Add(lifetime)
		if f.checked.Before(expiry) {
			expiry = f.checked
		}
		if !start.Before(expiry) {
			return sessionStale()
		}
		_, err := c.tx.Exec(c.ctx, `INSERT INTO work_material_uses(session_id,generation,account_id,epoch,upload_id,file_ref,run_id,ordinal,kind,
			media_type,charged_bytes,digest,content,created_at,expires_at,checked_until)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)`, s.ID, s.scope.generation, s.Owner, s.OwnerEpoch,
			nullableID(f.upload), nullableID(f.ref), run, index, kind, f.media, f.size, f.digest, f.bytes, start, expiry, f.checked)
		return err
	}
	body := []byte(p.Body)
	if err = record(0, proposalFile{media: "text/plain", bytes: body, size: int64(len(body)), digest: fileDigest(body), checked: start.Add(24 * time.Hour)}, "input"); err != nil {
		return err
	}
	for i, f := range files {
		if err = record(i+1, f, "input"); err != nil {
			return err
		}
		if err = record(i+1, f, "copy"); err != nil {
			return err
		}
	}
	return nil
}
