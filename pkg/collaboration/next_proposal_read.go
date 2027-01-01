package collaboration

import (
	"time"
)

func proposalAvailable(c *command, s *sessionRecord) bool {
	return s.scope != nil && s.scope.files && s.scope.state == "sealed" && !s.scope.closed && s.State == "active" && c.nextMode("proposal_files") != "disabled"
}

func proposalAllowed(c *command, s *sessionRecord, send bool) []string {
	if !proposalAvailable(c, s) {
		return []string{}
	}
	if s.Role == "proposer" {
		return []string{"proposal.withdraw"}
	}
	if s.Role != "owner" {
		return []string{}
	}
	out := []string{"proposal.decline"}
	if send {
		out = append(out, "proposal.preview", "proposal.adopt")
	}
	return out
}

func proposalCanAdopt(c *command, s *sessionRecord) bool {
	return s.Role == "owner" && c.nextMode("proposal_files") == "on" && sessionCheckTarget(c, s.Agent) == nil && freshFindHost(c, s, true, false) == nil
}

func proposalList(c *command) (M, error) {
	if err := sessionQuery(c, "limit", "cursor"); err != nil {
		return nil, err
	}
	s, err := freshSession(c, false)
	if err != nil {
		return nil, err
	}
	if !proposalAvailable(c, s) {
		return nil, sessionUnavailable()
	}
	if s.Role == "observer" {
		return c.page([]M{})
	}
	if _, err = freshCurrentAudience(c, s); err != nil {
		return nil, err
	}
	allowed := proposalAllowed(c, s, proposalCanAdopt(c, s))
	rows, err := c.tx.Query(c.ctx, `SELECT p.id::text,p.member_id::text,p.expires_at FROM work_session_proposals p
		JOIN work_session_proposal_scopes ps ON ps.session_id=p.session_id AND ps.proposal_id=p.id AND ps.kind='files' AND ps.generation=$2
		JOIN work_session_members m ON m.id=p.member_id AND m.session_id=p.session_id AND m.status='active' AND m.role='proposer'
			AND m.user_id=p.proposer_id AND m.epoch=p.epoch AND m.version=p.member_version
		WHERE p.session_id=$1 AND ($3::text='' OR p.member_id::text=$3) AND p.state='pending' AND p.expires_at>clock_timestamp()
		ORDER BY p.created_at,p.id`, s.ID, s.scope.generation, s.Member)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []M{}
	for rows.Next() {
		var pid, member string
		var expires time.Time
		if err = rows.Scan(&pid, &member, &expires); err != nil {
			return nil, err
		}
		items = append(items, M{"id": pid, "row": M{"proposal_id": pid, "session_id": s.ID, "member_id": member, "kind": "files", "revision": "Q1", "expires_at": expires.UTC(), "allowed": allowed}})
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	page, err := c.page(items)
	if err != nil {
		return nil, err
	}
	selected := page["items"].([]M)
	for i, r := range selected {
		selected[i] = obj(r, "row")
	}
	return page, nil
}

func proposalDetail(c *command) (M, error) {
	if err := sessionQuery(c); err != nil {
		return nil, err
	}
	s, err := freshSession(c, false)
	if err != nil {
		return nil, err
	}
	if !proposalAvailable(c, s) || s.Role == "observer" {
		return nil, sessionUnavailable()
	}
	a, err := freshCurrentAudience(c, s)
	if err != nil {
		return nil, err
	}
	p, err := freshGetProposal(c, s, str(c.target, "proposal_id"), "files")
	if err != nil {
		return nil, err
	}
	files, err := proposalFiles(c, s, p, false, false)
	if err != nil {
		return nil, err
	}
	allowed := proposalAllowed(c, s, proposalCanAdopt(c, s))
	items := []M{}
	for _, f := range files {
		items = append(items, f.view())
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	if !c.now.Before(p.Expires) {
		return nil, sessionUnavailable()
	}
	return M{"proposal_id": p.ID, "session_id": s.ID, "member_id": p.Member, "kind": "files", "revision": "Q1", "expires_at": p.Expires.UTC(), "allowed": allowed,
		"text": p.Body, "purpose": "session_input", "audience_ref": a.ref, "files": items}, nil
}

func proposalMaterial(c *command) (M, error) {
	if err := sessionQuery(c); err != nil {
		return nil, err
	}
	s, err := freshSession(c, false)
	if err != nil {
		return nil, err
	}
	ref := str(c.target, "file_ref")
	if !proposalAvailable(c, s) || !isID(ref) {
		return nil, sessionUnavailable()
	}
	if _, err = freshCurrentAudience(c, s); err != nil {
		return nil, err
	}
	var media, digest string
	var raw []byte
	var size int64
	var expiry time.Time
	err = c.tx.QueryRow(c.ctx, `SELECT m.media_type,m.digest,m.content,m.charged_bytes,m.expires_at
		FROM work_material_uses m JOIN work_proposal_uploads u ON u.upload_id=m.upload_id AND u.file_ref=m.file_ref
		    AND u.generation=m.generation AND u.session_id=m.session_id AND u.normalized_digest=m.digest AND u.normalized_size=m.charged_bytes
		    AND u.checked_until=m.checked_until AND u.media_type=m.media_type
		JOIN work_accounts a ON a.user_id=u.user_id AND a.epoch=u.epoch AND a.eligible AND a.pilot AND NOT a.erased
		LEFT JOIN work_proposal_files f ON f.upload_id=u.upload_id AND f.file_ref=u.file_ref AND f.session_id=u.session_id AND f.generation=u.generation
		LEFT JOIN work_session_proposals p ON p.id=f.proposal_id AND p.member_id=u.member_id AND p.session_id=u.session_id
		WHERE m.session_id=$1 AND m.file_ref=$2 AND m.released_at IS NULL AND m.content IS NOT NULL AND m.policy_version=1
		    AND m.expires_at>clock_timestamp() AND m.checked_until>clock_timestamp() AND m.purpose='session_input' AND (
		    m.kind='upload' AND m.generation=$3 AND m.expires_at=u.expires_at AND (
		        u.state='ready' AND u.user_id=$4 AND u.epoch=$5 AND u.member_id::text=$6 OR
		        u.state='proposed' AND p.state='pending' AND p.expires_at>clock_timestamp()
		          AND ($7::boolean OR u.user_id=$4 AND u.epoch=$5 AND u.member_id::text=$6))
		    OR m.kind='copy' AND p.state='adopted' AND u.state='closed' AND EXISTS(
		        SELECT FROM work_session_executions e JOIN work_session_turns t ON t.id=e.turn_id AND t.proposal_id=p.id
		        JOIN work_fixed_audiences b ON b.session_id=e.session_id AND b.generation=e.generation
		        WHERE e.run_id=m.run_id AND e.session_id=m.session_id AND e.kind='files' AND e.generation=m.generation
		        AND ($7::boolean OR b.members @> jsonb_build_array(jsonb_build_object('member_id',$6::text,'user_id',$4::uuid::text,'epoch',$5::bigint,'version',3)))
		    )) FOR SHARE OF m,u,a`, s.ID, ref, s.scope.generation, c.actor, c.epoch, s.Member, s.Role == "owner").Scan(&media, &digest, &raw, &size, &expiry)
	if err != nil {
		return nil, err
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	if !c.now.Before(expiry) || size <= 0 || size > fileMaxBytes || int64(len(raw)) != size || fileDigest(raw) != digest {
		return nil, sessionUnavailable()
	}
	return M{"file_ref": ref, "media_type": media, "size": size, "digest": digest, "data_base64": raw, "expires_at": expiry.UTC()}, nil
}

func proposalStatus(c *command) (M, error) {
	if err := sessionQuery(c); err != nil {
		return nil, err
	}
	s, err := freshSession(c, false)
	if err != nil {
		return nil, err
	}
	turn := str(c.target, "turn_id")
	if !isID(turn) {
		return nil, sessionUnavailable()
	}
	var run, kind string
	var active, revoked, bound, started, leased bool
	err = c.tx.QueryRow(c.ctx, `SELECT e.run_id::text,e.kind,r.status='running',e.revoked_at IS NOT NULL OR r.cancel_requested_at IS NOT NULL,
		    e.attempt_id IS NOT NULL OR r.active_attempt_id IS NOT NULL,e.started_at IS NOT NULL,coalesce(a.lease_expires_at>clock_timestamp() AND a.finished_at IS NULL,false)
		FROM work_session_executions e JOIN work_session_turns t ON t.id=e.turn_id AND t.run_id=e.run_id AND t.session_id=e.session_id
		JOIN runs r ON r.id=e.run_id AND r.user_id=$3 AND r.agent_id=$4
		JOIN work_fixed_audiences b ON b.session_id=e.session_id AND b.generation=e.generation
		LEFT JOIN run_attempts a ON a.id=e.attempt_id AND a.run_id=e.run_id
		WHERE e.session_id=$1 AND e.turn_id=$2 AND ($5::boolean OR b.members @> jsonb_build_array(jsonb_build_object(
			'member_id',$6::text,'user_id',$7::text,'epoch',$8::bigint,'version',3)))`, s.ID, turn, s.Owner, s.Agent, s.Role == "owner", s.Member, c.actor, c.epoch).
		Scan(&run, &kind, &active, &revoked, &bound, &started, &leased)
	if err != nil {
		return nil, err
	}
	out := M{"session_id": s.ID, "turn_id": turn, "run_id": nil, "items": []M{}, "state": "confirmed"}
	if s.Role == "owner" {
		out["run_id"] = run
	}
	if kind != "files" {
		switch {
		case !active:
			out["state"] = "terminal"
		case started:
			out["state"] = "received"
		case bound:
			out["state"] = "unknown"
		case revoked:
			out["state"] = "withheld"
		}
		return out, nil
	}
	if !proposalAvailable(c, s) {
		return nil, sessionUnavailable()
	}
	var withheld, verified bool
	err = c.tx.QueryRow(c.ctx, `SELECT withheld_at IS NOT NULL,verified_at IS NOT NULL FROM work_input_claims WHERE run_id=$1`, run).Scan(&withheld, &verified)
	if err != nil {
		return nil, err
	}
	rows, err := c.tx.Query(c.ctx, `SELECT u.ordinal,u.media_type,u.charged_bytes,coalesce(b.file_ref::text,''),
			u.released_at IS NOT NULL OR u.expires_at<=clock_timestamp(),
			coalesce(sum(g.byte_length) FILTER(WHERE g.acknowledged_at IS NOT NULL),0),coalesce(sum(g.byte_length),0)
		FROM work_material_uses u LEFT JOIN work_input_ranges g ON g.input_ref=u.input_ref
		LEFT JOIN work_material_uses b ON b.run_id=u.run_id AND b.kind='copy' AND b.ordinal=u.ordinal AND b.file_ref=u.file_ref
		    AND b.released_at IS NULL AND b.expires_at>clock_timestamp() AND b.checked_until>clock_timestamp()
		WHERE u.run_id=$1 AND u.kind='input' GROUP BY u.input_ref,b.file_ref ORDER BY u.ordinal`, run)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []M{}
	unknown, transferring, pending := false, false, false
	for rows.Next() {
		var index int
		var media, ref string
		var size, confirmed, authorized int64
		var expired bool
		if err = rows.Scan(&index, &media, &size, &ref, &expired, &confirmed, &authorized); err != nil {
			return nil, err
		}
		if index != len(items) || authorized > size || confirmed > authorized {
			return nil, fail(503, "input_status_unavailable")
		}
		state := "confirmed"
		switch {
		case confirmed == size:
			state = "received"
		case authorized > confirmed && (revoked || withheld || expired || !leased || !active):
			state = "unknown"
			unknown = true
		case revoked || withheld || expired || !active:
			state = "withheld"
		case authorized > 0:
			state = "transferring"
		}
		transferring = transferring || authorized > 0
		pending = pending || confirmed != size
		items = append(items, M{"index": index, "media_type": media, "file_ref": nullableID(ref), "size": size, "confirmed_bytes": confirmed, "authorized_bytes": authorized, "state": state})
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if len(items) < 2 || len(items) > 4 {
		return nil, fail(503, "input_status_unavailable")
	}
	out["items"] = items
	switch {
	case unknown:
		out["state"] = "unknown"
	case !active:
		out["state"] = "terminal"
	case verified && !pending:
		out["state"] = "received"
	case revoked || withheld:
		out["state"] = "withheld"
	case transferring:
		out["state"] = "transferring"
	}
	return out, nil
}
