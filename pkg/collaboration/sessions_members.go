package collaboration

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"fmt"
	"math/big"
	"strings"

	"github.com/jackc/pgx/v5"
)

func sessionChange(c *command, apply bool) (M, error) {
	switch c.kind {
	case "session.create":
		return sessionCreate(c, apply)
	case "session.apply":
		return sessionApply(c, apply)
	case "session.leave":
		return sessionLeave(c, apply)
	}
	s, err := sessionLoad(c, str(c.target, "session_id"), true, false)
	if err != nil {
		return nil, err
	}
	if s.Role != "owner" && c.kind != "session.propose" && c.kind != "session.withdraw" {
		return nil, sessionUnavailable()
	}
	if err = freshLegacyChange(c, s); err != nil {
		return nil, err
	}
	if s.Role == "proposer" && (c.kind == "session.propose" || c.kind == "session.withdraw") {
		if c.opRef != "" && c.termID != s.Member {
			return nil, sessionUnavailable()
		}
		c.bind("", s.Member)
	}
	if s.State != "active" && c.kind != "session.archive" && c.kind != "session.rename" && c.kind != "session.remove" && c.kind != "session.withdraw" {
		return nil, sessionStale()
	}
	switch c.kind {
	case "session.rename", "session.archive", "session.invite":
		if err := c.match("S", s.Revision); err != nil {
			return nil, err
		}
		if c.kind == "session.invite" {
			return sessionInvite(c, s, apply)
		}
		return sessionUpdate(c, s, apply)
	case "session.confirm", "session.remove":
		return sessionDecide(c, s, apply)
	case "session.propose":
		return sessionPropose(c, s, apply)
	case "session.withdraw", "session.adopt", "session.send", "session.resend":
		return sessionMessage(c, s, apply)
	}
	return nil, sessionUnavailable()
}

func sessionCreate(c *command, apply bool) (M, error) {
	title, agent := str(c.input, "title"), str(c.input, "agent_id")
	if !exact(c.input, "agent_id", "title") || !sessionPlain(title, 120) {
		return nil, sessionInvalid()
	}
	if err := sessionCheckTarget(c, agent); err != nil {
		return nil, err
	}
	if !apply {
		return nil, nil
	}
	sid := id()
	_, err := c.tx.Exec(c.ctx, `INSERT INTO work_sessions(id,owner_id,owner_epoch,agent_id,root_context_id,reserved,title)
		VALUES($1,$2,$3,$4,$5,true,$6)`, sid, c.actor, c.epoch, agent, "work-"+id(), title)
	if err != nil {
		return nil, err
	}
	_, err = c.tx.Exec(c.ctx, "SELECT work_session_publish($1,'created',true)", sid)
	return M{"session_id": sid, "revision": "S1"}, err
}

func sessionUpdate(c *command, s *sessionRecord, apply bool) (M, error) {
	if c.kind == "session.rename" {
		s.Title = str(c.input, "title")
		if !exact(c.input, "title") || !sessionPlain(s.Title, 120) {
			return nil, sessionInvalid()
		}
	} else {
		archive, ok := c.input["archived"].(bool)
		if !exact(c.input, "archived") || !ok {
			return nil, sessionInvalid()
		}
		if archive == (s.State == "archived") {
			return nil, sessionStale()
		}
		s.State = "active"
		if archive {
			s.State = "archived"
		}
	}
	if !apply {
		return nil, nil
	}
	if c.kind == "session.archive" && s.State == "archived" {
		_, err := c.tx.Exec(c.ctx, `UPDATE work_session_members SET status='ended',token_digest=NULL,check_code=NULL,version=version+1,ended_by=$2,ended_at=$3
			WHERE session_id=$1 AND status IN ('invited','applied')`, s.ID, c.actor, c.now)
		if err != nil {
			return nil, err
		}
		if err = sessionRevokeProposals(c, s.ID, ""); err != nil {
			return nil, err
		}
		if err = sessionEnd(c, s.ID, ""); err != nil {
			return nil, err
		}
	}
	if err := s.advance(c, "changed", false); err != nil {
		return nil, err
	}
	return M{"session_id": s.ID, "revision": sessionVersion("S", s.Revision)}, nil
}

func sessionInvite(c *command, s *sessionRecord, apply bool) (M, error) {
	if !s.Reserved {
		return nil, sessionUnavailable()
	}
	role := str(c.input, "role")
	if !exact(c.input, "role", "share_history") || (role != "observer" && role != "proposer") || c.input["share_history"] != true {
		return nil, sessionInvalid()
	}
	if !apply {
		return nil, nil
	}
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return nil, err
	}
	token := base64.RawURLEncoding.EncodeToString(raw[:])
	mid := id()
	_, err := c.tx.Exec(c.ctx, `INSERT INTO work_session_members(id,session_id,role,invite_epoch,token_digest,created_at,expires_at)
		VALUES($1,$2,$3,$4,$5,$6,$6::timestamptz+interval '168 hours')`, mid, s.ID, role, c.inviteEpoch, c.digest("session.invite", token), c.now)
	if err != nil {
		return nil, err
	}
	if err = s.advance(c, "changed", true); err != nil {
		return nil, err
	}
	c.once("fragment")
	return M{"session_id": s.ID, "member_id": mid, "version": "G1", "fragment": token}, nil
}

const sessionMemberSelect = `SELECT m.id::text,COALESCE(m.user_id::text,''),COALESCE(m.epoch,0),m.role,m.status,m.version,
	m.invite_epoch,COALESCE(a.applicant_ref,''),COALESCE(m.check_code,''),m.expires_at,COALESCE(a.eligible,false)
	FROM work_session_members m LEFT JOIN work_accounts a ON a.user_id=m.user_id AND a.epoch=m.epoch `

func sessionScanMember(row pgx.Row) (*sessionMember, error) {
	var m sessionMember
	err := row.Scan(&m.ID, &m.User, &m.Epoch, &m.Role, &m.Status, &m.Version, &m.InviteEpoch, &m.Ref, &m.Code, &m.Expires, &m.Eligible)
	return &m, err
}

func sessionGetMember(c *command, sid, mid string) (*sessionMember, error) {
	if !isID(mid) {
		return nil, sessionUnavailable()
	}
	m, err := sessionScanMember(c.tx.QueryRow(c.ctx, sessionMemberSelect+"WHERE m.session_id=$1 AND m.id=$2 FOR NO KEY UPDATE OF m", sid, mid))
	if err != nil {
		return nil, err
	}
	return m, c.resample()
}

func (m *sessionMember) current(c *command) bool {
	if m.Status == "ended" || m.User != "" && !m.Eligible {
		return false
	}
	return m.Status == "active" || c.now.Before(m.Expires) && m.InviteEpoch == c.inviteEpoch
}

func (m *sessionMember) view() M {
	item := M{"member_id": m.ID, "role": m.Role, "status": m.Status, "version": sessionVersion("G", m.Version), "applicant_ref": nil, "check_code": nil, "expires_at": nil}
	if m.User != "" {
		item["applicant_ref"] = m.Ref
	}
	if m.Status == "applied" {
		item["check_code"] = m.Code
	}
	if m.Status != "active" {
		item["expires_at"] = m.Expires.UTC()
	}
	return item
}

func sessionApply(c *command, apply bool) (M, error) {
	token := str(c.input, "token")
	if !exact(c.input, "token") || len(token) != 43 || strings.TrimSpace(token) != token {
		return nil, sessionUnavailable()
	}
	digest := c.digest("session.invite", token)
	var sid, mid string
	err := c.tx.QueryRow(c.ctx, "SELECT session_id::text,id::text FROM work_session_members WHERE token_digest=$1 AND status='invited'", digest).Scan(&sid, &mid)
	if err != nil {
		return nil, err
	}
	s, err := sessionLoad(c, sid, true, true)
	if err != nil {
		return nil, err
	}
	if !s.Reserved || s.State != "active" || s.Owner == c.actor || s.Role != "" {
		return nil, sessionUnavailable()
	}
	if err = freshLegacyChange(c, s); err != nil {
		return nil, err
	}
	m, err := sessionGetMember(c, sid, mid)
	if err != nil {
		return nil, err
	}
	if m.Status != "invited" || !m.current(c) {
		return nil, sessionUnavailable()
	}
	var pending bool
	err = c.tx.QueryRow(c.ctx, `SELECT EXISTS(SELECT FROM work_session_members WHERE session_id=$1 AND user_id=$2 AND epoch=$3
		AND status='applied' AND expires_at>$4 AND invite_epoch=$5)`, sid, c.actor, c.epoch, c.now, c.inviteEpoch).Scan(&pending)
	if err != nil {
		return nil, err
	}
	if pending {
		return nil, sessionUnavailable()
	}
	if !apply {
		return nil, nil
	}
	code, err := rand.Int(rand.Reader, big.NewInt(1000000))
	if err != nil {
		return nil, err
	}
	_, err = c.tx.Exec(c.ctx, `UPDATE work_session_members SET status='ended',check_code=NULL,version=version+1,ended_at=$4
		WHERE session_id=$1 AND user_id=$2 AND epoch=$3 AND status='applied' AND (expires_at<=$4 OR invite_epoch<>$5)`, sid, c.actor, c.epoch, c.now, c.inviteEpoch)
	if err != nil {
		return nil, err
	}
	tag, err := c.tx.Exec(c.ctx, `UPDATE work_session_members SET user_id=$2,epoch=$3,check_code=$4,status='applied',version=2,token_digest=NULL,applied_at=$5
		WHERE id=$1 AND token_digest=$6 AND status='invited' AND expires_at>clock_timestamp()`, mid, c.actor, c.epoch, fmt.Sprintf("%06d", code.Int64()), c.now, digest)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != 1 {
		return nil, sessionUnavailable()
	}
	if err = s.advance(c, "applied", true); err != nil {
		return nil, err
	}
	return M{"member_id": mid, "version": "G2"}, nil
}

func sessionDecide(c *command, s *sessionRecord, apply bool) (M, error) {
	m, err := sessionGetMember(c, s.ID, str(c.target, "member_id"))
	if err != nil {
		return nil, err
	}
	if c.kind == "session.remove" {
		return sessionTerminate(c, s, m, apply)
	}
	if s.scope != nil {
		if err = freshApplicant(c, m); err != nil {
			return nil, err
		}
	}
	if m.Status != "applied" || !m.current(c) {
		return nil, sessionUnavailable()
	}
	if err = c.match("G", m.Version); err != nil {
		return nil, err
	}
	if !exact(c.input, "applicant_ref", "check_code", "share_history") || c.input["share_history"] != true {
		return nil, sessionInvalid()
	}
	if m.Ref != str(c.input, "applicant_ref") || subtle.ConstantTimeCompare([]byte(m.Code), []byte(str(c.input, "check_code"))) != 1 {
		return nil, sessionStale()
	}
	if !apply {
		return nil, nil
	}
	tag, err := c.tx.Exec(c.ctx, `UPDATE work_session_members SET status='active',check_code=NULL,confirmed_at=$2,version=3
		WHERE id=$1 AND status='applied' AND expires_at>clock_timestamp()`, m.ID, c.now)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != 1 {
		return nil, sessionStale()
	}
	if err = s.advance(c, "joined", false); err != nil {
		return nil, err
	}
	return M{"session_id": s.ID, "member_id": m.ID, "version": "G3"}, nil
}

func sessionLeave(c *command, apply bool) (M, error) {
	mid := str(c.target, "member_id")
	if !isID(mid) {
		return nil, sessionUnavailable()
	}
	var sid string
	if err := c.tx.QueryRow(c.ctx, `SELECT session_id::text FROM work_session_members
		WHERE id=$1 AND user_id=$2 AND epoch=$3 AND status IN ('applied','active')`, mid, c.actor, c.epoch).Scan(&sid); err != nil {
		return nil, err
	}
	s, err := sessionLoad(c, sid, true, true)
	if err != nil {
		return nil, err
	}
	m, err := sessionGetMember(c, sid, mid)
	if err != nil {
		return nil, err
	}
	if m.User != c.actor || m.Epoch != c.epoch {
		return nil, sessionUnavailable()
	}
	return sessionTerminate(c, s, m, apply)
}

func sessionTerminate(c *command, s *sessionRecord, m *sessionMember, apply bool) (M, error) {
	if !exact(c.input) {
		return nil, sessionInvalid()
	}
	if m.Status == "ended" {
		return nil, sessionUnavailable()
	}
	if err := c.match("G", m.Version); err != nil {
		return nil, err
	}
	if !apply {
		return nil, nil
	}
	_, err := c.tx.Exec(c.ctx, `UPDATE work_session_members SET status='ended',check_code=NULL,token_digest=NULL,
		ended_at=$2,ended_by=$3,version=version+1 WHERE id=$1`, m.ID, c.now, c.actor)
	if err != nil {
		return nil, err
	}
	if err = sessionRevokeProposals(c, s.ID, m.ID); err != nil {
		return nil, err
	}
	if m.Status == "active" {
		if err = sessionEnd(c, s.ID, m.ID); err != nil {
			return nil, err
		}
	}
	if err = s.advance(c, "changed", true); err != nil {
		return nil, err
	}
	return M{"outcome": "ended"}, nil
}

func sessionRevokeProposals(c *command, sid, member string) error {
	_, err := c.tx.Exec(c.ctx, `UPDATE work_session_proposals SET state='revoked',body=NULL,closed_at=clock_timestamp()
		WHERE session_id=$1 AND state='pending' AND ($2='' OR member_id::text=$2)`, sid, member)
	return err
}
