package collaboration

import (
	"errors"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
)

const sessionPath = "/sessions/:session_id"

type sessionRecord struct {
	scope                                *freshScope
	ID, Owner, Agent, Root, Title, State string
	OwnerEpoch, Revision                 int64
	Reserved, Waiting                    bool
	Updated                              time.Time
	Role, Member                         string
}

type sessionMember struct {
	ID, User, Role, Status, Ref, Code string
	Epoch, Version, InviteEpoch       int64
	Expires                           time.Time
	Eligible                          bool
}

type sessionProposal struct {
	ID, Member, Author, Body, State, Turn string
	Version                               int64
	Expires                               time.Time
}

var sessionEndCallbacks []func(*command, string, string) error

func init() {
	for _, a := range []struct {
		kind, path, prefix string
		status             int
	}{
		{"create", "/sessions", "", 201},
		{"rename", sessionPath + "/rename", "S", 200},
		{"archive", sessionPath + "/archive", "S", 200},
		{"invite", sessionPath + "/invitations", "S", 201},
		{"apply", "/session-invitations/apply", "", 200},
		{"confirm", sessionPath + "/members/:member_id/confirm", "G", 200},
		{"remove", sessionPath + "/members/:member_id/remove", "G", 200},
		{"leave", "/session-invitations/:member_id/leave", "G", 200},
		{"propose", sessionPath + "/proposals", "", 201},
		{"withdraw", sessionPath + "/proposals/:proposal_id/withdraw", "Q", 200},
		{"adopt", sessionPath + "/proposals/:proposal_id/adopt", "Q", 201},
		{"send", sessionPath + "/messages", "", 201},
		{"resend", sessionPath + "/turns/:turn_id/resend", "", 201},
	} {
		kind := "session." + a.kind
		addAction(kind, "POST", a.path, a.status, a.prefix, "sessions", sessionPerform)
		addGuard(kind, sessionGuard)
	}
	allowed := []string{"session.remove", "session.leave", "session.withdraw"}
	allowDrain(allowed...)
	allowFinishing(allowed...)
	addRead("/sessions", "sessions", sessionList)
	addRead(sessionPath, "sessions", sessionDetail)
	addRead(sessionPath+"/turns", "sessions", sessionTurnPage)
	addRead("/session-invitations", "sessions", sessionApplications)
	addRead("/session-events", "sessions", sessionEvents)
	addRead(sessionPath+"/events", "sessions", sessionEvents)
	addBinary("GET", sessionPath+"/turns/:turn_id/files/:file_id", "sessions", sessionDownload)
	onTick(sessionTick)
	onMode(sessionMode)
}

func onSessionEnd(fn func(*command, string, string) error) {
	sessionEndCallbacks = append(sessionEndCallbacks, fn)
}

func sessionEnd(c *command, sid, member string) error {
	for _, hook := range sessionEndCallbacks {
		if err := hook(c, sid, member); err != nil {
			return err
		}
	}
	return nil
}

func sessionVersion(prefix string, v int64) string { return prefix + strconv.FormatInt(v, 10) }
func sessionUnavailable() error                    { return fail(404, "unavailable") }
func sessionInvalid() error                        { return fail(422, "invalid_session_input") }
func sessionStale() error                          { return fail(409, "session_changed") }

func sessionFailure(err error) error {
	if err == nil {
		return nil
	}
	var he *httpx.HTTPError
	if errors.As(err, &he) {
		switch he.Status {
		case 401, 403, 404:
			return sessionUnavailable()
		case 400, 422:
			return sessionInvalid()
		case 409:
			return sessionStale()
		case 429:
			return retryAfter(30)
		}
		return fail(503, "run_unavailable")
	}
	var pe *pgconn.PgError
	if errors.As(err, &pe) && (pe.ConstraintName == "work_session_root_guard" || pe.ConstraintName == "work_session_member_once" || pe.Code == "23514" && (pe.Message == "work session proposal no longer available" || pe.Message == "invalid work session membership transition")) {
		return sessionStale()
	}
	return err
}

func sessionCheckTarget(c *command, agent string) error {
	if !isID(agent) {
		return sessionInvalid()
	}
	if c.runtime == nil || c.http == nil {
		return fail(503, "run_unavailable")
	}
	p := auth.PrincipalFrom(c.http)
	if !p.WebSession() || p.UserID.String() != c.actor {
		return sessionUnavailable()
	}
	return sessionFailure(c.runtime.CheckWorkSessionTarget(c.ctx, c.tx, p, uuid.MustParse(agent)))
}

func sessionLockAccounts(c *command, sid, actor string) error {
	if !isID(sid) {
		return sessionUnavailable()
	}
	_, err := c.tx.Exec(c.ctx, `SELECT a.user_id FROM work_accounts a
		WHERE a.user_id IN (
			SELECT owner_id FROM work_sessions WHERE id=$1
			UNION SELECT user_id FROM work_session_members WHERE session_id=$1 AND status IN ('active','applied')
			UNION SELECT NULLIF($2,'')::uuid)
		ORDER BY a.user_id FOR SHARE OF a`, sid, actor)
	return err
}

const sessionSelect = `SELECT s.id::text,s.owner_id::text,s.owner_epoch,s.agent_id::text,s.root_context_id,
	s.title,s.state,s.revision,s.reserved,s.updated_at,CASE WHEN s.owner_id=$1 AND s.owner_epoch=$2
	THEN 'owner' ELSE COALESCE(m.role,'') END,COALESCE(m.id::text,''),
	s.owner_id=$1 AND s.owner_epoch=$2 AND s.state='active' AND (
		EXISTS(SELECT FROM work_session_members w JOIN work_accounts a ON a.user_id=w.user_id AND a.epoch=w.epoch AND a.eligible
			WHERE w.session_id=s.id AND w.status='applied' AND w.invite_epoch=$3 AND w.expires_at>clock_timestamp())
		OR EXISTS(SELECT FROM work_session_proposals p JOIN work_session_members z ON z.id=p.member_id AND z.status='active'
			JOIN work_accounts a ON a.user_id=z.user_id AND a.epoch=z.epoch AND a.eligible
			WHERE p.session_id=s.id AND p.state='pending' AND p.expires_at>clock_timestamp()))
	FROM work_sessions s JOIN work_accounts o ON o.user_id=s.owner_id AND o.epoch=s.owner_epoch AND o.eligible
	LEFT JOIN work_session_members m ON s.reserved AND m.session_id=s.id AND m.user_id=$1 AND m.epoch=$2 AND m.status='active'
		AND EXISTS(SELECT FROM work_accounts a WHERE a.user_id=m.user_id AND a.epoch=m.epoch AND a.eligible) `

func sessionScan(row pgx.Row) (*sessionRecord, error) {
	var s sessionRecord
	err := row.Scan(&s.ID, &s.Owner, &s.OwnerEpoch, &s.Agent, &s.Root, &s.Title, &s.State, &s.Revision, &s.Reserved, &s.Updated, &s.Role, &s.Member, &s.Waiting)
	return &s, err
}

func sessionLoad(c *command, sid string, write, guest bool) (*sessionRecord, error) {
	if err := sessionLockAccounts(c, sid, c.actor); err != nil {
		return nil, err
	}
	lock := " FOR SHARE OF s"
	if write {
		lock = " FOR NO KEY UPDATE OF s"
	}
	if _, err := c.tx.Exec(c.ctx, "SELECT id FROM work_sessions s WHERE id=$1"+lock, sid); err != nil {
		return nil, err
	}
	s, err := sessionScan(c.tx.QueryRow(c.ctx, sessionSelect+"WHERE s.id=$4", c.actor, c.epoch, c.inviteEpoch, sid))
	if err != nil {
		return nil, err
	}
	if !guest && s.Role == "" {
		return nil, sessionUnavailable()
	}
	if err = freshLoadScope(c, s, write); err != nil {
		return nil, err
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	return s, nil
}

func sessionFlowAccess(c *command, sessionID, ownerID string, ownerEpoch int64, userID string, userEpoch int64, memberID string) (string, error) {
	if c.feature("sessions") != "on" || c.mode != "on" || !isID(ownerID) || userID != "" && !isID(userID) || memberID != "" && !isID(memberID) {
		return "", sessionUnavailable()
	}
	if err := sessionLockAccounts(c, sessionID, userID); err != nil {
		return "", err
	}
	if installed, err := freshInstalled(c); err != nil {
		return "", err
	} else if installed {
		var reserved bool
		if err = c.tx.QueryRow(c.ctx, "SELECT EXISTS(SELECT FROM work_session_scopes WHERE session_id=$1)", sessionID).Scan(&reserved); err != nil {
			return "", err
		}
		if reserved {
			return "", sessionUnavailable()
		}
	}
	var sid string
	err := c.tx.QueryRow(c.ctx, `SELECT s.id::text FROM work_sessions s
		JOIN work_accounts o ON o.user_id=s.owner_id AND o.epoch=s.owner_epoch AND o.eligible
		WHERE s.id=$1 AND s.owner_id=$2 AND s.owner_epoch=$3 AND s.reserved AND s.state='active'
		FOR SHARE OF s`, sessionID, ownerID, ownerEpoch).Scan(&sid)
	if err != nil {
		return "", err
	}
	if userID == "" && memberID == "" {
		return "", c.resample()
	}
	if userID == "" || userID == ownerID {
		return "", sessionUnavailable()
	}
	var actual string
	err = c.tx.QueryRow(c.ctx, `SELECT m.id::text FROM work_session_members m
		JOIN work_accounts a ON a.user_id=m.user_id AND a.epoch=m.epoch AND a.eligible
		WHERE m.session_id=$1 AND m.user_id=$2 AND m.epoch=$3 AND m.status='active' AND m.version=3
			AND ($4='' OR m.id::text=$4) FOR SHARE OF m`, sessionID, userID, userEpoch, memberID).Scan(&actual)
	if err != nil {
		return "", err
	}
	return actual, c.resample()
}

func (s *sessionRecord) summary() M {
	return M{"session_id": s.ID, "agent_id": s.Agent, "title": s.Title, "state": s.State, "revision": sessionVersion("S", s.Revision), "role": s.Role, "shareable": s.Reserved, "waiting": s.Waiting, "updated_at": s.Updated.UTC()}
}

func (s *sessionRecord) advance(c *command, kind string, private bool) error {
	err := c.tx.QueryRow(c.ctx, `UPDATE work_sessions SET revision=greatest(revision,$4::bigint+1),title=$2,state=$3,updated_at=clock_timestamp() WHERE id=$1 RETURNING revision,updated_at`, s.ID, s.Title, s.State, s.Revision).Scan(&s.Revision, &s.Updated)
	if err != nil {
		return err
	}
	if kind != "" {
		_, err = c.tx.Exec(c.ctx, "SELECT work_session_publish($1,$2,$3)", s.ID, kind, private)
	}
	return err
}

func sessionGuard(c *command, result M) error {
	if result != nil {
		return sessionReplay(c, result)
	}
	if c.opRef != "" && c.rawKey == "" && len(c.input) == 0 {
		return sessionOpenTicket(c)
	}
	_, err := sessionChange(c, false)
	return sessionFailure(err)
}

func sessionOpenTicket(c *command) error {
	switch c.kind {
	case "session.create", "session.apply":
		return nil
	case "session.leave":
		var current bool
		return c.tx.QueryRow(c.ctx, `SELECT true FROM work_session_members m JOIN work_sessions s ON s.id=m.session_id
			JOIN work_accounts o ON o.user_id=s.owner_id AND o.epoch=s.owner_epoch AND o.eligible
			WHERE m.id=$1 AND m.user_id=$2 AND m.epoch=$3 AND m.status IN ('applied','active')`, str(c.target, "member_id"), c.actor, c.epoch).Scan(&current)
	}
	s, err := sessionLoad(c, str(c.target, "session_id"), false, false)
	if err != nil {
		return err
	}
	if s.Role == "owner" && c.termID == "" {
		return nil
	}
	if s.Role == "proposer" && s.Member == c.termID && (c.kind == "session.propose" || c.kind == "session.withdraw") {
		return nil
	}
	return sessionUnavailable()
}

func sessionPerform(c *command) (M, error) {
	out, err := sessionChange(c, true)
	return out, sessionFailure(err)
}

func sessionReplay(c *command, result M) error {
	switch c.kind {
	case "session.leave":
		if str(result, "outcome") == "ended" {
			return nil
		}
		return sessionUnavailable()
	case "session.apply":
		var live bool
		return c.tx.QueryRow(c.ctx, `SELECT true FROM work_session_members m JOIN work_sessions s ON s.id=m.session_id
			JOIN work_accounts o ON o.user_id=s.owner_id AND o.epoch=s.owner_epoch AND o.eligible
			WHERE m.id=$1 AND m.user_id=$2 AND m.epoch=$3 AND
			(m.status='active' OR m.status='applied' AND m.invite_epoch=$4 AND m.expires_at>clock_timestamp())`, str(result, "member_id"), c.actor, c.epoch, c.inviteEpoch).Scan(&live)
	}
	sid := str(result, "session_id")
	if sid == "" {
		sid = str(c.target, "session_id")
	}
	s, err := sessionLoad(c, sid, false, false)
	if err != nil {
		return err
	}
	if c.kind == "session.withdraw" && s.Role == "proposer" && s.Member == c.termID {
		return nil
	}
	if c.kind == "session.propose" {
		var mine bool
		return c.tx.QueryRow(c.ctx, `SELECT true FROM work_session_proposals
			WHERE id=$1 AND session_id=$2 AND member_id=NULLIF($3,'')::uuid AND proposer_id=$4 AND epoch=$5`, str(result, "proposal_id"), sid, s.Member, c.actor, c.epoch).Scan(&mine)
	}
	if s.Role != "owner" {
		return sessionUnavailable()
	}
	return nil
}
