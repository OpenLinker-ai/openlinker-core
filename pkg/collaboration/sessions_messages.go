package collaboration

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func sessionPropose(c *command, s *sessionRecord, apply bool) (M, error) {
	if !s.Reserved || s.Role != "proposer" {
		return nil, sessionUnavailable()
	}
	body, member, ok := sessionProposalInput(c.input)
	if !ok {
		return nil, sessionInvalid()
	}
	if member != s.Member {
		return nil, sessionUnavailable()
	}
	m, err := sessionGetMember(c, s.ID, member)
	if err != nil {
		return nil, err
	}
	if !m.current(c) || m.Status != "active" || m.User != c.actor || m.Epoch != c.epoch || m.Role != "proposer" {
		return nil, sessionUnavailable()
	}
	if !apply {
		return nil, nil
	}
	pid := id()
	_, err = c.tx.Exec(c.ctx, `INSERT INTO work_session_proposals(id,session_id,member_id,proposer_id,epoch,member_version,body,created_at,expires_at)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$8::timestamptz+interval '24 hours')`, pid, s.ID, member, c.actor, c.epoch, m.Version, body, c.now)
	if err != nil {
		return nil, err
	}
	if s.scope != nil {
		if err = freshProposalScope(c, s, pid, "text"); err != nil {
			return nil, err
		}
	}
	if err = s.advance(c, "proposed", true); err != nil {
		return nil, err
	}
	return M{"session_id": s.ID, "proposal_id": pid, "version": "Q1"}, nil
}

func sessionGetProposal(c *command, s *sessionRecord, pid string) (*sessionProposal, error) {
	if !isID(pid) {
		return nil, sessionUnavailable()
	}
	var member string
	if err := c.tx.QueryRow(c.ctx, `SELECT member_id::text FROM work_session_proposals WHERE id=$1 AND session_id=$2`, pid, s.ID).Scan(&member); err != nil {
		return nil, err
	}
	if s.Role != "owner" && s.Member != member {
		return nil, sessionUnavailable()
	}
	m, err := sessionGetMember(c, s.ID, member)
	if err != nil {
		return nil, err
	}
	if !m.current(c) || m.Status != "active" || m.Role != "proposer" {
		return nil, sessionUnavailable()
	}
	var p sessionProposal
	err = c.tx.QueryRow(c.ctx, `SELECT p.id::text,p.member_id::text,p.proposer_id::text,COALESCE(p.body,''),p.state,p.version,p.expires_at,COALESCE(t.id::text,'')
		FROM work_session_proposals p LEFT JOIN work_session_turns t ON t.proposal_id=p.id AND t.session_id=p.session_id
		WHERE p.id=$1 AND p.session_id=$2 AND p.member_id=$3 AND p.member_version=$4 AND p.proposer_id=$5 AND p.epoch=$6
		FOR UPDATE OF p`, pid, s.ID, m.ID, m.Version, m.User, m.Epoch).Scan(&p.ID, &p.Member, &p.Author, &p.Body, &p.State, &p.Version, &p.Expires, &p.Turn)
	if err != nil {
		return nil, err
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	if p.State == "adopted" && p.Turn != "" && c.kind == "session.adopt" {
		return &p, nil
	}
	if p.State != "pending" || !c.now.Before(p.Expires) {
		return nil, sessionStale()
	}
	return &p, nil
}

type sessionLaunch struct {
	confirmation       *freshConfirmation
	body, turn, resend string
	files              []any
	adopt, reference   *sessionProposal
}

func sessionMessage(c *command, s *sessionRecord, apply bool) (M, error) {
	var launch sessionLaunch
	switch c.kind {
	case "session.withdraw", "session.adopt":
		p, err := sessionGetProposal(c, s, str(c.target, "proposal_id"))
		if err != nil {
			return nil, err
		}
		if err = c.match("Q", p.Version); err != nil {
			return nil, err
		}
		if c.kind == "session.withdraw" {
			if !exact(c.input) {
				return nil, sessionInvalid()
			}
			if !apply {
				return nil, nil
			}
			_, err = c.tx.Exec(c.ctx, `UPDATE work_session_proposals SET state='withdrawn',body=NULL,closed_at=$2 WHERE id=$1`, p.ID, c.now)
			if err != nil {
				return nil, err
			}
			if err = s.advance(c, "changed", true); err != nil {
				return nil, err
			}
			return M{"outcome": "ended"}, nil
		}
		body, member, ok := sessionProposalInput(c.input)
		if !ok {
			return nil, sessionInvalid()
		}
		if member != p.Member || body != p.Body {
			return nil, sessionStale()
		}
		if p.Turn != "" {
			return M{"session_id": s.ID, "turn_id": p.Turn}, nil
		}
		launch.body, launch.adopt = body, p
	case "session.send":
		if err := launch.fromInput(c, s); err != nil {
			return nil, err
		}
	case "session.resend":
		if !exact(c.input) {
			return nil, sessionInvalid()
		}
		launch.resend = str(c.target, "turn_id")
		if !isID(launch.resend) {
			return nil, sessionUnavailable()
		}
		var input M
		err := c.tx.QueryRow(c.ctx, `SELECT r.input FROM work_session_turns t JOIN runs r ON r.id=t.run_id
			JOIN a2a_context_mappings m ON m.run_id=r.id AND m.root_context_id=$3 AND m.user_id=$4 AND m.agent_id=$5
			WHERE t.id=$1 AND t.session_id=$2 AND r.user_id=$4 AND r.agent_id=$5 AND NOT t.legacy`, launch.resend, s.ID, s.Root, s.Owner, s.Agent).Scan(&input)
		if err != nil {
			return nil, err
		}
		launch.body = str(input, "message")
		if !exact(input, "message") || !sessionPlain(launch.body, 4000) {
			return nil, sessionStale()
		}
	default:
		return nil, sessionUnavailable()
	}
	if err := sessionCheckTarget(c, s.Agent); err != nil {
		return nil, err
	}
	if !apply {
		return nil, nil
	}
	return launch.start(c, s)
}

func (l *sessionLaunch) fromInput(c *command, s *sessionRecord) error {
	l.body = str(c.input, "text")
	if !sessionPlain(l.body, 4000) {
		return sessionInvalid()
	}
	if _, ok := c.input["file_urls"]; ok {
		l.files = list(c.input, "file_urls")
		if !exact(c.input, "text", "reference", "file_urls") || !c.runtime.WorkSessionUploads(uuid.MustParse(s.Owner), l.files) {
			return sessionInvalid()
		}
	} else if !exact(c.input, "text", "reference") {
		return sessionInvalid()
	}
	if c.input["reference"] == nil {
		return nil
	}
	ref := obj(c.input, "reference")
	if !exact(ref, "proposal_id", "version", "member_id") {
		return sessionInvalid()
	}
	p, err := sessionGetProposal(c, s, str(ref, "proposal_id"))
	if err != nil {
		return err
	}
	if str(ref, "member_id") != p.Member || str(ref, "version") != sessionVersion("Q", p.Version) || l.body == p.Body {
		return sessionStale()
	}
	l.reference = p
	return nil
}

func (l *sessionLaunch) start(c *command, s *sessionRecord) (M, error) {
	if !isID(c.opRef) || s.Role != "owner" || c.actor != s.Owner || c.epoch != s.OwnerEpoch {
		return nil, sessionUnavailable()
	}
	l.turn = id()
	identity := []any{s.ID, c.opRef}
	if p := l.adopt; p != nil {
		identity = []any{s.ID, p.ID, p.Version}
	}
	req := runtime.WorkSessionLaunch{
		SessionID: uuid.MustParse(s.ID), AgentID: uuid.MustParse(s.Agent), OwnerID: uuid.MustParse(s.Owner), OwnerEpoch: s.OwnerEpoch,
		Root: s.Root, Text: l.body, FileURLs: l.files, Key: "session." + c.digest("session.launch", identity),
		Bind: func(ctx context.Context, tx pgx.Tx, run uuid.UUID) error { return l.bind(c, s, ctx, tx, run) },
	}
	_, after, err := c.runtime.CreateWorkSessionRun(c.ctx, c.tx, auth.PrincipalFrom(c.http), req)
	if err != nil {
		return nil, err
	}
	if err = nextSnapshotRecord(c, s, l); err != nil {
		return nil, err
	}
	if err = s.advance(c, "", false); err != nil {
		return nil, err
	}
	c.afterCommit(after)
	return M{"session_id": s.ID, "turn_id": l.turn}, nil
}

func (l *sessionLaunch) bind(c *command, s *sessionRecord, ctx context.Context, tx pgx.Tx, run uuid.UUID) error {
	if err := c.resample(); err != nil {
		return err
	}
	var proposal, version, author, confirmer, ref any
	if p := l.adopt; p != nil {
		if !c.now.Before(p.Expires) {
			return sessionStale()
		}
		tag, err := tx.Exec(ctx, `UPDATE work_session_proposals SET state='adopted',closed_at=$6
			WHERE id=$1 AND session_id=$2 AND version=$3 AND member_id=$4 AND body=$5
			AND state='pending' AND expires_at>clock_timestamp()`, p.ID, s.ID, p.Version, p.Member, l.body, c.now)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return sessionStale()
		}
		proposal, version, author, confirmer = p.ID, p.Version, p.Author, s.Owner
	}
	if p := l.reference; p != nil {
		if !c.now.Before(p.Expires) {
			return sessionStale()
		}
		ref = p.ID
	}
	_, err := tx.Exec(ctx, `INSERT INTO work_session_turns(id,session_id,run_id,executor_id,proposer_id,confirmer_id,proposal_id,proposal_version,reference_id,resend_of)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`, l.turn, s.ID, run, s.Owner, author, confirmer, proposal, version, ref, nullableID(l.resend))
	if err == nil && s.scope != nil {
		return l.bindFresh(c, s, run)
	}
	return err
}
