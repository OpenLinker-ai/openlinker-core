package collaboration

import (
	"errors"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func init() {
	nextTick(func(c *command) error { return runtime.StopRevokedSessionTurns(c.ctx, c.tx) })
	for _, kind := range []string{"fresh.create", "fresh.seal", "fresh.preview", "fresh.send"} {
		nextAction(kind, freshPerform, freshGuard)
	}
	nextRead("/agents/:agent_ref/isolation", "fresh_sessions", freshIsolation)
	nextRead(sessionPath+"/scope", "fresh_sessions", freshScopeView)
}

func freshApplicant(c *command, m *sessionMember) error {
	if !isID(m.User) || !freshCanonicalUser(c, m.User) {
		return sessionUnavailable()
	}
	var allowed bool
	if err := c.tx.QueryRow(c.ctx, `SELECT coalesce(g.enabled,n.all_users) FROM work_next_control n
		LEFT JOIN work_next_members g ON g.user_id=$1 WHERE n.singleton AND n.initialized`, m.User).Scan(&allowed); err != nil {
		return err
	}
	if !allowed {
		return sessionUnavailable()
	}
	return nil
}

func freshProposalScope(c *command, s *sessionRecord, pid, kind string) error {
	_, err := c.tx.Exec(c.ctx, `INSERT INTO work_session_proposal_scopes(proposal_id,session_id,generation,kind) VALUES($1,$2,$3,$4)`, pid, s.ID, s.scope.generation, kind)
	return err
}

func freshFailure(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return sessionUnavailable()
	}
	var held *hostLockHeld
	if errors.As(err, &held) {
		return err
	}
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		switch pe.Code {
		case "55P03":
			return fail(503, "temporary_failure")
		case "23514", "23505", "23503":
			return sessionStale()
		}
	}
	return sessionFailure(fileDBError(err))
}

func freshIsolation(c *command) (M, error) {
	if err := sessionQuery(c); err != nil {
		return nil, err
	}
	agent := str(c.target, "agent_ref")
	if err := sessionCheckTarget(c, agent); err != nil {
		return nil, err
	}
	var name string
	if err := c.tx.QueryRow(c.ctx, "SELECT name FROM agents WHERE id=$1", agent).Scan(&name); err != nil {
		return nil, err
	}
	out := M{"agent_ref": agent, "display_name": name, "items": []M{}}
	installed, err := freshInstalled(c)
	if err != nil || !installed || c.nextMode("fresh_sessions") != "on" {
		return out, err
	}
	hosts, err := freshHosts(c, agent, c.actor, c.epoch, false)
	if err != nil {
		return nil, err
	}
	items := []M{}
	for _, h := range hosts {
		items = append(items, M{"isolation_ref": h.isolation, "environment": freshEnvironment, "cost_cents": h.cost, "policy_version": h.policy, "proposal_files": h.files && c.nextMode("proposal_files") == "on"})
	}
	out["items"] = items
	return out, nil
}

func freshSession(c *command, write bool) (*sessionRecord, error) {
	s, err := sessionLoad(c, str(c.target, "session_id"), write, false)
	if err != nil {
		return nil, err
	}
	if s.scope == nil || !s.Reserved {
		return nil, sessionUnavailable()
	}
	return s, nil
}

func freshScopeView(c *command) (M, error) {
	if err := sessionQuery(c); err != nil {
		return nil, err
	}
	s, err := sessionLoad(c, str(c.target, "session_id"), false, false)
	if err != nil {
		return nil, err
	}
	x := s.scope
	if x == nil {
		return M{"session_id": s.ID, "protected": false}, nil
	}
	a, err := freshCurrentAudience(c, s)
	if err != nil {
		return nil, err
	}
	on := s.State == "active" && !x.closed && c.nextMode("fresh_sessions") == "on"
	environment := "unavailable"
	if on {
		if err = freshFindHost(c, s, false, false); err != nil {
			var unavailable *problem
			if !errors.As(err, &unavailable) {
				return nil, err
			}
			on = false
		} else {
			environment = freshEnvironment
		}
	}
	canSend := on && x.state == "sealed" && a.pending == 0
	files := canSend && x.files && c.nextMode("proposal_files") == "on"
	allowed := []string{}
	resend := []string{}
	switch s.Role {
	case "owner":
		allowed = append(allowed, "session.rename", "session.remove", "session.withdraw")
		if !x.closed {
			allowed = append(allowed, "session.archive")
		}
		if on && x.state == "gathering" {
			allowed = append(allowed, "session.invite")
			if a.pending > 0 {
				allowed = append(allowed, "session.confirm")
			}
			if a.pending == 0 && len(a.members) > 0 {
				allowed = append(allowed, "fresh.seal")
			}
		}
		if canSend {
			allowed = append(allowed, "fresh.preview", "fresh.send")
			err = c.tx.QueryRow(c.ctx, `SELECT coalesce(array_agg(z.turn_id::text ORDER BY z.created_at DESC,z.turn_id),'{}') FROM (
			    SELECT e.turn_id,e.created_at FROM work_session_executions e JOIN runs r ON r.id=e.run_id
			    WHERE e.session_id=$1 AND e.kind='direct' AND r.user_id=$2 AND r.agent_id=$3
			    ORDER BY e.created_at DESC,e.turn_id LIMIT 100) z`, s.ID, s.Owner, s.Agent).Scan(&resend)
			if err != nil {
				return nil, err
			}
		}
	case "proposer":
		allowed = append(allowed, "session.leave", "session.withdraw")
		if on && x.state == "sealed" {
			allowed = append(allowed, "session.propose")
		}
		if files {
			allowed = append(allowed, "proposal.reserve", "proposal.create")
		}
	case "observer":
		allowed = append(allowed, "session.leave")
	}
	return M{"session_id": s.ID, "protected": true, "role": s.Role, "member_id": nullableID(s.Member), "state": x.state, "revision": sessionVersion("S", s.Revision),
		"members": a.members, "owner": a.owner, "executor": a.owner, "payer": a.owner, "agent_ref": s.Agent, "cost_cents": x.cost, "environment": environment,
		"proposal_files": files, "audience_ref": a.ref, "pending_count": a.pending, "allowed": allowed, "resendable_turns": resend}, nil
}

func freshGuard(c *command, result M) error {
	if result != nil {
		sid := str(c.target, "session_id")
		if c.kind == "fresh.create" {
			sid = str(result, "session_id")
		}
		s, err := sessionLoad(c, sid, false, false)
		if err != nil {
			return freshFailure(err)
		}
		if s.scope == nil || s.Role != "owner" {
			return sessionUnavailable()
		}
		return nil
	}
	_, err := freshChange(c, false)
	return freshFailure(err)
}

func freshPerform(c *command) (M, error) {
	out, err := freshChange(c, true)
	return out, freshFailure(err)
}

func freshChange(c *command, apply bool) (M, error) {
	if c.nextMode("fresh_sessions") != "on" {
		return nil, sessionUnavailable()
	}
	if c.kind == "fresh.create" {
		return freshCreate(c, apply)
	}
	s, err := freshSession(c, true)
	if err != nil {
		return nil, err
	}
	if s.Role != "owner" {
		return nil, sessionUnavailable()
	}
	if err = c.match("S", s.Revision); err != nil {
		return nil, err
	}
	if err = sessionCheckTarget(c, s.Agent); err != nil {
		return nil, err
	}
	if err = freshFindHost(c, s, false, apply && c.kind == "fresh.seal"); err != nil {
		return nil, err
	}
	a, err := freshCurrentAudience(c, s)
	if err != nil {
		return nil, err
	}
	if a.pending != 0 {
		return nil, sessionStale()
	}
	if c.kind == "fresh.seal" {
		if len(a.members) == 0 || s.scope.state != "gathering" || str(c.input, "audience_ref") != a.ref {
			return nil, sessionStale()
		}
		if !apply {
			return nil, nil
		}
		if _, err = c.tx.Exec(c.ctx, `UPDATE work_session_scopes SET state='sealed' WHERE session_id=$1`, s.ID); err != nil {
			return nil, err
		}
		if err = s.advance(c, "changed", false); err != nil {
			return nil, err
		}
		return M{"revision": sessionVersion("S", s.Revision)}, nil
	}
	if s.scope.state != "sealed" {
		return nil, sessionStale()
	}
	l, err := freshMessage(c, s)
	if err != nil {
		return nil, err
	}
	return l.confirmation.commit(c, s, a, l, apply)
}

func freshCreate(c *command, apply bool) (M, error) {
	agent, ref := str(c.input, "agent_ref"), str(c.input, "isolation_ref")
	if ref == "" || !isID(agent) {
		return nil, sessionInvalid()
	}
	if err := sessionCheckTarget(c, agent); err != nil {
		return nil, err
	}
	installed, err := freshInstalled(c)
	if err != nil {
		return nil, err
	}
	if !installed {
		return nil, fail(503, "missing_session_policy")
	}
	hosts, err := freshHosts(c, agent, c.actor, c.epoch, apply)
	if err != nil {
		return nil, err
	}
	for _, h := range hosts {
		if h.isolation != ref {
			continue
		}
		if !apply {
			return nil, nil
		}
		if err = c.resample(); err != nil {
			return nil, err
		}
		sid := id()
		_, err = c.tx.Exec(c.ctx, `INSERT INTO work_sessions(id,owner_id,owner_epoch,agent_id,root_context_id,reserved,title)
			VALUES($1,$2,$3,$4,$5,true,'共享会话')`, sid, c.actor, c.epoch, agent, "work-"+id())
		if err != nil {
			return nil, err
		}
		_, err = c.tx.Exec(c.ctx, `INSERT INTO work_session_scopes(session_id,node_id,credential_id,worker_id,isolation_ref,policy_version,allow_files,incarnation,cost_cents,native_generation)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`, sid, h.node, h.token, h.worker, h.isolation, h.policy, h.files, c.incarnation, h.cost, h.nativeGeneration)
		if err != nil {
			return nil, err
		}
		_, err = c.tx.Exec(c.ctx, "SELECT work_session_publish($1,'created',true)", sid)
		return M{"session_id": sid, "revision": "S1"}, err
	}
	return nil, sessionStale()
}

type freshConfirmation struct {
	ref, kind, proposal string
	files               []M
	until               time.Time
	bindInput           func(*command, *sessionRecord, uuid.UUID) error
}

func freshMessage(c *command, s *sessionRecord) (*sessionLaunch, error) {
	l := &sessionLaunch{body: str(c.input, "message"), confirmation: &freshConfirmation{kind: "direct", files: []M{}}}
	if !sessionPlain(l.body, 4000) || c.input["origin_turn"] != nil && c.input["proposal_ref"] != nil {
		return nil, sessionInvalid()
	}
	if c.input["origin_turn"] != nil {
		l.resend = str(c.input, "origin_turn")
		if !isID(l.resend) {
			return nil, sessionInvalid()
		}
		var valid bool
		err := c.tx.QueryRow(c.ctx, `SELECT EXISTS(SELECT FROM work_session_executions e JOIN runs r ON r.id=e.run_id
			JOIN work_session_turns t ON t.id=e.turn_id AND t.run_id=r.id AND t.session_id=e.session_id AND t.executor_id=r.user_id
			WHERE e.kind='direct' AND e.session_id=$1 AND e.turn_id=$2 AND r.user_id=$3 AND r.agent_id=$4 AND r.input=jsonb_build_object('message',$5::text))`,
			s.ID, l.resend, s.Owner, s.Agent, l.body).Scan(&valid)
		if err != nil {
			return nil, err
		}
		if !valid {
			return nil, sessionStale()
		}
		l.confirmation.kind = "resend"
	}
	if c.input["proposal_ref"] != nil {
		p, err := freshGetProposal(c, s, str(c.input, "proposal_ref"), "text")
		if err != nil {
			return nil, err
		}
		if p.Body != l.body {
			return nil, sessionStale()
		}
		l.adopt = p
		l.confirmation.kind, l.confirmation.proposal, l.confirmation.until = "text", p.ID, p.Expires
	}
	return l, nil
}

func freshGetProposal(c *command, s *sessionRecord, pid, kind string) (*sessionProposal, error) {
	p, err := sessionGetProposal(c, s, pid)
	if err != nil {
		return nil, err
	}
	var valid bool
	err = c.tx.QueryRow(c.ctx, `SELECT EXISTS(SELECT FROM work_session_proposal_scopes WHERE session_id=$1 AND proposal_id=$2 AND generation=$3 AND kind=$4)`, s.ID, pid, s.scope.generation, kind).Scan(&valid)
	if err != nil {
		return nil, err
	}
	if !valid || p.State != "pending" {
		return nil, sessionUnavailable()
	}
	return p, nil
}
