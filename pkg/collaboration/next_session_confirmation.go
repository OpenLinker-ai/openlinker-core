package collaboration

import (
	"crypto/hmac"
	"time"

	"github.com/google/uuid"
)

func init() {
	nextFinal(freshFinal)
}

func freshDeadline(c *command, until time.Time) {
	if c.metadata == nil {
		c.metadata = M{}
	}
	if t, ok := c.metadata["fresh_deadline"].(time.Time); !ok || until.Before(t) {
		c.metadata["fresh_deadline"] = until
	}
}

func freshFinal(c *command) error {
	if t, ok := c.metadata["fresh_deadline"].(time.Time); ok && !c.now.Before(t) {
		return sessionStale()
	}
	return nil
}

func (p *freshConfirmation) commit(c *command, s *sessionRecord, a *freshAudience, l *sessionLaunch, apply bool) (M, error) {
	x := s.scope
	feature := "fresh_sessions"
	var purpose any
	if p.kind == "files" {
		feature = "proposal_files"
		purpose = "session_input"
	}
	if c.nextMode(feature) != "on" || x.closed || x.state != "sealed" || a.pending != 0 {
		return nil, sessionStale()
	}
	display := M{"message": l.body, "members": a.members, "owner": a.owner, "executor": a.owner, "payer": a.owner, "cost_cents": x.cost,
		"agent_ref": s.Agent, "audience_ref": a.ref, "environment": freshEnvironment, "files": p.files, "purpose": purpose}
	binding := c.digest("fresh.confirmation", []any{s.ID, s.Root, s.Owner, s.OwnerEpoch, s.Agent, s.Revision, x.incarnation, x.policy, x.generation,
		x.isolation, x.node, x.worker, x.token, x.files, c.nextGenerations(feature), p.kind, p.proposal, l.resend, p.until.UnixMicro(), display})
	if err := c.resample(); err != nil {
		return nil, err
	}
	if !p.until.IsZero() && !c.now.Before(p.until) {
		return nil, sessionStale()
	}
	if c.kind == "proposal.preview" || c.kind == "fresh.preview" {
		if !apply {
			return nil, nil
		}
		v := c.now.Add(5 * time.Minute)
		if !p.until.IsZero() && p.until.Before(v) {
			v = p.until
		}
		if !v.After(c.now) {
			return nil, sessionStale()
		}
		p.ref = id()
		tag, err := c.tx.Exec(c.ctx, `INSERT INTO work_session_previews(preview_ref,session_id,revision,generation,kind,proposal_id,origin_turn,audience_ref,binding,created_at,expires_at)
			SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11 WHERE (SELECT count(*) FROM work_session_previews
				WHERE session_id=$2 AND consumed_at IS NULL AND invalidated_at IS NULL AND expires_at>clock_timestamp())<5`,
			p.ref, s.ID, s.Revision, x.generation, p.kind, nullableID(p.proposal), nullableID(l.resend), a.ref, binding, c.now, v)
		if err != nil {
			return nil, err
		}
		if tag.RowsAffected() != 1 {
			return nil, retryAfter(30)
		}
		freshDeadline(c, v)
		c.once("display")
		return M{"preview_ref": p.ref, "expires_at": v.UTC(), "display": display}, nil
	}
	p.ref = str(c.input, "preview_ref")
	if !isID(p.ref) {
		return nil, sessionInvalid()
	}
	var current string
	var deadline time.Time
	var valid bool
	err := c.tx.QueryRow(c.ctx, `SELECT binding,expires_at,consumed_at IS NULL AND invalidated_at IS NULL
		AND revision=$3 AND generation=$4 AND kind=$5 AND audience_ref=$6
		FROM work_session_previews WHERE preview_ref=$1 AND session_id=$2 FOR UPDATE`,
		p.ref, s.ID, s.Revision, x.generation, p.kind, a.ref).Scan(&current, &deadline, &valid)
	if err != nil {
		return nil, err
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	if !valid || !c.now.Before(deadline) || !hmac.Equal([]byte(current), []byte(binding)) {
		return nil, sessionStale()
	}
	if !apply {
		return nil, nil
	}
	freshDeadline(c, deadline)
	if err = freshFindHost(c, s, p.kind == "files", true); err != nil {
		return nil, err
	}
	if !c.now.Before(deadline) {
		return nil, sessionStale()
	}
	tag, err := c.tx.Exec(c.ctx, `UPDATE work_session_previews SET consumed_at=clock_timestamp() WHERE preview_ref=$1
		AND consumed_at IS NULL AND invalidated_at IS NULL AND expires_at>clock_timestamp()`, p.ref)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != 1 {
		return nil, sessionStale()
	}
	return l.start(c, s)
}

func (l *sessionLaunch) bindFresh(c *command, s *sessionRecord, run uuid.UUID) error {
	p := l.confirmation
	if p == nil || !isID(p.ref) || len(l.files) > 0 || l.reference != nil || c.realm != "next" {
		return sessionUnavailable()
	}
	if err := freshFinal(c); err != nil {
		return err
	}
	_, err := c.tx.Exec(c.ctx, `INSERT INTO work_session_executions(run_id,turn_id,session_id,generation,kind,preview_ref)
			VALUES($1,$2,$3,$4,$5,$6)`, run, l.turn, s.ID, s.scope.generation, p.kind, p.ref)
	if err != nil {
		return err
	}
	if p.kind == "files" {
		if p.bindInput == nil || l.adopt == nil {
			return sessionStale()
		}
		return p.bindInput(c, s, run)
	}
	return nil
}
