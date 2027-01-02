package collaboration

import (
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
)

func sessionQuery(c *command, keys ...string) error {
	for k, v := range c.query {
		if !slices.Contains(keys, k) || len(v) != 1 || v[0] == "" {
			return fail(422, "invalid_query")
		}
	}
	return nil
}

func sessionList(c *command) (M, error) {
	if err := sessionQuery(c, "cursor", "limit", "agent_id", "state", "waiting"); err != nil {
		return nil, err
	}
	agent, state, waiting := c.query.Get("agent_id"), c.query.Get("state"), c.query.Get("waiting")
	if agent != "" && !isID(agent) || state != "" && state != "active" && state != "archived" || waiting != "" && waiting != "true" && waiting != "false" {
		return nil, fail(422, "invalid_query")
	}
	visible, err := freshLegacyFilter(c)
	if err != nil {
		return nil, err
	}
	rows, err := c.tx.Query(c.ctx, sessionSelect+`WHERE ((s.owner_id=$1 AND s.owner_epoch=$2) OR m.id IS NOT NULL) `+visible+`
		AND ($4='' OR s.agent_id::text=$4) AND ($5='' OR s.state=$5) ORDER BY s.updated_at DESC,s.id DESC`, c.actor, c.epoch, c.inviteEpoch, agent, state)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []M{}
	for rows.Next() {
		s, err := sessionScan(rows)
		if err != nil {
			return nil, err
		}
		if waiting == "" || s.Waiting == (waiting == "true") {
			items = append(items, M{"id": c.digest("session.list", []string{s.ID, s.Member}), "summary": s.summary()})
		}
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	page, err := c.page(items)
	if err != nil {
		return nil, err
	}
	matched := page["items"].([]M)
	for i, item := range matched {
		matched[i] = obj(item, "summary")
	}
	return page, nil
}

func sessionApplications(c *command) (M, error) {
	if err := sessionQuery(c, "limit", "cursor"); err != nil {
		return nil, err
	}
	visible, err := freshLegacyFilter(c)
	if err != nil {
		return nil, err
	}
	items, err := sessionMemberViews(c, `JOIN work_sessions s ON s.id=m.session_id AND s.reserved AND s.state='active'
		JOIN work_accounts o ON o.user_id=s.owner_id AND o.epoch=s.owner_epoch AND o.eligible
		WHERE m.user_id=$1 AND m.epoch=$2 AND m.status='applied' `+visible+` ORDER BY m.applied_at DESC,m.id`, c.actor, c.epoch)
	if err != nil {
		return nil, err
	}
	return c.page(items)
}

func sessionMemberViews(c *command, where string, args ...any) ([]M, error) {
	rows, err := c.tx.Query(c.ctx, sessionMemberSelect+where, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	views := []M{}
	for rows.Next() {
		m, err := sessionScanMember(rows)
		if err != nil {
			return nil, err
		}
		if m.current(c) {
			views = append(views, m.view())
		}
	}
	return views, rows.Err()
}

func sessionProposalViews(c *command, s *sessionRecord) ([]M, error) {
	if s.Role == "observer" {
		return []M{}, nil
	}
	textOnly := ""
	if s.scope != nil {
		textOnly = ` AND EXISTS(SELECT FROM work_session_proposal_scopes ps JOIN work_session_scopes x ON x.session_id=ps.session_id
			WHERE ps.proposal_id=p.id AND ps.kind='text' AND ps.generation=x.generation) `
	}
	rows, err := c.tx.Query(c.ctx, `SELECT p.id::text,p.member_id::text,p.version,p.body,p.expires_at
		FROM work_session_proposals p
		JOIN work_session_members m ON m.id=p.member_id AND m.session_id=p.session_id AND m.status='active' AND m.version=p.member_version
		JOIN work_accounts a ON a.user_id=m.user_id AND a.epoch=m.epoch AND a.eligible
		WHERE p.session_id=$1 AND p.state='pending' AND p.expires_at>clock_timestamp() AND ($2='' OR p.member_id::text=$2)
		`+textOnly+` ORDER BY p.created_at,p.id`, s.ID, s.Member)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	proposals := []M{}
	for rows.Next() {
		var p sessionProposal
		if err = rows.Scan(&p.ID, &p.Member, &p.Version, &p.Body, &p.Expires); err != nil {
			return nil, err
		}
		proposals = append(proposals, M{"proposal_id": p.ID, "member_id": p.Member, "version": sessionVersion("Q", p.Version), "text": p.Body, "expires_at": p.Expires.UTC()})
	}
	return proposals, rows.Err()
}

func sessionDetail(c *command) (M, error) {
	if err := sessionQuery(c); err != nil {
		return nil, err
	}
	s, err := sessionLoad(c, str(c.target, "session_id"), false, false)
	if err != nil {
		return nil, err
	}
	item := s.summary()
	item["member_id"] = nullableID(s.Member)
	item["members"] = []M{}
	if s.Role == "owner" {
		item["members"], err = sessionMemberViews(c, "WHERE m.session_id=$1 AND m.status<>'ended' ORDER BY m.created_at,m.id", s.ID)
		if err != nil {
			return nil, err
		}
	}
	item["proposals"], err = sessionProposalViews(c, s)
	if err != nil {
		return nil, err
	}
	turns, err := sessionTurns(c, s, true)
	if err != nil {
		return nil, err
	}
	item["turns"] = turns["items"]
	return item, nil
}

func sessionTurnPage(c *command) (M, error) {
	if err := sessionQuery(c, "limit", "cursor"); err != nil {
		return nil, err
	}
	s, err := sessionLoad(c, str(c.target, "session_id"), false, false)
	if err != nil {
		return nil, err
	}
	return sessionTurns(c, s, false)
}

const sessionTurnFrom = ` FROM work_session_turns t
	JOIN runs r ON r.id=t.run_id AND r.user_id=$2 AND r.agent_id=$3
	JOIN a2a_context_mappings m ON m.run_id=t.run_id AND m.user_id=$2 AND m.agent_id=$3 AND m.root_context_id=$4
	WHERE t.session_id=$1 AND t.executor_id=$2 `

func sessionTurns(c *command, s *sessionRecord, recent bool) (M, error) {
	sql := "SELECT t.id::text" + sessionTurnFrom + "ORDER BY t.created_at DESC,t.id DESC"
	if recent {
		sql += " LIMIT 20"
	}
	rows, err := c.tx.Query(c.ctx, sql, s.ID, s.Owner, s.Agent, s.Root)
	if err != nil {
		return nil, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	page := M{}
	if recent {
		slices.Reverse(ids)
	} else {
		refs := make([]M, len(ids))
		for i, key := range ids {
			refs[i] = M{"id": key}
		}
		c.query.Set("_session_member", s.Member)
		page, err = c.page(refs)
		c.query.Del("_session_member")
		if err != nil {
			return nil, err
		}
		ids = ids[:0]
		for _, ref := range page["items"].([]M) {
			ids = append(ids, str(ref, "id"))
		}
	}
	turns := make([]M, 0, len(ids))
	for _, tid := range ids {
		t, err := sessionLoadTurn(c, s, tid)
		if err != nil {
			return nil, err
		}
		view, err := t.project(c, s)
		if err != nil {
			return nil, err
		}
		turns = append(turns, view)
	}
	page["items"] = turns
	return page, nil
}

func (t *sessionTurn) sessionActivity(c *command) ([]M, error) {
	rows, err := c.tx.Query(c.ctx, `SELECT sequence,event_type,CASE WHEN event_type='run.message.delta'
		THEN jsonb_strip_nulls(jsonb_build_object('text',payload->'text','role',payload->'role')) ELSE '{}'::jsonb END
		FROM run_events WHERE run_id=$1 AND event_type IN ('run.message.delta','run.progress.changed','run.status.changed','run.tool.delta',
			'run.child.created','run.child.completed','run.interaction.requested','run.interaction.answered','run.interaction.delivered','run.interaction.closed')
		ORDER BY sequence`, t.Run)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []M{}
	var text strings.Builder
	for rows.Next() {
		var kind string
		var payload M
		var sequence int32
		if err = rows.Scan(&sequence, &kind, &payload); err != nil {
			return nil, err
		}
		payload, _ = t.Projection.Event(sequence, kind, payload)
		event := sessionPublicEvent(kind, payload)
		if event == nil {
			continue
		}
		if str(event, "kind") == "message" {
			text.WriteString(str(event, "text"))
		}
		items = append(items, event)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if !sessionTextSafe(text.String()) {
		items = slices.DeleteFunc(items, func(item M) bool { return str(item, "kind") == "message" })
	}
	return items, nil
}
