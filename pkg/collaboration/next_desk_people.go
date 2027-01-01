package collaboration

import (
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/OpenLinker-ai/openlinker-core/pkg/agentgrant"
)

func init() {
	deskSource("rosters", deskRosters)
	deskSource("access", deskAccess)
	deskSource("sessions", deskSessions)
}

func deskRosters(c *command, q deskQuery) ([]deskAction, string, error) {
	if q.Purpose == "desk" && c.feature("rosters") == "disabled" {
		return nil, "", nil
	}
	rows, err := q.firstRows(c, `SELECT m.id::text,m.roster_id::text,m.role,r.revision,m.account_generation,m.invited_at,m.expires_at,m.joined_at,
 EXISTS(SELECT FROM work_roster_members u JOIN users person ON person.id=u.user_id AND person.disabled_at IS NULL AND person.deleted_at IS NULL
 LEFT JOIN work_plan_principals g ON g.user_id=u.user_id WHERE u.roster_id=m.roster_id AND u.role='manager'
 AND u.ended_at IS NULL AND u.account_generation=COALESCE(g.generation,1))
 FROM work_roster_members m JOIN work_rosters r ON r.id=m.roster_id
 LEFT JOIN work_plan_principals p ON p.user_id=m.user_id
 WHERE m.user_id=$1 AND m.account_generation=COALESCE(p.generation,1)
 AND r.closed_at IS NULL AND m.ended_at IS NULL AND (m.expires_at IS NULL OR m.expires_at>$2)
 AND ($3::boolean OR m.role='invited') AND (($4::uuid[] IS NULL AND ($5::uuid IS NULL OR m.id>$5)) OR m.id=ANY($4))
 ORDER BY m.id LIMIT $6`, c.actor, c.now, q.Purpose != "desk", q.Keys, deskAfter(q), max(q.Limit, len(q.Keys)))
	if err != nil {
		return nil, "", err
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (deskAction, error) {
		var a deskAction
		var revision, generation int64
		var role string
		var joined, until *time.Time
		var manager bool
		if err := row.Scan(&a.Key, &a.Object, &role, &revision, &generation, &a.Since, &until, &joined, &manager); err != nil {
			return a, err
		}
		a.Occurrence, a.Version = fmt.Sprintf("%s.%d.%s", a.Key, generation, role), fmt.Sprint(revision)
		a.Kind, a.Role, a.Route, a.Lane, a.Condition = "roster_"+role, "member", "roster", "mine", fmt.Sprint("R", revision)
		a.Target = M{"roster_id": a.Object, "membership_id": a.Key}
		if joined != nil {
			a.Since = *joined
		}
		switch role {
		case "manager":
			a.Role = "owner"
			a.Allowed = deskLegal(c, "roster.transfer", "roster.close")
		case "member":
			a.Allowed = deskLegal(c, "roster.leave")
		case "invited":
			a.Hard = inboxTime(until)
			a.Allowed = deskLegal(c, "roster.accept")
		}
		if !manager || c.feature("rosters") == "disabled" {
			a.Disposition, a.Reason, a.Lane, a.Allowed = "specialist", "manager_unavailable", "verify", nil
		}
		return a, nil
	})
	if err != nil {
		return nil, "", err
	}
	return deskNextRows(q, out)
}

func deskLegal(c *command, kinds ...string) []string {
	out := []string{}
	for _, kind := range kinds {
		if c.enabled(actions[kind]) || c.nextAllowed(nextRules[kind]) {
			out = append(out, kind)
		}
	}
	return out
}

func deskAccess(c *command, q deskQuery) ([]deskAction, string, error) {
	if q.Purpose == "desk" && !c.cfg.AgentSharingOn() {
		return nil, "", nil
	}
	rows, err := q.firstRows(c, `WITH candidates(key,agent,own,state,version,since,expires,usable) AS (
 SELECT g.id::text,g.resource_id::text,g.owner_id=$1,g.status,g.version,
 COALESCE(g.revoked_at,g.decided_at,g.applied_at,g.created_at),g.expires_at,
 a.lifecycle_status='active' AND NOT a.browser_execution_profile AND COALESCE(s.invitations_enabled,false) AND own.id IS NOT NULL
 AND recipient.id IS NOT NULL
 AND NOT EXISTS(SELECT FROM runtime_agent_execution_profiles p WHERE p.agent_id=a.id AND p.execution_profile='browser')
 AND (SELECT count(*) FROM collaboration_grants u WHERE u.resource_id=g.resource_id AND u.status='active')<50
 FROM collaboration_grants g JOIN agents a ON a.id=g.resource_id AND a.creator_id=g.owner_id
 LEFT JOIN agent_owner_settings s ON s.agent_id=a.id
 LEFT JOIN users own ON own.id=g.owner_id AND own.disabled_at IS NULL AND own.deleted_at IS NULL
 LEFT JOIN users recipient ON recipient.id=g.grantee_id AND recipient.disabled_at IS NULL AND recipient.deleted_at IS NULL
 WHERE (g.owner_id=$1 AND g.status='pending' AND g.expires_at>$3)
 OR ($2::boolean AND ((g.owner_id=$1 OR g.grantee_id=$1) AND (g.status='active'
 OR g.status IN ('pending','invited') AND g.expires_at>$3)
 OR g.owner_id=$1 AND g.status='revoked' AND EXISTS(SELECT FROM run_authorization_basis b WHERE b.grant_id=g.id)))
 UNION ALL
 SELECT 'settings:'||a.id::text,a.id::text,true,'settings',1,s.risks_confirmed_at,s.risks_confirmed_at,true
 FROM agents a JOIN agent_owner_settings s ON s.agent_id=a.id AND s.invitations_enabled
 WHERE $2 AND a.creator_id=$1)
 SELECT key,agent,own,state,version,since,expires,usable FROM candidates
 WHERE (($4::text[] IS NULL AND key>$5) OR key=ANY($4)) ORDER BY key LIMIT $6`,
		c.actor, q.Purpose != "desk", c.now, q.Keys, q.After, max(q.Limit, len(q.Keys)))
	if err != nil {
		return nil, "", err
	}
	var revoked []uuid.UUID
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (deskAction, error) {
		var a deskAction
		var agent, state string
		var own, usable bool
		var version int64
		var expires time.Time
		if err := row.Scan(&a.Key, &agent, &own, &state, &version, &a.Since, &expires, &usable); err != nil {
			return a, err
		}
		a.Occurrence, a.Version, a.Route, a.Lane, a.Role, a.Object = a.Key+"."+state, fmt.Sprint(version), "access", "mine", "owner", a.Key
		a.Condition = fmt.Sprint("G", version)
		a.Target = M{"grant_id": a.Key, "agent_id": agent}
		if state == "pending" || state == "invited" {
			a.Hard = expires.UTC()
		}
		if state == "settings" {
			a.Kind, a.Object = "agent_invitations", agent
			a.Occurrence += "." + a.Since.UTC().Format(time.RFC3339Nano)
			a.Target = M{"agent_id": agent}
			a.Condition = ""
			a.Allowed = []string{"invitations.disable"}
		} else if state == "revoked" {
			revoked = append(revoked, uuid.MustParse(a.Key))
			a.Kind, a.Lane = "grant_stop", "verify"
			a.Allowed = []string{"lookup"}
		} else if !own {
			a.Role, a.Kind, a.Lane = "member", "access_membership", "waiting"
			a.Reason = "grant_owner"
		} else if state == "pending" {
			a.Kind = "access_application"
			if usable && c.cfg.AgentSharingMode == "on" {
				a.Allowed = []string{"grant.confirm", "grant.decline", "grant.revoke"}
			} else {
				a.Allowed = []string{"grant.decline", "grant.revoke"}
				a.Reason = "grant_unavailable"
			}
		} else {
			a.Kind = "grant_" + state
			a.Allowed = []string{"grant.revoke"}
		}
		if !c.cfg.AgentSharingOn() {
			a.Disposition, a.Allowed = "specialist", nil
		}
		return a, nil
	})
	if err != nil {
		return nil, "", err
	}
	batch, after, _ := deskNextRows(q, out)
	if len(revoked) == 0 {
		return batch, after, nil
	}
	states, err := agentgrant.RevokedStopStates(c.ctx, c.tx, uuid.MustParse(c.actor), revoked)
	if err != nil {
		return nil, "", err
	}
	out = out[:0]
	for _, a := range batch {
		if a.Kind == "grant_stop" {
			state := states[uuid.MustParse(a.Key)]
			if state == "stopped" {
				continue
			}
			a.Reason, a.Disposition = "stop_unknown", "unknown"
			if state == "requested" {
				a.Reason, a.Disposition = "stop_requested", "specialist"
			}
			a.Version += "." + state
			a.Verify = M{"realm": "access", "allowed": a.Allowed, "last_checked_at": nil}
		}
		out = append(out, a)
	}
	return out, after, nil
}

const deskSessionExecutions = `
 UNION ALL
 SELECT 'x:'||t.id::text,s.id,t.id,
 CASE WHEN rc.state IN ('unconfirmed','failed','unsupported') OR r.cancel_state IN ('unconfirmed','failed','unsupported')
      THEN 'verify_execution'
      WHEN rc.state IN ('requested','delivered','stopping') OR r.cancel_state IN ('requested','delivered','stopping')
      THEN 'wait_stop' ELSE 'wait_execution' END,
 s.owner_epoch=$2,s.revision,COALESCE(rc.requested_at,r.cancel_requested_at,t.created_at),NULL
 FROM work_sessions s JOIN work_session_turns t ON t.session_id=s.id AND t.executor_id=$1
 JOIN runs r ON r.id=t.run_id AND r.user_id=$1
 LEFT JOIN run_cancellations rc ON rc.run_id=r.id
 WHERE s.owner_id=$1 AND (r.status='running' OR rc.state NOT IN ('stopped','too_late')
 OR r.cancel_state NOT IN ('stopped','too_late'))`

func deskSessions(c *command, q deskQuery) ([]deskAction, string, error) {
	if q.Purpose == "desk" && c.feature("sessions") == "disabled" {
		return nil, "", nil
	}
	installed, err := deskHasScopes(c)
	if err != nil {
		return nil, "", err
	}
	fresh, plain := "false", "true"
	if installed {
		fresh = "EXISTS(SELECT FROM work_session_scopes w WHERE w.session_id=s.id)"
		plain = "NOT EXISTS(SELECT FROM work_session_proposal_scopes ps WHERE ps.proposal_id=p.id AND ps.kind='files')"
	}
	executions := ""
	if q.Purpose == "handover" || q.Purpose == "closeout" {
		executions = deskSessionExecutions
	}
	rows, err := q.firstRows(c, `WITH candidates(key,sid,object,category,own,version,since,expires) AS (
 SELECT 'm:'||m.id::text,s.id,m.id,m.status,s.owner_id=$1,m.version,COALESCE(m.confirmed_at,m.applied_at,m.created_at),
 CASE WHEN m.status<>'active' THEN m.expires_at END
 FROM work_session_members m JOIN work_sessions s ON s.id=m.session_id
 JOIN work_accounts a ON a.user_id=s.owner_id AND a.epoch=s.owner_epoch AND a.eligible
 LEFT JOIN work_accounts u ON u.user_id=m.user_id AND u.epoch=m.epoch AND u.eligible
 WHERE s.state='active' AND m.ended_at IS NULL AND (s.owner_id=$1 AND s.owner_epoch=$2 AND (m.status='applied' OR $3)
 OR $3 AND m.user_id=$1 AND m.epoch=$2) AND (m.user_id IS NULL OR u.user_id IS NOT NULL)
 AND (m.status='active' OR m.invite_epoch=$4 AND m.expires_at>$5)
 UNION ALL
 SELECT 'p:'||p.id::text,s.id,p.id,'proposal',s.owner_id=$1,p.version,p.created_at,p.expires_at
 FROM work_session_proposals p JOIN work_sessions s ON s.id=p.session_id
 JOIN work_session_members m ON m.id=p.member_id AND m.session_id=p.session_id AND m.user_id=p.proposer_id
 AND m.epoch=p.epoch AND m.version=p.member_version AND m.status='active' AND m.ended_at IS NULL
 JOIN work_accounts a ON a.user_id=p.proposer_id AND a.epoch=p.epoch AND a.eligible
 JOIN work_accounts o ON o.user_id=s.owner_id AND o.epoch=s.owner_epoch AND o.eligible
 WHERE s.state='active' AND (s.owner_id=$1 AND s.owner_epoch=$2 OR $3 AND p.proposer_id=$1 AND p.epoch=$2)
 AND p.state='pending' AND p.expires_at>$5 AND `+plain+`
 UNION ALL
 SELECT 's:'||s.id::text,s.id,s.id,'session',true,s.revision,s.created_at,NULL
 FROM work_sessions s WHERE $3 AND s.owner_id=$1 AND s.owner_epoch=$2 AND s.state='active'`+executions+`)
 SELECT x.key,x.sid::text,x.object::text,x.category,x.own,x.version,x.since,x.expires,`+fresh+`
 FROM candidates x JOIN work_sessions s ON s.id=x.sid
 WHERE ($6::text[] IS NULL AND x.key>$7 OR x.key=ANY($6)) ORDER BY x.key LIMIT $8`,
		c.actor, c.epoch, q.Purpose != "desk", c.inviteEpoch, c.now, q.Keys, q.After, max(q.Limit, len(q.Keys)))
	if err != nil {
		return nil, "", err
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (deskAction, error) {
		var a deskAction
		var object, state string
		var version int64
		var own, protected bool
		var until *time.Time
		if err := row.Scan(&a.Key, &a.Object, &object, &state, &own, &version, &a.Since, &until, &protected); err != nil {
			return a, err
		}
		a.Kind, a.Route, a.Lane, a.Role, a.Hard = "session_"+state, "session", "mine", "owner", inboxTime(until)
		a.Occurrence, a.Version = a.Key+"."+state, fmt.Sprint(version)
		a.Target = M{"session_id": a.Object}
		if state == "wait_execution" || state == "wait_stop" || state == "verify_execution" {
			a.Kind, a.Reason, a.Disposition, a.Lane = state, state, "specialist", "waiting"
			if state == "verify_execution" {
				a.Lane = "verify"
			}
			if !own || c.feature("sessions") == "disabled" {
				a.Object, a.Target = deskOpaque(c, "session.execution", a.Key), nil
			}
			return a, nil
		}
		if !own {
			a.Role = "member"
		}
		switch state {
		case "proposal":
			a.Target["proposal_id"] = object
			a.Condition = fmt.Sprint("Q", version)
			if !own {
				a.Allowed = deskLegal(c, "session.withdraw")
			} else if protected {
				a.Route = "sharing"
				a.Allowed = deskLegal(c, "fresh.preview")
			} else {
				a.Allowed = deskLegal(c, "session.adopt")
			}
		case "session":
			a.Condition = fmt.Sprint("S", version)
			a.Allowed = deskLegal(c, "session.archive")
		default:
			a.Target["member_id"] = object
			a.Condition = fmt.Sprint("G", version)
			if !own {
				a.Allowed = deskLegal(c, "session.leave")
			} else if state == "applied" {
				a.Allowed = deskLegal(c, "session.confirm", "session.remove")
			} else {
				a.Allowed = deskLegal(c, "session.remove")
			}
		}
		if len(a.Allowed) == 0 {
			a.Lane, a.Reason = "verify", "session_unavailable"
			if c.feature("sessions") == "disabled" {
				a.Disposition = "specialist"
			}
		}
		return a, nil
	})
	if err != nil {
		return nil, "", err
	}
	return deskNextRows(q, out)
}

func deskOperationTarget(t M) string {
	for _, field := range []string{"action_ref", "notice_ref", "proposal_id", "upload_id", "request_ref", "review_id", "offer_id", "round_id", "gate_id", "flow_id", "inclusion_id", "group_id", "run_ref", "member_id", "plan_id"} {
		if v := str(t, field); v != "" && !strings.Contains(v, "/") {
			return v
		}
	}
	return ""
}
