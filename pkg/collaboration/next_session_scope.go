package collaboration

import (
	"errors"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
)

const freshEnvironment = "native_readonly_v1"

type freshHost struct {
	node, token, worker, name, isolation string
	policy, cost, nativeGeneration       int64
	files                                bool
}

type freshScope struct {
	freshHost
	state                   string
	generation, incarnation int64
	closed                  bool
}

type freshAudience struct {
	ref     string
	members []M
	owner   M
	pending int64
}

func freshInstalled(c *command) (bool, error) {
	var exists bool
	err := c.tx.QueryRow(c.ctx, `SELECT to_regclass('public.work_session_scopes') IS NOT NULL`).Scan(&exists)
	return exists, err
}

func freshCanonicalUser(c *command, user string) bool {
	return c.cfg != nil && (c.cfg.WorkNextPilotUsers == "*" || slices.Contains(strings.Split(c.cfg.WorkNextPilotUsers, ","), user))
}

func freshLoadScope(c *command, s *sessionRecord, write bool) error {
	if !s.Reserved {
		return nil
	}
	ok, err := freshInstalled(c)
	if err != nil || !ok {
		return err
	}
	lock := " FOR SHARE"
	if write {
		lock = " FOR UPDATE"
	}
	var x freshScope
	err = c.tx.QueryRow(c.ctx, `SELECT node_id::text,credential_id::text,worker_id,isolation_ref,policy_version,cost_cents,
		allow_files,state,generation,incarnation,closed_at IS NOT NULL,native_generation FROM work_session_scopes WHERE session_id=$1`+lock, s.ID).
		Scan(&x.node, &x.token, &x.worker, &x.isolation, &x.policy, &x.cost, &x.files, &x.state, &x.generation, &x.incarnation, &x.closed, &x.nativeGeneration)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	s.scope = &x
	if c.kind == "session.leave" || c.kind == "session.remove" {
		return nil
	}
	if x.incarnation != c.incarnation || c.nextMode("fresh_sessions") == "disabled" || !freshCanonicalUser(c, s.Owner) {
		return sessionUnavailable()
	}
	if x.closed && s.Role != "owner" && c.kind != "session.withdraw" {
		return sessionUnavailable()
	}
	if x.state == "sealed" && s.Member != "" {
		var found bool
		err = c.tx.QueryRow(c.ctx, `SELECT EXISTS(SELECT FROM work_fixed_audiences f WHERE f.session_id=$1 AND f.generation=$2
			AND members @> jsonb_build_array(jsonb_build_object('member_id',$3::text,'user_id',$4::text,'epoch',$5::bigint,'version',3,'role',$6::text)))`,
			s.ID, x.generation, s.Member, c.actor, c.epoch, s.Role).Scan(&found)
		if err != nil {
			return err
		}
		if !found {
			return sessionUnavailable()
		}
	}
	return nil
}

func freshLegacyFilter(c *command) (string, error) {
	ok, err := freshInstalled(c)
	if err != nil || !ok {
		return "", err
	}
	if c.nextMode("fresh_sessions") == "disabled" {
		return ` AND NOT EXISTS(SELECT FROM work_session_scopes z WHERE z.session_id=s.id) `, nil
	}
	return ` AND NOT EXISTS(SELECT FROM work_session_scopes z WHERE z.session_id=s.id AND
		(z.incarnation<>(SELECT incarnation FROM work_mode WHERE singleton) OR (z.closed_at IS NOT NULL AND s.owner_id<>$1)
		 OR NOT COALESCE((SELECT enabled FROM work_next_members WHERE user_id=s.owner_id),(SELECT all_users FROM work_next_control WHERE singleton)))) `, nil
}

func freshLegacyChange(c *command, s *sessionRecord) error {
	x := s.scope
	if x == nil {
		return nil
	}
	switch c.kind {
	case "session.remove", "session.leave":
		return nil
	case "session.withdraw":
		pid := str(c.target, "proposal_id")
		if !isID(pid) {
			return sessionUnavailable()
		}
		var text bool
		if err := c.tx.QueryRow(c.ctx, `SELECT EXISTS(SELECT FROM work_session_proposal_scopes WHERE proposal_id=$1 AND session_id=$2 AND kind='text')`, pid, s.ID).Scan(&text); err != nil {
			return err
		}
		if !text || (s.Role != "proposer" && s.Role != "owner") {
			return sessionUnavailable()
		}
		return nil
	case "session.archive":
		if x.closed && c.input["archived"] != true {
			return sessionStale()
		}
		return nil
	case "session.rename":
		return nil
	case "session.apply", "session.invite", "session.confirm":
		if x.state != "gathering" {
			return sessionStale()
		}
	case "session.propose":
		if x.state != "sealed" {
			return sessionStale()
		}
	default:
		return sessionUnavailable()
	}
	if c.nextMode("fresh_sessions") != "on" || x.closed {
		return sessionUnavailable()
	}
	if _, err := freshCurrentAudience(c, s); err != nil {
		return err
	}
	return freshFindHost(c, s, false, true)
}

func freshCurrentAudience(c *command, s *sessionRecord) (*freshAudience, error) {
	x := s.scope
	if x == nil || !s.Reserved {
		return nil, sessionUnavailable()
	}
	var ownerDisplay, ownerRef string
	var ownerOK, fixed bool
	var pending int64
	err := c.tx.QueryRow(c.ctx, `SELECT coalesce(u.display_name,''),a.applicant_ref,
		coalesce(g.enabled,n.all_users) AND a.pilot AND a.eligible AND NOT a.erased AND a.invalidated_at IS NULL AND u.disabled_at IS NULL,
		(SELECT count(*) FROM work_session_members WHERE session_id=$3 AND status IN ('invited','applied')),
		$4::text='gathering' OR EXISTS(SELECT FROM work_fixed_audiences WHERE session_id=$3 AND generation=$5 AND members=work_fixed_members($3))
		FROM work_accounts a JOIN users u ON u.id=a.user_id JOIN work_next_control n ON n.singleton AND n.initialized
		LEFT JOIN work_next_members g ON g.user_id=a.user_id WHERE a.user_id=$1 AND a.epoch=$2`,
		s.Owner, s.OwnerEpoch, s.ID, x.state, x.generation).Scan(&ownerDisplay, &ownerRef, &ownerOK, &pending, &fixed)
	if err != nil {
		return nil, err
	}
	if !ownerOK || !fixed || !freshCanonicalUser(c, s.Owner) {
		return nil, sessionUnavailable()
	}
	rows, err := c.tx.Query(c.ctx, `SELECT m.id::text,m.user_id::text,m.epoch,m.role,m.version,
		coalesce(u.display_name,''),coalesce(a.applicant_ref,''),coalesce(g.enabled,n.all_users) AND
		coalesce(a.pilot AND a.eligible AND NOT a.erased AND a.invalidated_at IS NULL AND u.disabled_at IS NULL,false)
		FROM work_session_members m JOIN work_next_control n ON n.singleton
		LEFT JOIN work_accounts a ON a.user_id=m.user_id AND a.epoch=m.epoch
		LEFT JOIN users u ON u.id=m.user_id LEFT JOIN work_next_members g ON g.user_id=m.user_id
		WHERE m.session_id=$1 AND m.status='active' ORDER BY m.user_id,m.epoch,m.id`, s.ID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	people := &freshAudience{owner: M{"account_ref": ownerRef, "display_name": ownerDisplay}, members: []M{}, pending: pending}
	facts := []any{s.ID, s.Owner, s.OwnerEpoch, x.incarnation, x.generation, pending}
	for rows.Next() {
		var mid, uid, role, name, ref string
		var epoch, version int64
		var allowed bool
		if err = rows.Scan(&mid, &uid, &epoch, &role, &version, &name, &ref, &allowed); err != nil {
			return nil, err
		}
		if !allowed || !freshCanonicalUser(c, uid) || version != 3 {
			return nil, sessionUnavailable()
		}
		facts = append(facts, []any{mid, uid, epoch, role, version})
		people.members = append(people.members, M{"member_id": mid, "role": role, "account_ref": ref, "display_name": name})
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	people.ref = c.digest("fresh.audience", facts)
	return people, nil
}

const freshHostSelect = `SELECT s.node_id::text,s.credential_id::text,s.worker_id,a.name,
	('readonly_input.v1'=ANY(s.features) AND 'readonly_input.v1'=ANY(n.features)),a.price_per_call_cents,b.generation,b.native_binding
	FROM runtime_sessions s JOIN runtime_nodes n ON n.node_id=s.node_id
	JOIN runtime_session_attachments h ON h.runtime_session_id=s.runtime_session_id AND h.core_instance_id=s.attached_core_instance_id AND h.detached_at IS NULL
	JOIN agents a ON a.id=s.agent_id AND a.connection_mode='runtime' AND a.lifecycle_status='active' AND NOT a.browser_execution_profile
	JOIN runtime_native_bindings b ON b.agent_id=a.id AND b.operator_id=a.creator_id AND b.enabled
		AND public.runtime_native_matches(s.features,b.native_binding) AND public.runtime_native_matches(n.features,b.native_binding)
	JOIN agent_tokens t ON t.id=s.credential_id AND t.agent_id=a.id AND t.creator_user_id=a.creator_id AND t.status='active_runtime'
		AND t.revoked_at IS NULL AND (t.expires_at IS NULL OR t.expires_at>clock_timestamp()) AND 'agent:pull'=ANY(t.scopes)
	JOIN runtime_wire_contracts w ON w.runtime_contract_id=s.runtime_contract_id AND w.runtime_contract_digest=s.runtime_contract_digest AND w.support_tier='current'
	WHERE s.agent_id=$1 AND s.status='active' AND n.status='active' AND n.revoked_at IS NULL
	AND s.protocol_version=2 AND n.protocol_version=2 AND n.runtime_contract_digest=s.runtime_contract_digest AND n.runtime_contract_id=s.runtime_contract_id
	AND s.heartbeat_at BETWEEN clock_timestamp()-interval '2 minutes' AND clock_timestamp()
	AND n.last_seen_at BETWEEN clock_timestamp()-interval '2 minutes' AND clock_timestamp()
	AND s.drain_requested_at IS NULL AND n.draining_at IS NULL AND 'fresh_session.v1'=ANY(s.features) AND 'fresh_session.v1'=ANY(n.features)
	AND NOT EXISTS(SELECT FROM runtime_agent_execution_profiles ep WHERE ep.agent_id=a.id AND ep.execution_profile='browser')
	ORDER BY s.node_id,s.credential_id,s.worker_id,s.session_epoch DESC LIMIT 101 `

func freshHosts(c *command, agent, owner string, epoch int64, lock bool) ([]freshHost, error) {
	q := freshHostSelect
	if lock {
		q += "FOR SHARE OF a,s,n,t,h,b NOWAIT"
	}
	rows, err := c.tx.Query(c.ctx, q, agent)
	if err != nil {
		return nil, hostLockFailure(err)
	}
	defer rows.Close()
	hosts := make([]freshHost, 0)
	for rows.Next() {
		h := freshHost{policy: 1}
		var price int64
		var binding string
		if err = rows.Scan(&h.node, &h.token, &h.worker, &h.name, &h.files, &price, &h.nativeGeneration, &binding); err != nil {
			return nil, err
		}
		h.isolation = c.digest("fresh.host", []any{owner, epoch, c.incarnation, agent, h.node, h.token, h.worker, h.policy, h.files, price, h.cost, freshEnvironment, h.nativeGeneration, binding})
		hosts = append(hosts, h)
	}
	if err = rows.Err(); err != nil {
		return nil, hostLockFailure(err)
	}
	if len(hosts) > 100 {
		return nil, fail(503, "isolation_unavailable")
	}
	return hosts, nil
}

func freshFindHost(c *command, s *sessionRecord, files, lock bool) error {
	x := s.scope
	if x == nil || x.closed || x.incarnation != c.incarnation || s.State != "active" || c.nextMode("fresh_sessions") != "on" ||
		files && (!x.files || c.nextMode("proposal_files") != "on") {
		return sessionStale()
	}
	hosts, err := freshHosts(c, s.Agent, s.Owner, s.OwnerEpoch, lock)
	if err != nil {
		return err
	}
	for _, h := range hosts {
		if h.isolation == x.isolation && h.nativeGeneration == x.nativeGeneration && h.node == x.node && h.token == x.token && h.worker == x.worker && h.policy == x.policy && h.files == x.files && h.cost == x.cost {
			return c.resample()
		}
	}
	return sessionStale()
}
