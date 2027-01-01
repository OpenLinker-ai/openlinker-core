package collaboration

import (
	"fmt"
	"time"
)

func init() {
	addRead("/rosters", "rosters", planRosters)
	addRead("/rosters/:roster_id/members", "rosters", planMembers)
	addRead("/rosters/:roster_id/events/:event_ref", "rosters", planRosterReceipt)
	addRead("/rosters/:roster_id/stats", "rosters", planRosterStats)
	addRead("/my/transition", "", planTransition)
	addAction("roster.create", "POST", "/rosters", 201, "", "rosters", planRosterWrite)
	addAction("roster.invite", "POST", "/rosters/:roster_id/invitations", 201, "R", "rosters", planRosterWrite)
	addAction("roster.close", "POST", "/rosters/:roster_id/close", 200, "R", "rosters", planRosterWrite)
	for _, kind := range []string{"accept", "transfer", "leave", "remove"} {
		addAction("roster."+kind, "POST", "/rosters/:roster_id/members/:membership_id/"+kind, 200, "R", "rosters", planRosterWrite)
	}
	for _, kind := range []string{"create", "invite", "accept", "transfer", "remove", "leave", "close"} {
		addGuard("roster."+kind, planRosterGuard)
	}
	allowDrain("roster.leave", "roster.remove", "roster.close")
	allowFinishing("roster.leave", "roster.remove", "roster.close")
}

type planRoster struct {
	ID, Self, Role, Target, TargetRole string
	Revision                           int64
}

const planRosterLive = ` FROM work_roster_members m JOIN work_rosters r ON r.id=m.roster_id
 JOIN users u ON u.id=m.user_id JOIN work_accounts a ON a.user_id=m.user_id
 LEFT JOIN work_plan_principals g ON g.user_id=m.user_id
 WHERE m.ended_at IS NULL AND r.closed_at IS NULL AND u.deleted_at IS NULL AND u.disabled_at IS NULL
 AND m.account_generation=COALESCE(g.generation,1) AND a.eligible AND NOT a.erased
 AND (m.expires_at IS NULL OR m.expires_at>clock_timestamp()) `

func planRosters(c *command) (M, error) {
	if e := planQueries(c, true); e != nil {
		return nil, e
	}
	return planPage(c, `SELECT jsonb_build_object('roster_id',r.id,'name',r.name,'role',m.role,
		'revision','R'||r.revision,'membership_id',m.id)`+planRosterLive+
		`AND m.user_id=$1 AND a.epoch=$2 ORDER BY m.invited_at DESC,m.id`, c.actor, c.epoch)
}

func planRosterLoad(c *command, rid string, write bool) (*planRoster, error) {
	if !isID(rid) {
		return nil, fail(404, "unavailable")
	}
	r := &planRoster{ID: rid}
	lock := " FOR SHARE"
	if write {
		lock = " FOR UPDATE"
	}
	e := c.tx.QueryRow(c.ctx, `SELECT revision FROM work_rosters r WHERE r.id=$1 AND r.closed_at IS NULL
	 AND EXISTS(SELECT 1 FROM work_roster_members m WHERE m.roster_id=r.id AND m.user_id=$2 AND m.ended_at IS NULL)`+lock, rid, c.actor).Scan(&r.Revision)
	if e != nil {
		return nil, e
	}
	if e = c.resample(); e != nil {
		return nil, e
	}
	e = c.tx.QueryRow(c.ctx, "SELECT m.id::text,m.role"+planRosterLive+
		`AND r.id=$1 AND m.user_id=$2 AND a.epoch=$3 FOR SHARE OF a`, rid, c.actor, c.epoch).Scan(&r.Self, &r.Role)
	if e != nil {
		return nil, e
	}
	return r, nil
}

func planMembers(c *command) (M, error) {
	r, e := planRosterLoad(c, str(c.target, "roster_id"), false)
	if e != nil {
		return nil, e
	}
	if r.Role == "invited" {
		return nil, fail(404, "unavailable")
	}
	if e = planQueries(c, false); e != nil {
		return nil, e
	}
	return planPage(c, `SELECT jsonb_build_object('membership_id',m.id,'role',m.role,'display_name',u.display_name,'account_ref',a.applicant_ref)`+
		planRosterLive+`AND r.id=$1 AND (m.role<>'invited' OR $2) ORDER BY (m.role='manager') DESC, m.joined_at NULLS LAST,m.id`, r.ID, r.Role == "manager")
}

func planRosterReceipt(c *command) (M, error) {
	rid, ref := str(c.target, "roster_id"), str(c.target, "event_ref")
	if !isID(rid) || !isID(ref) {
		return nil, fail(404, "unavailable")
	}
	var kind string
	var at time.Time
	e := c.tx.QueryRow(c.ctx, `SELECT e.kind,e.created_at FROM work_roster_events e
	 JOIN work_roster_members m ON m.id=e.membership_id AND m.roster_id=e.roster_id
	 LEFT JOIN work_plan_principals g ON g.user_id=m.user_id
	 WHERE e.roster_id=$1 AND e.id=$2 AND e.kind IN ('leave','remove','close','disabled','expired')
	 AND ((m.user_id=$3 AND m.account_generation=COALESCE(g.generation,1)) OR EXISTS (
	  SELECT 1 FROM work_roster_members cur JOIN work_rosters r ON r.id=cur.roster_id
	  LEFT JOIN work_plan_principals p ON p.user_id=cur.user_id
	  WHERE cur.roster_id=e.roster_id AND cur.user_id=$3 AND cur.role='manager' AND cur.ended_at IS NULL AND r.closed_at IS NULL
	  AND cur.account_generation=COALESCE(p.generation,1) AND cur.joined_at<=e.created_at
	  AND NOT EXISTS (SELECT 1 FROM work_roster_events h WHERE h.roster_id=e.roster_id
	  AND h.kind='transfer' AND h.created_at>=e.created_at)
	 ))`, rid, ref, c.actor).Scan(&kind, &at)
	if e != nil {
		return nil, e
	}
	if len(c.query) != 0 {
		return nil, fail(422, "invalid_query")
	}
	return M{"event_ref": ref, "kind": kind, "status": "ended", "at": at.UTC()}, nil
}

func planRosterInput(c *command) error {
	switch c.kind {
	case "roster.create":
		if exact(c.input, "name") && validText(str(c.input, "name"), 120) {
			return nil
		}
	case "roster.invite":
		if exact(c.input, "account_ref") && isID(str(c.input, "account_ref")) {
			return nil
		}
	case "roster.accept", "roster.leave", "roster.remove", "roster.transfer", "roster.close":
		if exact(c.input) {
			return nil
		}
	}
	return fail(422, "invalid_roster")
}

func (r *planRoster) authorize(c *command) error {
	r.Target = str(c.target, "membership_id")
	switch c.kind {
	case "roster.invite", "roster.close":
		if r.Role != "manager" {
			return fail(404, "unavailable")
		}
		return nil
	case "roster.leave", "roster.accept":
		if r.Target != r.Self || c.kind == "roster.accept" && r.Role != "invited" {
			return fail(404, "unavailable")
		}
		if r.Role == "manager" {
			return fail(409, "transfer_required")
		}
		r.TargetRole = r.Role
	case "roster.remove", "roster.transfer":
		if r.Role != "manager" || !isID(r.Target) || r.Target == r.Self {
			return fail(404, "unavailable")
		}
		e := c.tx.QueryRow(c.ctx, `SELECT m.role`+planRosterLive+`AND r.id=$1 AND m.id=$2 FOR SHARE OF a`, r.ID, r.Target).Scan(&r.TargetRole)
		if e != nil {
			return e
		}
		if r.TargetRole == "manager" || c.kind == "roster.transfer" && r.TargetRole != "member" {
			return fail(409, "invalid_member")
		}
	default:
		return fail(404, "unavailable")
	}
	return c.resample()
}

func (r *planRoster) bindManagement(c *command, transferred bool) error {
	var term string
	e := c.tx.QueryRow(c.ctx, `SELECT e.id::text FROM work_roster_events e
	 WHERE e.roster_id=$1 AND e.kind IN ('create','transfer')
	 AND (NOT $3 AND e.membership_id=$2 OR $3 AND e.kind='transfer' AND e.actor_member=$2)
	 AND NOT EXISTS (SELECT 1 FROM work_roster_events h WHERE h.roster_id=e.roster_id
	 AND h.kind='transfer' AND h.id<>e.id AND h.created_at>=e.created_at)`, r.ID, r.Self, transferred).Scan(&term)
	if e != nil {
		return e
	}
	if c.opRef != "" && c.termID != term {
		return fail(404, "unavailable")
	}
	c.bind("", term)
	return nil
}

func planRosterGuard(c *command, result M) error {
	rid := str(c.target, "roster_id")
	if result != nil && (c.kind == "roster.leave" || c.kind == "roster.close") {
		var permitted bool
		return c.tx.QueryRow(c.ctx, `SELECT true FROM work_roster_events e
		 JOIN work_roster_members m ON m.roster_id=e.roster_id AND m.id=e.actor_member
		 LEFT JOIN work_plan_principals g ON g.user_id=m.user_id WHERE e.id=$1 AND e.roster_id=$2
		 AND e.membership_id=m.id AND m.user_id=$3 AND m.account_generation=COALESCE(g.generation,1)`, str(result, "event_ref"), rid, c.actor).Scan(&permitted)
	}
	if c.kind == "roster.create" {
		if result == nil {
			if len(c.input) == 0 && c.opRef != "" {
				return nil
			}
			return planRosterInput(c)
		}
		rid = str(result, "roster_id")
	}
	r, e := planRosterLoad(c, rid, false)
	if e != nil {
		return e
	}
	switch c.kind {
	case "roster.create", "roster.invite", "roster.remove", "roster.transfer", "roster.close":
		if e = r.bindManagement(c, c.kind == "roster.transfer" && result != nil); e != nil {
			return e
		}
	}
	if result != nil {
		if r.Role == "invited" {
			return fail(404, "unavailable")
		}
		var permitted bool
		if c.kind == "roster.remove" {
			return c.tx.QueryRow(c.ctx, `SELECT true FROM work_roster_events WHERE id=$1 AND roster_id=$2
			 AND actor_member=$3 AND membership_id=$4 AND kind='remove'`, str(result, "event_ref"), rid, r.Self, str(c.target, "membership_id")).Scan(&permitted)
		}
		return c.tx.QueryRow(c.ctx, `SELECT true`+planRosterLive+`AND r.id=$1 AND m.id=$2 AND (m.role<>'invited' OR $3)`,
			r.ID, str(result, "membership_id"), r.Role == "manager").Scan(&permitted)
	}
	if e = r.authorize(c); e != nil {
		return e
	}
	if len(c.input) == 0 && c.opRef != "" {
		return nil
	}
	return planRosterInput(c)
}

func (r *planRoster) result(member string) M {
	return M{"roster_id": r.ID, "membership_id": member, "revision": fmt.Sprint("R", r.Revision)}
}

func (r *planRoster) event(c *command, member, kind string) (string, error) {
	var ref string
	e := c.tx.QueryRow(c.ctx, `INSERT INTO work_roster_events(roster_id,membership_id,kind,actor_member,created_at)
		VALUES($1,$2,$3,$4,$5) RETURNING id::text`, r.ID, member, kind, r.Self, c.now).Scan(&ref)
	if e == nil && (kind == "create" || kind == "transfer") {
		c.bind("", ref)
	}
	return ref, e
}

func planRosterNew(c *command) (M, error) {
	generation, e := planCheckAccount(c, c.actor, c.epoch, false)
	if e != nil {
		return nil, e
	}
	r := planRoster{ID: id(), Self: id(), Revision: 1, Role: "manager"}
	if _, e = c.tx.Exec(c.ctx, "INSERT INTO work_rosters(id,name,created_at) VALUES ($1,$2,$3)", r.ID, str(c.input, "name"), c.now); e != nil {
		return nil, e
	}
	_, e = c.tx.Exec(c.ctx, `INSERT INTO work_roster_members(id,roster_id,user_id,account_generation,role,invited_at,joined_at)
	 VALUES($1,$2,$3,$4,'manager',$5,$5)`, r.Self, r.ID, c.actor, generation, c.now)
	if e != nil {
		return nil, e
	}
	_, e = r.event(c, r.Self, "create")
	return r.result(r.Self), e
}

func (r *planRoster) invite(c *command) error {
	var user string
	var epoch int64
	e := c.tx.QueryRow(c.ctx, `SELECT user_id::text,epoch FROM work_accounts
	 WHERE applicant_ref=$1 AND eligible AND NOT erased AND user_id<>$2 FOR SHARE`, str(c.input, "account_ref"), c.actor).Scan(&user, &epoch)
	if e != nil {
		return e
	}
	gen, e := planCheckAccount(c, user, epoch, false)
	if e != nil {
		return e
	}
	if e = c.resample(); e != nil {
		return e
	}
	_, e = c.tx.Exec(c.ctx, `WITH ended AS (
	 UPDATE work_roster_members SET ended_at=LEAST(expires_at,$4)
	 WHERE roster_id=$1 AND user_id=$2 AND ended_at IS NULL AND (account_generation<>$3 OR expires_at<=$4)
	 RETURNING id,roster_id,account_generation)
	 INSERT INTO work_roster_events(roster_id,membership_id,kind,created_at)
	 SELECT roster_id,id,CASE WHEN account_generation<>$3 THEN 'disabled' ELSE 'expired' END,$4 FROM ended`, r.ID, user, gen, c.now)
	if e != nil {
		return e
	}
	r.Target = id()
	tag, e := c.tx.Exec(c.ctx, `INSERT INTO work_roster_members(id,roster_id,user_id,account_generation,role,invited_at,expires_at)
	 VALUES($1,$2,$3,$4,'invited',$5,$5::timestamptz+interval '168 hours') ON CONFLICT DO NOTHING`, r.Target, r.ID, user, gen, c.now)
	if e != nil {
		return e
	}
	if tag.RowsAffected() != 1 {
		return fail(409, "already_listed")
	}
	return nil
}

func (r *planRoster) transfer(c *command) error {
	for _, step := range []struct{ member, from, to string }{{r.Self, "manager", "member"}, {r.Target, "member", "manager"}} {
		tag, e := c.tx.Exec(c.ctx, `UPDATE work_roster_members SET role=$4
		 WHERE id=$1 AND roster_id=$2 AND role=$3 AND ended_at IS NULL`, step.member, r.ID, step.from, step.to)
		if e != nil {
			return e
		}
		if tag.RowsAffected() != 1 {
			return fail(409, "invalid_member")
		}
	}
	return nil
}

func (r *planRoster) end(c *command, kind string) (M, error) {
	if kind == "close" {
		r.Target = r.Self
	}
	_, e := c.tx.Exec(c.ctx, `WITH ended AS (
	 UPDATE work_roster_members SET ended_at=$3 WHERE roster_id=$1 AND (id=$2 OR $4) AND ended_at IS NULL
	 RETURNING id,roster_id)
	 INSERT INTO work_roster_events(roster_id,membership_id,kind,actor_member,created_at)
	 SELECT roster_id,id,'close',$2,$3 FROM ended WHERE id<>$2`, r.ID, r.Target, c.now, kind == "close")
	if e != nil {
		return nil, e
	}
	if kind == "close" {
		if _, e = c.tx.Exec(c.ctx, "UPDATE work_rosters SET closed_at=$2,name=NULL,stats_approved_at=NULL WHERE id=$1", r.ID, c.now); e != nil {
			return nil, e
		}
	}
	ref, e := r.event(c, r.Target, kind)
	if e != nil {
		return nil, e
	}
	return M{"outcome": "ended", "event_ref": ref}, nil
}

func planRosterWrite(c *command) (M, error) {
	if e := planRosterInput(c); e != nil {
		return nil, e
	}
	if c.kind == "roster.create" {
		return planRosterNew(c)
	}
	r, e := planRosterLoad(c, str(c.target, "roster_id"), true)
	if e != nil {
		return nil, e
	}
	if e = r.authorize(c); e != nil {
		return nil, e
	}
	if e = c.match("R", r.Revision); e != nil {
		return nil, e
	}
	if _, e = c.tx.Exec(c.ctx, "UPDATE work_rosters SET revision=revision+1 WHERE id=$1", r.ID); e != nil {
		return nil, e
	}
	r.Revision++
	kind := c.kind[len("roster."):]
	switch kind {
	case "invite":
		e = r.invite(c)
	case "accept":
		tag, err := c.tx.Exec(c.ctx, `UPDATE work_roster_members SET role='member',joined_at=$2,expires_at=NULL
		 WHERE id=$1 AND role='invited' AND expires_at>clock_timestamp() AND ended_at IS NULL`, r.Target, c.now)
		if err != nil {
			return nil, err
		}
		if tag.RowsAffected() != 1 {
			return nil, fail(404, "unavailable")
		}
	case "transfer":
		e = r.transfer(c)
	case "leave", "remove", "close":
		return r.end(c, kind)
	default:
		return nil, fail(404, "unavailable")
	}
	if e != nil {
		return nil, e
	}
	_, e = r.event(c, r.Target, kind)
	return r.result(r.Target), e
}

func planRosterCleanup(c *command) error {
	_, e := c.tx.Exec(c.ctx, `WITH stale AS (
	 SELECT m.id,m.roster_id,LEAST(m.expires_at,g.lost_at,$1) AS at,
	  CASE WHEN g.generation>m.account_generation AND (m.expires_at IS NULL OR g.lost_at<m.expires_at) THEN 'disabled' ELSE 'expired' END AS reason
	 FROM work_roster_members m JOIN work_rosters r ON r.id=m.roster_id
	 LEFT JOIN work_plan_principals g ON g.user_id=m.user_id
	 WHERE m.ended_at IS NULL AND (m.expires_at<=$1 OR m.account_generation<>COALESCE(g.generation,1))
	 ORDER BY r.id,m.id LIMIT 64 FOR UPDATE OF r SKIP LOCKED
	), ended AS (
	 UPDATE work_roster_members m SET ended_at=s.at FROM stale s WHERE m.id=s.id AND m.ended_at IS NULL
	 RETURNING m.id,m.roster_id,s.reason,s.at
	), events AS (
	 INSERT INTO work_roster_events(roster_id,membership_id,kind,created_at) SELECT roster_id,id,reason,at FROM ended
	) UPDATE work_rosters SET revision=revision+1 WHERE id IN (SELECT roster_id FROM ended)`, c.now)
	return e
}
