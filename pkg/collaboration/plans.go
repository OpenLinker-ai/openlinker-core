package collaboration

import (
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

func init() {
	addRead("/plans", "plans", planList)
	addRead("/plans/:plan_id", "plans", planRead)
	addRead("/plans/:plan_id/periods", "plans", planPeriods)
	addRead("/plan-connections", "plans", planConnections)
	addRead("/plans/:plan_id/bindings", "plans", planBindings)
	addRead("/plans/:plan_id/events", "plans", planEvents)
	addAction("plan.create", "POST", "/plans", 201, "", "plans", planWrite)
	addAction("plan.edit", "PATCH", "/plans/:plan_id", 200, "A", "plans", planWrite)
	addAction("plan.manual", "POST", "/plans/:plan_id/periods/:period_key/manual", 201, "K", "plans", planManual)
	addAction("plan.bind", "POST", "/plans/:plan_id/bindings", 201, "A", "plans", planWrite)
	addAction("plan.unbind", "POST", "/plans/:plan_id/bindings/:binding_id/remove", 200, "A", "plans", planWrite)
	addAction("plan.replace", "POST", "/plans/:plan_id/replace", 201, "A", "plans", planWrite)
	for _, kind := range []string{"enable", "disable", "delete"} {
		addAction("plan."+kind, "POST", "/plans/:plan_id/"+kind, 200, "A", "plans", planWrite)
	}
	for _, kind := range []string{"create", "edit", "manual", "bind", "unbind", "replace", "enable", "disable", "delete"} {
		addGuard("plan."+kind, planGuard)
	}
	allowDrain("plan.disable", "plan.delete", "plan.unbind")
	allowFinishing("plan.disable", "plan.delete", "plan.unbind")
	onMode(planMode)
	onTick(planTick)
	onChange(planChanged)
}

type workPlan struct {
	ID, Owner, Name, Goal                             string
	Calendar                                          planCalendar
	Template                                          M
	Epoch, Generation, Incarnation, Revision, Version int64
	Enabled, Replaced                                 bool
	Created, Active, From                             time.Time
	Next, Last                                        *time.Time
	NextKey, Successor                                string
}

const planFields = `SELECT p.id::text,p.owner_id::text,p.owner_epoch,p.account_generation,p.incarnation,
 p.name,p.goal,p.calendar,p.zone,p.enabled,p.revision,p.rule_version,COALESCE(p.coverage_from,p.created_at),p.active_from,
 p.next_at,COALESCE(p.next_key,''),p.last_adjudicated,p.replaced_by IS NOT NULL,COALESCE(s.id::text,''),
 r.local_time,r.day_no,r.template,r.effective_from
 FROM work_plans p JOIN work_plan_rules r ON r.plan_id=p.id AND r.version=p.rule_version
 LEFT JOIN work_plans s ON s.id=p.replaced_by AND s.deleted_at IS NULL AND s.owner_id=p.owner_id
 AND s.goal=p.goal AND s.account_generation=p.account_generation AND (p.goal='agent' OR s.owner_epoch=p.owner_epoch) `

const planIsMine = ` p.owner_id=$1 AND p.deleted_at IS NULL AND (p.goal='agent' OR p.owner_epoch=$2)
 AND p.account_generation=COALESCE((SELECT generation FROM work_plan_principals WHERE user_id=p.owner_id),1)
 AND EXISTS(SELECT 1 FROM users u WHERE u.id=p.owner_id AND u.disabled_at IS NULL AND u.deleted_at IS NULL)`

func planScan(c *command, row pgx.Row) (*workPlan, error) {
	var p workPlan
	e := row.Scan(&p.ID, &p.Owner, &p.Epoch, &p.Generation, &p.Incarnation, &p.Name, &p.Goal, &p.Calendar.Unit, &p.Calendar.Zone,
		&p.Enabled, &p.Revision, &p.Version, &p.Created, &p.Active, &p.Next, &p.NextKey, &p.Last, &p.Replaced, &p.Successor,
		&p.Calendar.Clock, &p.Calendar.Day, &p.Template, &p.From)
	if p.Incarnation != c.incarnation {
		p.Enabled, p.Next, p.NextKey = false, nil, ""
	}
	return &p, e
}

func planLoad(c *command, pid string, lock bool) (*workPlan, error) {
	if !isID(pid) {
		return nil, fail(404, "unavailable")
	}
	if lock {
		var ok bool
		e := c.tx.QueryRow(c.ctx, `SELECT true FROM work_plans WHERE id=$1 AND deleted_at IS NULL AND ($2::uuid IS NULL OR owner_id=$2) FOR UPDATE`, pid, planOptional(c.actor)).Scan(&ok)
		if e != nil {
			return nil, e
		}
		if e = c.resample(); e != nil {
			return nil, e
		}
	}
	if c.actor == "" {
		return planScan(c, c.tx.QueryRow(c.ctx, planFields+` WHERE p.id=$1 AND p.deleted_at IS NULL`, pid))
	}
	return planScan(c, c.tx.QueryRow(c.ctx, planFields+" WHERE "+planIsMine+" AND p.id=$3", c.actor, c.epoch, pid))
}

func planOptional(v string) any {
	if v == "" {
		return nil
	}
	return v
}

func planRows(c *command, q string, args ...any) ([]M, error) {
	rows, e := c.tx.Query(c.ctx, q, args...)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	result := []M{}
	for rows.Next() {
		var m M
		if e := rows.Scan(&m); e != nil {
			return nil, e
		}
		result = append(result, m)
	}
	return result, rows.Err()
}

func planPage(c *command, q string, args ...any) (M, error) {
	rows, e := planRows(c, q, args...)
	if e != nil {
		return nil, e
	}
	for n, row := range rows {
		var key string
		switch {
		case str(row, "event_ref") != "":
			key = str(row, "event_ref")
		case str(row, "membership_id") != "":
			key = str(row, "membership_id")
		case str(row, "binding_id") != "":
			key = str(row, "binding_id")
		case str(row, "connection_id") != "":
			key = str(row, "connection_id") + "/" + str(row, "object_ref")
		case str(row, "reference") != "":
			key = str(row, "category") + "/" + str(row, "reference")
		default:
			return nil, fail(503, "unavailable")
		}
		rows[n] = M{"id": key, "value": row}
	}
	page, e := c.page(rows)
	if e != nil {
		return nil, e
	}
	items, ok := page["items"].([]M)
	if !ok {
		return nil, fail(503, "unavailable")
	}
	for n, m := range items {
		items[n] = obj(m, "value")
	}
	return page, nil
}

func planQueries(c *command, view bool) error {
	for key, values := range c.query {
		if c.kind == "/plan-connections" && key == "plan_id" && len(values) == 1 && isID(values[0]) {
			continue
		}
		if len(values) != 1 || (key != "cursor" && key != "limit" && !(view && key == "view" && values[0] == "mine")) {
			return fail(422, "invalid_query")
		}
	}
	return nil
}

func (p *workPlan) result() M {
	return M{"plan_id": p.ID, "revision": fmt.Sprint("A", p.Revision), "enabled": p.Enabled}
}

func (p *workPlan) effective() time.Time {
	if p.Active.After(p.From) {
		return p.Active
	}
	return p.From
}

func (p *workPlan) display() M {
	v := p.result()
	v["name"], v["goal"], v["calendar"], v["zone"] = p.Name, p.Goal, p.Calendar.Unit, p.Calendar.Zone
	v["rule"] = M{"local_time": p.Calendar.Clock, "day": p.Calendar.Day, "template": p.Template}
	v["rule_version"], v["effective_from"], v["next_at"] = p.Version, p.effective().UTC(), p.Next
	v["replaced"], v["successor_id"] = p.Replaced, planOptional(p.Successor)
	return v
}

func planList(c *command) (M, error) {
	if e := planQueries(c, true); e != nil {
		return nil, e
	}
	rows, e := c.tx.Query(c.ctx, planFields+" WHERE "+planIsMine+" ORDER BY p.created_at DESC,p.id", c.actor, c.epoch)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	result := []M{}
	for rows.Next() {
		p, e := planScan(c, rows)
		if e != nil {
			return nil, e
		}
		result = append(result, p.display())
	}
	if e := rows.Err(); e != nil {
		return nil, e
	}
	return c.page(result)
}

func planRead(c *command) (M, error) {
	p, e := planLoad(c, str(c.target, "plan_id"), false)
	if e != nil {
		return nil, e
	}
	if len(c.query) != 0 {
		return nil, fail(422, "invalid_query")
	}
	return p.display(), nil
}

func planCheckAccount(c *command, user string, epoch int64, personal bool) (int64, error) {
	var current, generation int64
	var active bool
	e := c.tx.QueryRow(c.ctx, `SELECT epoch,eligible AND NOT erased FROM work_accounts WHERE user_id=$1 FOR SHARE`, user).Scan(&current, &active)
	if e != nil {
		return 0, e
	}
	if !personal && (!active || current != epoch) {
		return 0, fail(404, "unavailable")
	}
	e = c.tx.QueryRow(c.ctx, `SELECT COALESCE((SELECT generation FROM work_plan_principals WHERE user_id=u.id),1)
		FROM users u WHERE id=$1 AND disabled_at IS NULL AND deleted_at IS NULL`, user).Scan(&generation)
	if e != nil {
		return 0, e
	}
	return generation, nil
}

func (p *workPlan) qualified(c *command) error {
	gen, e := planCheckAccount(c, p.Owner, p.Epoch, p.Goal == "agent")
	if e != nil {
		return e
	}
	if p.Generation != gen {
		return fail(404, "unavailable")
	}
	return c.resample()
}

func planCurrent(c *command, p *workPlan) bool {
	return c.mode == "on" && c.feature("plans") == "on" && p.Enabled && p.Incarnation == c.incarnation && !c.now.Before(p.Active)
}

func planValidateRule(p *workPlan, rule M) error {
	if !validText(p.Name, 120) || !exact(rule, "local_time", "day", "template") {
		return fail(422, "invalid_plan")
	}
	p.Calendar.Clock = str(rule, "local_time")
	p.Calendar.Day = int(num(rule, "day"))
	if _, e := p.Calendar.location(); e != nil {
		return fail(422, "invalid_calendar")
	}
	p.Template = obj(rule, "template")
	switch p.Goal {
	case "draft":
		if _, e := validateDraft(p.Template); e != nil {
			return e
		}
	case "agent":
		if !exact(p.Template, "agent_id", "input") || !isID(str(p.Template, "agent_id")) || obj(p.Template, "input") == nil {
			return fail(422, "invalid_target")
		}
	default:
		return fail(422, "invalid_plan")
	}
	return nil
}

func planParse(input M) (*workPlan, error) {
	if !exact(input, "name", "goal", "calendar", "zone", "rule") {
		return nil, fail(422, "invalid_plan")
	}
	p := &workPlan{Name: str(input, "name"), Goal: str(input, "goal"), Calendar: planCalendar{Unit: str(input, "calendar"), Zone: str(input, "zone")}}
	if e := planValidateRule(p, obj(input, "rule")); e != nil {
		return nil, e
	}
	return p, nil
}

func planShape(c *command, p *workPlan) error {
	switch c.kind {
	case "plan.create", "plan.replace":
		v, e := planParse(c.input)
		if e != nil {
			return e
		}
		if p != nil && (v.Goal != p.Goal || v.Calendar.Unit == p.Calendar.Unit && v.Calendar.Zone == p.Calendar.Zone) {
			return fail(422, "invalid_replacement")
		}
	case "plan.edit":
		if !exact(c.input, "name", "rule") {
			return fail(422, "invalid_plan")
		}
		draft := *p
		draft.Name = str(c.input, "name")
		return planValidateRule(&draft, obj(c.input, "rule"))
	case "plan.bind":
		if p.Goal != "draft" || !exact(c.input, "connection_id", "object_ref") || !isID(str(c.input, "connection_id")) || !validText(str(c.input, "object_ref"), 128) {
			return fail(422, "invalid_binding")
		}
	case "plan.manual":
		if !exact(c.input, "manual_id", "reason", "seen_count") || !isID(str(c.input, "manual_id")) || !validText(str(c.input, "reason"), 1000) || num(c.input, "seen_count") < 0 {
			return fail(422, "invalid_manual")
		}
		if _, e := p.Calendar.key(str(c.target, "period_key")); e != nil {
			return fail(422, "invalid_period")
		}
	case "plan.enable", "plan.disable", "plan.delete", "plan.unbind":
		if !exact(c.input) {
			return fail(422, "invalid_plan")
		}
		if c.kind == "plan.unbind" && !isID(str(c.target, "binding_id")) {
			return fail(404, "unavailable")
		}
	default:
		return fail(422, "invalid_plan")
	}
	return nil
}

func planGuard(c *command, result M) error {
	pid := str(c.target, "plan_id")
	if c.kind == "plan.create" {
		if result == nil {
			if len(c.input) == 0 && c.opRef != "" {
				return nil
			}
			return planShape(c, nil)
		}
		pid = str(result, "plan_id")
	}
	if result != nil && c.kind == "plan.delete" {
		var exists bool
		return c.tx.QueryRow(c.ctx, `SELECT true FROM work_plans WHERE id=$1 AND owner_id=$2 AND deleted_at IS NOT NULL`, pid, c.actor).Scan(&exists)
	}
	p, e := planLoad(c, pid, false)
	if e != nil {
		return e
	}
	if result != nil {
		if c.kind == "plan.bind" {
			var linked bool
			return c.tx.QueryRow(c.ctx, "SELECT true"+planBindingSources+planBindingLive+" AND b.id=$4", p.ID, c.actor, c.epoch, str(result, "binding_id")).Scan(&linked)
		}
		if c.kind == "plan.manual" {
			var ok bool
			return c.tx.QueryRow(c.ctx, `SELECT true FROM work_plan_occurrences WHERE plan_id=$1 AND period_key=$2 AND manual_id=$3`, pid, str(c.target, "period_key"), str(result, "manual_id")).Scan(&ok)
		}
		if c.kind == "plan.replace" {
			_, e = planLoad(c, str(result, "successor_id"), false)
		}
		return e
	}
	if c.opRef != "" && len(c.input) == 0 && c.kind != "plan.unbind" {
		return nil
	}
	if e := planShape(c, p); e != nil {
		return e
	}
	if c.kind == "plan.unbind" {
		var exists bool
		return c.tx.QueryRow(c.ctx, "SELECT true FROM work_plan_bindings WHERE id=$1 AND plan_id=$2 AND ended_at IS NULL", str(c.target, "binding_id"), p.ID).Scan(&exists)
	}
	if c.kind == "plan.bind" {
		return planCanBind(c, p)
	}
	return nil
}

func planAccountBudget(c *command, owner string) error {
	_, e := c.tx.Exec(c.ctx, "SELECT pg_advisory_xact_lock(hashtextextended('work/plans/'||$1::text,0))", owner)
	if e != nil {
		return e
	}
	return c.resample()
}

func planCreate(c *command, p *workPlan, first time.Time) (M, error) {
	var e error
	p.ID, p.Owner, p.Epoch, p.Incarnation = id(), c.actor, c.epoch, c.incarnation
	p.Generation, e = planCheckAccount(c, p.Owner, p.Epoch, false)
	if e != nil {
		return nil, e
	}
	if p.Goal == "agent" {
		if e = planAgentTarget(c, p.Owner, p.Template); e != nil {
			return nil, e
		}
	}
	if e = planAccountBudget(c, p.Owner); e != nil {
		return nil, e
	}
	if p.Goal == "agent" {
		if e = planRunBudget(c, p.Owner, ""); e != nil {
			return nil, e
		}
	}
	var count int
	e = c.tx.QueryRow(c.ctx, `SELECT count(*) FROM work_plans WHERE owner_id=$1 AND deleted_at IS NULL AND replaced_by IS NULL AND account_generation=$2 AND (owner_epoch=$3 OR goal='agent')`, p.Owner, p.Generation, p.Epoch).Scan(&count)
	if e != nil {
		return nil, e
	}
	if count >= 50 && first.IsZero() {
		return nil, retryAfter(60)
	}
	var coverage any
	if !first.After(c.now) {
		first = c.now
	} else {
		coverage = first
	}
	p.Enabled, p.Revision, p.Version, p.From, p.Active = true, 1, 1, c.now, first
	next, e := p.Calendar.next(first)
	if e != nil {
		return nil, e
	}
	_, e = c.tx.Exec(c.ctx, `INSERT INTO work_plans(id,owner_id,owner_epoch,account_generation,incarnation,name,goal,calendar,zone,enabled,active_from,created_at,updated_at,next_at,next_key,coverage_from)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,true,$10,$11,$11,$12,$13,$14)`, p.ID, p.Owner, p.Epoch, p.Generation, c.incarnation, p.Name, p.Goal, p.Calendar.Unit, p.Calendar.Zone, first, c.now, next.Due, next.Key, coverage)
	if e != nil {
		return nil, e
	}
	if e = p.writeRule(c); e != nil {
		return nil, e
	}
	return p.result(), nil
}

func (p *workPlan) writeRule(c *command) error {
	_, e := c.tx.Exec(c.ctx, `INSERT INTO work_plan_rules(plan_id,version,local_time,day_no,template,effective_from,enabled) VALUES ($1,$2,$3,$4,$5,$6,$7)`,
		p.ID, p.Version, p.Calendar.Clock, p.Calendar.Day, p.Template, p.From, p.Enabled)
	return e
}

func planWrite(c *command) (M, error) {
	if c.kind == "plan.create" {
		p, e := planParse(c.input)
		if e != nil {
			return nil, e
		}
		return planCreate(c, p, time.Time{})
	}
	p, e := planLoad(c, str(c.target, "plan_id"), true)
	if e != nil {
		return nil, e
	}
	if e = planShape(c, p); e != nil {
		return nil, e
	}
	if e = c.match("A", p.Revision); e != nil {
		return nil, e
	}
	if e = p.qualified(c); e != nil {
		return nil, e
	}
	if p.Replaced && c.kind != "plan.delete" {
		return nil, fail(409, "plan_replaced")
	}
	if c.kind == "plan.bind" || c.kind == "plan.unbind" {
		return planBindingWrite(c, p)
	}
	if c.kind == "plan.enable" && p.Enabled || c.kind == "plan.disable" && !p.Enabled && p.Incarnation == c.incarnation {
		return p.result(), nil
	}
	if c.kind == "plan.delete" {
		if e = planRetire(c, p.ID); e != nil {
			return nil, e
		}
		return M{"plan_id": p.ID, "outcome": "deleted"}, nil
	}
	previous := *p
	var successor string
	switch c.kind {
	case "plan.edit":
		p.Name = str(c.input, "name")
		if e = planValidateRule(p, obj(c.input, "rule")); e != nil {
			return nil, e
		}
	case "plan.replace":
		replacement, err := planParse(c.input)
		if err != nil {
			return nil, err
		}
		current, err := p.Calendar.period(c.now)
		if err != nil {
			return nil, err
		}
		stop := current.End
		if p.Active.After(stop) {
			stop = p.Active
		}
		first, err := replacement.Calendar.boundary(stop)
		if err != nil {
			return nil, err
		}
		created, err := planCreate(c, replacement, first)
		if err != nil {
			return nil, err
		}
		successor = str(created, "plan_id")
		p.Enabled = false
	case "plan.enable":
		if p.Incarnation != c.incarnation {
			if e = planStopInputs(c, p.ID, false); e != nil {
				return nil, e
			}
		}
		p.Enabled = true
	case "plan.disable":
		p.Enabled = false
	default:
		return nil, fail(422, "invalid_plan")
	}
	if p.Enabled && p.Goal == "agent" {
		if e = planAgentTarget(c, p.Owner, p.Template); e != nil {
			return nil, e
		}
		if c.kind == "plan.enable" {
			if e = planAccountBudget(c, p.Owner); e != nil {
				return nil, e
			}
			if e = planRunBudget(c, p.Owner, ""); e != nil {
				return nil, e
			}
		}
	}
	if e = c.resample(); e != nil {
		return nil, e
	}

	var last time.Time
	if p.Last != nil {
		last = *p.Last
	}
	p.From = planRuleBoundary(c.now, p.From, last)
	if previous.Enabled && c.kind == "plan.edit" {
		if e = planStage(c, &previous, p.From); e != nil {
			return nil, e
		}
	}
	p.Version++
	p.Revision++
	if c.kind == "plan.enable" && p.From.After(p.Active) {
		p.Active = p.From
	}
	var nextKey, nextAt any
	if p.Enabled {
		upcoming, err := p.Calendar.next(p.effective())
		if err != nil {
			return nil, err
		}
		nextKey, nextAt = upcoming.Key, upcoming.Due
	} else if e = planStopInputs(c, p.ID, c.kind == "plan.replace"); e != nil {
		return nil, e
	}
	_, e = c.tx.Exec(c.ctx, `UPDATE work_plan_rules SET effective_to=$2 WHERE plan_id=$1 AND effective_to IS NULL`, p.ID, p.From)
	if e != nil {
		return nil, e
	}
	if e = p.writeRule(c); e != nil {
		return nil, e
	}
	_, e = c.tx.Exec(c.ctx, `UPDATE work_plans SET name=$2,enabled=$3,active_from=$4,updated_at=$5,next_at=$6,next_key=$7,
		revision=$8,rule_version=$9,incarnation=$10,replaced_by=$11 WHERE id=$1`, p.ID, p.Name, p.Enabled, p.Active, c.now, nextAt, nextKey, p.Revision, p.Version, c.incarnation, planOptional(successor))
	if e != nil {
		return nil, e
	}
	result := p.result()
	if successor != "" {
		delete(result, "enabled")
		result["successor_id"] = successor
	}
	return result, nil
}

func planStopInputs(c *command, pid string, unbind bool) error {
	_, e := c.tx.Exec(c.ctx, `UPDATE work_plan_jobs SET status='ignored',reason='disabled',processed_at=$2 WHERE plan_id=$1 AND processed_at IS NULL`, pid, c.now)
	if e != nil {
		return e
	}
	_, e = c.tx.Exec(c.ctx, `UPDATE work_plan_occurrences SET status='missed',resolved_at=$2,claim_id=NULL,next_attempt_at=NULL WHERE plan_id=$1 AND status='pending'`, pid, c.now)
	if e != nil {
		return e
	}
	if unbind {
		_, e = c.tx.Exec(c.ctx, `UPDATE work_plan_bindings SET ended_at=$2,high_version=NULL,high_digest=NULL WHERE plan_id=$1 AND ended_at IS NULL`, pid, c.now)
	}
	return e
}
