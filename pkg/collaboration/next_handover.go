package collaboration

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

func init() {
	deskSource("plans", deskPlans)
	deskSource("personal", deskTransition)
}

func deskResponsibilities(c *command) (M, error) { return deskDutyList(c, "handover") }
func deskCloseout(c *command) (M, error)         { return deskDutyList(c, "closeout") }

func deskCloseoutDetail(c *command) (M, error) {
	if len(c.query) != 0 {
		return nil, fail(422, "invalid_filter")
	}
	if !c.eligible || !c.nextState.eligible || !c.nextState.coherent {
		return nil, fail(404, "unavailable")
	}
	r, err := deskResolve(c, "closeout", str(c.target, "responsibility_ref"))
	if err != nil {
		return nil, err
	}
	m, err := r.detail(c)
	if err != nil {
		return nil, err
	}
	m["responsibility_ref"] = r.responsibility
	m["checked_at"] = c.now
	return m, nil
}

func deskDutyList(c *command, purpose string) (M, error) {
	p, err := deskOpenPage(c, purpose)
	if err != nil {
		return nil, err
	}
	live, err := p.scan(c)
	if err != nil {
		return nil, err
	}
	states := map[string]string{}
	for name, fence := range p.Fences {
		states[name] = "clear"
		if fence.State != "ready" {
			states[name] = "unknown"
		} else if !deskApplicable(c, name) {
			states[name] = "not_applicable"
		}
	}
	for _, r := range live {
		if r.Disposition == "unknown" {
			states[r.source] = "unknown"
			p.Complete = false
		} else if states[r.source] != "unknown" {
			states[r.source] = "unresolved"
		}
	}
	var generation int64
	if purpose == "handover" {
		err = c.tx.QueryRow(c.ctx, `SELECT generation FROM work_handover_fences WHERE user_id=$1 AND epoch=$2`, c.actor, c.epoch).Scan(&generation)
		if errors.Is(err, pgx.ErrNoRows) {
			for _, r := range live {
				if r.Kind == "owner" || r.Kind == "lead" || r.Kind == "reviewer" {
					states["work"] = "unknown"
					p.Complete = false
				}
			}
		} else if err != nil {
			return nil, err
		}
	}
	coverage := []M{}
	for _, name := range slices.Sorted(maps.Keys(states)) {
		v := M{"source": name, "state": states[name]}
		if f := p.Fences[name]; f.After != "" {
			v["cursor"], err = p.cursor(c, "source", 0, "", name, f.After)
			if err != nil {
				return nil, err
			}
		}
		coverage = append(coverage, v)
	}
	rows := []M{}
	seen := []*deskRow{}
	k := p.Pos
	for ; k < len(p.Members) && len(rows) < p.Filter.Limit; k++ {
		r, ok := live[p.Members[k].Ref]
		if !ok {
			continue
		}
		seen = append(seen, r)
		state := "unresolved"
		disposition := r.Disposition
		if disposition == "" {
			disposition = "original"
		}
		if disposition == "unknown" {
			state = "unknown"
		}
		rows = append(rows, M{
			"responsibility_ref": r.responsibility, "action_ref": r.ref, "source": r.source, "domain": r.source,
			"kind": r.Kind, "role": r.Role, "state": state, "disposition": disposition, "reason": inboxOptional(r.Reason),
			"route_kind": r.Route, "object_ref": r.Object, "target": r.targetView(), "revision": r.revision,
			"label": inboxOptional(r.Label), "allowed": r.Allowed, "allowed_actions": r.Allowed, "condition": inboxOptional(r.Condition),
			"checked_at": p.AsOf.UTC(), "recheck_at": inboxNullable(r.NextCheck),
		})
	}
	if err = deskRemember(c, purpose, seen); err != nil {
		return nil, err
	}
	cleared := p.Complete && len(states) > 0 && len(p.Members) == 0 && len(live) == 0
	result := M{"items": rows, "coverage": coverage, "checked_at": p.AsOf.UTC(), "complete": p.Complete, "cleared": cleared, "next": nil, "updates": p.Updates}
	if k < len(p.Members) {
		result["next"], err = p.cursor(c, purpose, k, "", "", "")
	}
	if err == nil && cleared && purpose == "handover" && generation > 0 {
		c.nextMetric("handover_checked", "handover", "", c.actor, generation, p.AsOf, time.Time{})
	}
	return result, err
}

func deskPlans(c *command, q deskQuery) ([]deskAction, string, error) {
	if q.Purpose == "desk" && c.feature("plans") == "disabled" {
		return nil, "", nil
	}
	return deskTransitionList(c, q, planScheduleTransition, []any{c.actor, c.epoch, c.now, c.incarnation}, true)
}

func deskTransition(c *command, q deskQuery) ([]deskAction, string, error) {
	if q.Purpose == "desk" {
		return nil, "", nil
	}
	return deskTransitionList(c, q, planPersonalTransition, []any{c.actor, c.epoch, c.now, c.incarnation, c.inviteEpoch, c.sources, c.p1Sources}, false)
}

func deskTransitionList(c *command, q deskQuery, query string, params []any, plans bool) ([]deskAction, string, error) {
	n := len(params)
	include := "category IN ('credential','agent_credential','agent') OR category='source' AND status='needs_check'"
	if plans {
		include = "true"
	}
	if q.Purpose == "desk" {
		include = "status IN ('needs_check','holder_action')"
	}
	sql := fmt.Sprintf(`WITH f(category,reference,status,responsible,at) AS (%s), visible AS (
 SELECT category||':'||reference AS key,category,reference,status,responsible,at FROM f
 WHERE status<>'ended' AND (%s)) SELECT key,category,reference,status,responsible,at
 FROM visible WHERE ($%d::text[] IS NULL AND key>$%d OR key=ANY($%d::text[])) ORDER BY key LIMIT $%d`,
		query, include, n+1, n+2, n+1, n+3)
	limit := q.Limit
	if len(q.Keys) > 0 {
		limit = len(q.Keys)
	}
	rows, err := c.tx.Query(c.ctx, sql, append(params, q.Keys, q.After, limit)...)
	if err != nil {
		return nil, "", err
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (deskAction, error) {
		var a deskAction
		var ref, state string
		if err := row.Scan(&a.Key, &a.Kind, &ref, &state, &a.Reason, &a.Since); err != nil {
			return a, err
		}
		a.Occurrence, a.Version, a.Role, a.Route, a.Object, a.Lane = a.Key, state+"."+a.Since.UTC().Format(time.RFC3339Nano), "owner", "access", ref, "mine"
		if plans {
			a.Route = "plan"
			a.Object, _, _ = strings.Cut(ref, "/")
			a.Target = M{"plan_id": a.Object}
			switch a.Kind {
			case "plan":
				if c.enabled(actions["plan.disable"]) {
					a.Allowed = []string{"plan.disable"}
				}
			case "period":
				a.Target["period_ref"] = ref
			default:
				a.Target = M{"reference": ref}
			}
		} else {
			a.Target = M{"reference": ref}
		}
		if state == "needs_check" {
			a.Lane = "verify"
			a.Disposition = "specialist"
		}
		return a, nil
	})
	if err != nil {
		return nil, "", err
	}
	if plans && len(out) > 0 {
		ids := []string{}
		for _, a := range out {
			if a.Kind == "plan" {
				ids = append(ids, a.Object)
			}
		}
		if len(ids) > 0 {
			rev := map[string]int64{}
			current, err := c.tx.Query(c.ctx, "SELECT id::text,revision FROM work_plans WHERE id=ANY($1::uuid[]) AND owner_id=$2", ids, c.actor)
			if err != nil {
				return nil, "", err
			}
			for current.Next() {
				var key string
				var version int64
				if err = current.Scan(&key, &version); err != nil {
					current.Close()
					return nil, "", err
				}
				rev[key] = version
			}
			if err = current.Err(); err != nil {
				return nil, "", err
			}
			for i := range out {
				a := &out[i]
				if a.Kind == "plan" && rev[a.Object] > 0 {
					a.Condition = fmt.Sprint("A", rev[a.Object])
					a.Version = a.Condition
				}
			}
		}
	}
	return deskNextRows(q, out)
}

func deskNextRows(q deskQuery, rows []deskAction) ([]deskAction, string, error) {
	if len(q.Keys) == 0 && len(rows) >= q.Limit {
		return rows, rows[len(rows)-1].Key, nil
	}
	return rows, "", nil
}
