package collaboration

import (
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

func init() {
	addRead("/personal-plans/capabilities", "plans", personalPlanCapabilities)
	addRead("/personal-plans", "plans", personalPlans)
	addRead("/roster-events/:event_ref", "rosters", rosterEventByReference)
}

func rosterEventByReference(c *command) (M, error) {
	ref := str(c.target, "event_ref")
	if !isID(ref) {
		return nil, fail(404, "unavailable")
	}
	var rid string
	if err := c.tx.QueryRow(c.ctx, "SELECT roster_id::text FROM work_roster_events WHERE id=$1", ref).Scan(&rid); err != nil {
		return nil, err
	}
	c.target["roster_id"] = rid
	return planRosterReceipt(c)
}

func personalPlanCapabilities(c *command) (M, error) {
	if len(c.query) > 0 {
		return nil, fail(422, "invalid_query")
	}
	out := c.identity()
	out["mode"] = c.mode
	out["features"] = []string{"plans"}
	out["allowed_actions"] = []string{"plan.disable", "plan.delete"}
	return out, nil
}

const personalPlanOwner = ` p.owner_id=$1 AND p.goal='agent' AND
 p.account_generation=COALESCE((SELECT generation FROM work_plan_principals WHERE user_id=p.owner_id),1)`

func personalPlans(c *command) (M, error) {
	if err := planQueries(c, false); err != nil {
		return nil, err
	}
	rows, err := c.tx.Query(c.ctx, `SELECT p.id::text,p.name,p.zone,p.enabled AND p.incarnation=$2,p.revision,
 CASE WHEN p.incarnation=$2 AND p.enabled THEN p.next_at END,p.replaced_by IS NOT NULL
 FROM work_plans p WHERE `+personalPlanOwner+` AND p.deleted_at IS NULL ORDER BY p.created_at DESC,p.id`, c.actor, c.incarnation)
	if err != nil {
		return nil, err
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (M, error) {
		var pid, name, zone string
		var enabled, replaced bool
		var next *time.Time
		var revision int64
		if err := row.Scan(&pid, &name, &zone, &enabled, &revision, &next, &replaced); err != nil {
			return nil, err
		}
		return M{"plan_id": pid, "name": name, "zone": zone, "enabled": enabled, "revision": fmt.Sprint("A", revision), "next_at": next, "replaced": replaced}, nil
	})
	if err != nil {
		return nil, err
	}
	return c.page(items)
}

func (c *command) personalPlanTarget(kind string, target M) error {
	if kind != "plan.disable" && kind != "plan.delete" && kind != "/plans/:plan_id/periods" {
		return fail(404, "unavailable")
	}
	pid := str(target, "plan_id")
	if !isID(pid) {
		return fail(404, "unavailable")
	}
	var ok bool
	return c.tx.QueryRow(c.ctx, "SELECT true FROM work_plans p WHERE "+personalPlanOwner+" AND p.id=$2", c.actor, pid).Scan(&ok)
}

func (c *command) personalAccess() error {
	if c.realm != "work" || c.feature("plans") == "disabled" {
		return fail(404, "unavailable")
	}
	c.personalOnly = true
	switch c.kind {
	case "operations.issue":
		return c.personalPlanTarget(str(c.input, "kind"), obj(c.input, "target"))
	case "plan.disable", "plan.delete", "/plans/:plan_id/periods":
		return c.personalPlanTarget(c.kind, c.target)
	case "operations.get", "operations.settle":
		return nil
	case "operations.recent":
		if c.query.Get("intent_id") == "" && c.query.Get("op_ref") == "" {
			return fail(404, "unavailable")
		}
		fallthrough
	case "/personal-plans", "/personal-plans/capabilities":
		var ok bool
		return c.tx.QueryRow(c.ctx, `SELECT true FROM work_plans p WHERE `+personalPlanOwner+` AND
   (p.deleted_at IS NULL OR EXISTS(SELECT 1 FROM work_operations o WHERE o.realm='work' AND o.user_id=$1
    AND o.epoch=$2 AND o.kind='plan.delete' AND o.state='committed' AND o.target->>'plan_id'=p.id::text AND o.retain_until>$3)) LIMIT 1`, c.actor, c.epoch, c.now).Scan(&ok)
	default:
		return fail(404, "unavailable")
	}
}
