package collaboration

import (
	"fmt"
	"time"
)

func init() { deskSource("checks", checkDesk) }

type checkDeskEntry struct {
	view       checkView
	mine       string
	run        *regressionRun
	used       int
	blocked    string
	proofState string
}

func checkDesk(c *command, q deskQuery) ([]deskAction, string, error) {
	if !c.eligible || !c.cfg.WorkItemsOn() {
		return nil, "", nil
	}
	active := c.nextMode("tracking") != "disabled"
	closings := q.Purpose == "closeout" || q.Purpose == "handover"
	if !active && !closings {
		return nil, "", nil
	}
	installed, e := checkHasTable(c, "work_check_groups")
	if e != nil {
		return nil, "", e
	}
	if !installed {
		if active {
			return nil, "", fail(503, "checks_unavailable")
		}
		return nil, "", nil
	}
	regression, e := checkHasTable(c, "work_regression_runs")
	if e != nil {
		return nil, "", e
	}
	if !regression && c.nextMode("regression") != "disabled" {
		return nil, "", fail(503, "checks_unavailable")
	}
	pending := ""
	if regression {
		pending = ` UNION SELECT group_id FROM work_regression_runs WHERE actor=$1 AND epoch=$2 AND cleared_at IS NULL`
	}
	keys := q.Keys
	after := ""
	if len(keys) == 0 {
		refs, e := inboxIDs(c, `SELECT id::text FROM (
  SELECT g.id FROM work_terms t JOIN work_check_groups g ON g.item_id=t.item_id AND (g.required OR t.id=g.lead_term)
  WHERE t.user_id=$1 AND t.epoch=$2 AND t.ended_at IS NULL AND t.slot='L' AND g.ended_at IS NULL`+pending+`
  ) a WHERE $3::uuid IS NULL OR a.id>$3 ORDER BY a.id LIMIT $4`, c.actor, c.epoch, deskAfter(q), q.Limit)
		if e != nil {
			return nil, "", e
		}
		keys, after = deskKeys(q, refs)
	}
	if len(keys) == 0 {
		return nil, after, nil
	}
	cat, e := checkCatalogLoad(c.cfg)
	if e != nil {
		return nil, "", e
	}
	rows, e := c.tx.Query(c.ctx, `SELECT g.id::text,g.item_id::text,g.required,g.revision,g.binding_epoch,COALESCE(g.binding_digest,''),g.created_at,g.ended_at,
 COALESCE(g.lead_term::text,''),COALESCE(g.connection_ref::text,''),p.settings,i.state,i.due_at,i.body_until,
 COALESCE(lead.id::text,''),COALESCE(x.id::text,''),COALESCE(x.provider_ref::text,''),COALESCE(x.external_subject,''),COALESCE(x.credential_ref,''),COALESCE(x.evidence_ref,''),
 COALESCE(x.installation,0),COALESCE(x.installation_epoch,0),COALESCE(x.scope_epoch,0),COALESCE(x.version,0),x.expires_at,x.verified_at
 FROM work_check_groups g JOIN work_check_policies p ON p.id=g.policy_ref JOIN work_items i ON i.id=g.item_id
 LEFT JOIN work_terms lead ON lead.item_id=i.id AND lead.user_id=$1 AND lead.epoch=$2 AND lead.ended_at IS NULL AND lead.slot='L' AND (g.required OR lead.id=g.lead_term)
  AND i.frozen_at IS NULL AND i.cleared_at IS NULL AND i.closed_at IS NULL AND (i.body_until IS NULL OR i.body_until>$3)
 LEFT JOIN work_check_connections x ON x.id=g.connection_ref AND x.actor=$1 AND x.epoch=$2 AND x.revoked_at IS NULL AND x.expires_at>$3 AND x.verified_at<=$3
  AND x.deployment=$4 AND x.incarnation=$5 AND lead.id=g.lead_term
 WHERE g.id=ANY($6::uuid[]) AND (i.hold_until IS NULL OR i.hold_until>$3)`, c.actor, c.epoch, c.now, c.deployment, c.incarnation, keys)
	if e != nil {
		return nil, "", e
	}
	entries := map[string]*checkDeskEntry{}
	for rows.Next() {
		var g checkGroup
		var x checkConnection
		var mine string
		var i item
		var expires, verified *time.Time
		if e = rows.Scan(&g.id, &g.item, &g.required, &g.revision, &g.bindingEpoch, &g.binding, &g.created, &g.ended, &g.lead, &g.connection, &g.settings, &i.State, &i.DueAt, &i.BodyUntil,
			&mine, &x.id, &x.provider, &x.subject, &x.credential, &x.evidence, &x.installation, &x.installationEpoch, &x.scope, &x.version, &expires, &verified); e != nil {
			rows.Close()
			return nil, "", e
		}
		i.ID = g.item
		entry := &checkDeskEntry{view: checkView{g: &g, i: &i, cat: cat}, mine: mine}
		inst := cat.installations[x.provider]
		if x.id != "" && expires != nil && verified != nil && checkCredAvailable(inst) && num(inst, "installation") == x.installation && num(inst, "epoch") == x.installationEpoch {
			x.grants = map[string]map[string]time.Time{}
			x.expires = *expires
			x.verified = *verified
			entry.view.conn = &x
		}
		entries[g.id] = entry
	}
	if e = rows.Err(); e != nil {
		return nil, "", e
	}
	if e = checkDeskTargets(c, keys, entries); e != nil {
		return nil, "", e
	}
	if regression {
		if e = checkDeskRuns(c, keys, entries); e != nil {
			return nil, "", e
		}
	}
	out := []deskAction{}
	for _, key := range keys {
		entry := entries[key]
		if entry == nil {
			continue
		}
		values, e := entry.actions(c, q, active)
		if e != nil {
			return nil, "", e
		}
		out = append(out, values...)
	}
	return out, after, nil
}

func checkDeskTargets(c *command, keys []string, entries map[string]*checkDeskEntry) error {
	rows, e := c.tx.Query(c.ctx, `SELECT t.group_id::text,t.id::text,t.target_ref::text,COALESCE(t.observation_ref::text,''),t.freshness,t.branch,COALESCE(t.evidence_digest,''),
 t.repository,t.pull_id,t.generation,t.dirty_seq,t.covered_seq,t.evidence_epoch,t.snapshot,t.observed_at,t.planned_at,t.next_check_at,
 COALESCE(k.stage,0),k.remind_at,j.grants,o.observed_at
 FROM work_check_targets t JOIN work_check_groups g ON g.id=t.group_id AND g.ended_at IS NULL
 JOIN work_terms a ON a.item_id=g.item_id AND a.user_id=$1 AND a.epoch=$2 AND a.ended_at IS NULL AND a.slot='L' AND (g.required OR g.lead_term=a.id)
 LEFT JOIN work_check_observations o ON o.id=t.observation_ref AND o.target_id=t.id
 LEFT JOIN LATERAL (SELECT stage,remind_at FROM work_target_contacts WHERE target_id=t.id AND observation_ref=t.observation_ref AND lead_term=g.lead_term
 AND binding_epoch=g.binding_epoch ORDER BY stage DESC LIMIT 1) k ON true
 LEFT JOIN LATERAL (SELECT jsonb_object_agg(z.purpose,(extract(epoch FROM z.expires_at)*1000000)::bigint) AS grants FROM work_connection_grants z
 JOIN work_check_connections x ON x.id=z.connection_ref AND x.scope_epoch=z.scope_epoch AND x.evidence_ref=z.evidence_ref AND x.actor=$1 AND x.epoch=$2
 WHERE z.target_ref=t.target_ref AND z.repository=t.repository AND z.pull_id=t.pull_id AND z.connection_ref=g.connection_ref AND z.revoked_at IS NULL AND z.expires_at>$3) j ON true
 WHERE t.group_id=ANY($4::uuid[]) ORDER BY t.group_id,t.position`, c.actor, c.epoch, c.now, keys)
	if e != nil {
		return e
	}
	defer rows.Close()
	for rows.Next() {
		var t checkTarget
		var group string
		var grants map[string]int64
		if e = rows.Scan(&group, &t.id, &t.ref, &t.observation, &t.freshness, &t.branch, &t.digest, &t.repo, &t.pull, &t.generation, &t.dirty, &t.covered, &t.evidence, &t.snapshot, &t.observed, &t.planned, &t.next, &t.stage, &t.reminder, &grants, &t.firstObserved); e != nil {
			return e
		}
		entry := entries[group]
		if entry == nil || entry.mine == "" {
			continue
		}
		v := &entry.view
		v.targets = append(v.targets, t)
		if v.conn != nil {
			v.conn.grants[t.ref] = map[string]time.Time{}
			for purpose, expiry := range grants {
				v.conn.grants[t.ref][purpose] = time.UnixMicro(expiry).UTC()
			}
		}
	}
	return rows.Err()
}

func checkDeskRuns(c *command, keys []string, entries map[string]*checkDeskEntry) error {
	rows, e := c.tx.Query(c.ctx, `SELECT r.id::text,r.group_id::text,r.status,r.reason,r.revision,r.seq,r.actor::text,r.epoch,r.lead_term::text,r.binding_epoch,r.connection_ref::text,r.incarnation,
 r.provider_ref::text,r.created_at,r.next_check_at,r.permitted_at,r.stop_requested_at,r.cleared_at,r.unknown_at,r.ended_at,r.applicable,COALESCE(r.proof_ref::text,''),x.authority_ref,r.business_key,b.used,COALESCE(b.blocked,''),r.dependencies
 FROM work_regression_budgets b JOIN work_regression_runs r ON r.group_id=b.group_id AND r.seq=b.last_seq
 JOIN work_regression_custody x ON r.business_key=x.business_key WHERE b.group_id=ANY($1::uuid[]) AND
 (r.actor=$2 AND r.epoch=$3 OR EXISTS(SELECT FROM work_terms t WHERE t.item_id=b.item_id AND t.slot='L' AND t.user_id=$2 AND t.epoch=$3 AND t.ended_at IS NULL))`,
		keys, c.actor, c.epoch)
	if e != nil {
		return e
	}
	defer rows.Close()
	for rows.Next() {
		var r regressionRun
		var used int
		var blocked string
		if e = rows.Scan(&r.id, &r.group, &r.status, &r.reason, &r.revision, &r.seq, &r.actor, &r.epoch, &r.lead, &r.binding, &r.connection, &r.incarnation, &r.provider,
			&r.created, &r.next, &r.permitted, &r.stopped, &r.cleared, &r.unknown, &r.ended, &r.applicable, &r.proof, &r.authority, &r.key, &used, &blocked, &r.dependencies); e != nil {
			return e
		}
		if entry := entries[r.group]; entry != nil {
			entry.run = &r
			entry.used = used
			entry.blocked = blocked
		}
	}
	if e = rows.Err(); e != nil {
		return e
	}
	if c.nextMode("required_checks") == "disabled" {
		return nil
	}
	refs := map[string][]string{}
	for _, entry := range entries {
		r := entry.run
		if r != nil && r.applicable && isID(r.proof) && entry.mine == r.lead {
			refs[r.proof] = r.dependencies
		}
	}
	if len(refs) == 0 {
		return nil
	}
	states, e := requiredProofStates(c, refs)
	if e != nil {
		return e
	}
	for _, entry := range entries {
		if r := entry.run; r != nil {
			entry.proofState = states[r.proof]
		}
	}
	return nil
}

func (d *checkDeskEntry) actions(c *command, q deskQuery, active bool) ([]deskAction, error) {
	v := &d.view
	g := v.g
	rows := []deskAction{}
	mine := d.mine != "" && g.ended == nil && active
	base := deskAction{Key: g.id, Version: g.x(), ItemID: g.item, Role: "L", Route: "checks", Object: g.id, Since: g.created, Target: M{"item_id": g.item, "group_id": g.id}, Condition: g.x(), Disposition: "original"}
	if v.i.DueAt != nil {
		base.Due = *v.i.DueAt
	}
	if v.i.BodyUntil != nil {
		base.Hard = *v.i.BodyUntil
	}
	if r := d.run; r != nil && r.cleared == nil && (mine || r.actor == c.actor && r.epoch == c.epoch) {
		if !r.mayInspect(c, v.cat) {
			return nil, fail(503, "custody_unavailable")
		}
		row := base
		row.Kind, row.Lane, row.Reason, row.Since, row.NextCheck = "regression", "waiting", r.status, r.created, r.next
		row.Target = M{"group_id": g.id, "run_ref": r.id}
		if mine {
			row.Target["item_id"] = g.item
		} else {
			row.ItemID, row.Due, row.Hard, row.Role = "", time.Time{}, time.Time{}, "operator"
		}
		row.Occurrence = fmt.Sprint(r.id, "/", r.seq, "/", r.lead, "/", r.status)
		row.Condition = fmt.Sprint("E", r.revision)
		row.Version = row.Condition
		if r.mayStop(c, v.cat) {
			row.Allowed = deskLegal(c, "regression.stop")
		}
		if r.status == "stop_requested" || r.status == "unknown" || r.status == "quarantined" {
			row.Lane = "verify"
			row.Verify = M{"realm": "regression", "run_ref": r.id, "last_checked_at": nil, "allowed": row.Allowed}
			if r.unknown != nil {
				row.Since = *r.unknown
			}
		}
		rows = append(rows, row)
	}
	if !mine {
		return rows, nil
	}
	if len(v.targets) == 0 || len(v.targets) != len(list(g.settings, "targets")) {
		return nil, fail(503, "targets_unavailable")
	}
	shadow := *c
	shadow.termID = d.mine
	c = &shadow
	v.resolveBinding(c, d.mine)
	group := base
	group.Occurrence = fmt.Sprint(d.mine, "/", g.bindingEpoch)
	if q.Purpose != "desk" {
		if len(rows) > 0 {
			return rows, nil
		}
		group.Kind, group.Lane, group.Reason = "tracking", "mine", "active"
		if !g.required {
			group.Allowed = deskLegal(c, "tracking.end")
		} else {
			group.Allowed = deskLegal(c, "tracking.refresh")
		}
		return append(rows, group), nil
	}
	waiting := false
	for _, t := range v.targets {
		if v.canContact(c, t) {
			row := base
			row.Kind, row.Lane, row.Reason = "coordinate", "mine", "ready"
			row.Occurrence = fmt.Sprint(d.mine, "/", g.bindingEpoch, "/", t.id, "/", t.evidence, "/", t.stage)
			row.Target = M{"item_id": g.item, "group_id": g.id, "target_ref": t.id, "observation_ref": t.observation}
			row.Allowed = deskLegal(c, "tracking.acknowledge")
			if t.reminder != nil {
				row.Since = *t.reminder
			} else if t.firstObserved != nil {
				row.Since = *t.firstObserved
			}
			rows = append(rows, row)
		} else if t.snapshot["checks"] == "pending" || t.snapshot["state"] == "draft" || t.stage > 0 {
			waiting = true
		}
		group.NextCheck = checkEarlier(group.NextCheck, t.next)
	}
	if d.run != nil && d.run.cleared == nil {
		return rows, nil
	}
	reason := v.targetReason(c)
	if reason == "coordinate" {
		if !waiting {
			return rows, nil
		}
		reason = "waiting"
	}
	group.Kind, group.Lane, group.Reason = "tracking", "mine", reason
	if v.conn != nil {
		group.Allowed = deskLegal(c, "tracking.refresh")
	}
	switch reason {
	case "unbound":
		group.Allowed = deskLegal(c, "required.recheck")
	case "verify":
		group.Lane = "verify"
	case "waiting":
		group.Lane = "waiting"
	case "ready":
		if !g.required || !v.i.inProgress() {
			return rows, nil
		}
		group.Kind = "regression"
		r := d.run
		switch {
		case r != nil && r.current(c, v) && r.applicable && r.ended != nil && checkRecent(c.now, *r.ended, 24*time.Hour):
			fresh := d.proofState == "ok" && checkRecent(c.now, v.conn.verified, 120*time.Second)
			for _, t := range v.targets {
				fresh = fresh && t.observed != nil && checkRecent(c.now, *t.observed, 120*time.Second)
			}
			if fresh {
				group.Kind, group.Reason, group.Hard = "delivery", "deliver", checkEarlier(v.until, r.ended.Add(24*time.Hour))
				group.Allowed = deskLegal(c, "required.preview")
			} else {
				group.Lane, group.Reason = "verify", "verify"
			}
		case d.blocked != "":
			group.Reason, group.Lane, group.Allowed = d.blocked, "verify", nil
		case d.used >= 3:
			group.Reason, group.Lane, group.Allowed = "exhausted", "verify", nil
		default:
			group.Allowed = deskLegal(c, "regression.preview")
		}
		if r != nil {
			group.Occurrence += "/" + r.id
		}
	}
	if !g.required && len(group.Allowed) == 0 {
		group.Allowed = deskLegal(c, "tracking.end")
	}
	group.Occurrence += "/" + group.Reason
	return append(rows, group), nil
}
