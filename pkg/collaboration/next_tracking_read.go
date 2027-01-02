package collaboration

import (
	"crypto/hmac"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
)

type checkTarget struct {
	id, ref, observation, freshness, branch, digest  string
	repo, pull, generation, dirty, covered, evidence int64
	snapshot                                         M
	observed, reminder, firstObserved                *time.Time
	planned, next                                    time.Time
	stage                                            int
}

func (t checkTarget) observationDigest(c *command, bindingEpoch int64, snapshot M) string {
	material := maps.Clone(snapshot)
	delete(material, "tip")
	return c.digest("checks.observation", []any{t.id, t.generation, bindingEpoch, material})
}

type checkView struct {
	g                     *checkGroup
	i                     *item
	cat                   *checkCatalog
	conn                  *checkConnection
	targets               []checkTarget
	allowed, valid, bound bool
	until                 time.Time
}

func checkReadTargets(c *command, g *checkGroup, write bool) ([]checkTarget, error) {
	lock := " FOR SHARE OF t"
	if write {
		lock = " FOR UPDATE OF t"
	}
	rows, e := c.tx.Query(c.ctx, `SELECT t.id::text,t.target_ref::text,COALESCE(t.observation_ref::text,''),t.freshness,t.branch,COALESCE(t.evidence_digest,''),
 t.repository,t.pull_id,t.generation,t.dirty_seq,t.covered_seq,t.evidence_epoch,t.snapshot,t.observed_at,t.planned_at,t.next_check_at,
 COALESCE(k.stage,0),k.remind_at
 FROM work_check_targets t LEFT JOIN LATERAL (SELECT stage,remind_at FROM work_target_contacts
 WHERE target_id=t.id AND observation_ref=t.observation_ref AND lead_term=$2 AND binding_epoch=$3 ORDER BY stage DESC LIMIT 1) k ON true
 WHERE t.group_id=$1 ORDER BY t.position`+lock, g.id, nullableID(g.lead), g.bindingEpoch)
	if e != nil {
		return nil, e
	}
	out := []checkTarget{}
	for rows.Next() {
		var t checkTarget
		if e = rows.Scan(&t.id, &t.ref, &t.observation, &t.freshness, &t.branch, &t.digest, &t.repo, &t.pull, &t.generation, &t.dirty, &t.covered, &t.evidence, &t.snapshot, &t.observed, &t.planned, &t.next, &t.stage, &t.reminder); e != nil {
			rows.Close()
			return nil, e
		}
		out = append(out, t)
	}
	if e = rows.Err(); e != nil {
		return nil, e
	}
	return out, c.resample()
}

func checkViewLoad(c *command, ref string, write bool) (*checkView, error) {
	i, e := checkItemForGroup(c, ref)
	if e != nil {
		return nil, e
	}
	lead := c.mine(i, "L")
	if lead == nil || i.Frozen || i.cleared(c.now) || c.termID != "" && c.termID != lead.ID {
		return nil, fail(404, "unavailable")
	}
	c.bind(i.ID, lead.ID)
	cat, e := checkCatalogLoad(c.cfg)
	if e != nil {
		return nil, e
	}
	var connection string
	if e = c.tx.QueryRow(c.ctx, "SELECT COALESCE(connection_ref::text,'') FROM work_check_groups WHERE id=$1", ref).Scan(&connection); e != nil {
		return nil, e
	}
	var conn *checkConnection
	if connection != "" {
		conn, e = loadCheckConnection(c, cat, connection)
		if e != nil {
			return nil, e
		}
	}
	g, e := checkGroupLoad(c, ref, write)
	if e != nil {
		return nil, e
	}
	if g.connection != connection {
		return nil, errLockSetChanged
	}
	if g.item != i.ID || !g.required && g.lead != lead.ID {
		return nil, fail(404, "unavailable")
	}
	targets, e := checkReadTargets(c, g, write)
	if e != nil {
		return nil, e
	}
	if len(targets) == 0 || len(targets) != len(list(g.settings, "targets")) {
		return nil, fail(503, "targets_unavailable")
	}
	v := &checkView{g: g, i: i, cat: cat, conn: conn, targets: targets}
	v.resolveBinding(c, lead.ID)
	return v, nil
}

func (v *checkView) resolveBinding(c *command, lead string) {
	g, conn, cat, targets := v.g, v.conn, v.cat, v.targets
	if g.lead != lead || conn == nil {
		return
	}
	refs, valid := checkFixedRefs(cat, conn, g.settings)
	v.valid = valid && len(refs) == len(targets)
	v.allowed = v.valid
	for n, t := range targets {
		if !v.valid || refs[n] != t.ref || num(cat.targets[t.ref], "repository") != t.repo || num(cat.targets[t.ref], "pull_id") != t.pull || str(cat.targets[t.ref], "branch") != t.branch {
			v.valid = false
			v.allowed = false
			break
		}
		v.allowed = v.allowed && conn.has(t.ref, "read", c.now)
	}
	purpose := "read"
	if g.required {
		purpose = "execute"
	}
	fingerprint, until, e := conn.basis(c, refs, purpose)
	v.bound = v.allowed && e == nil && fingerprint == g.binding
	if v.bound {
		v.until = until
	}
}

func (v *checkView) reviewed(c *command, t checkTarget) bool {
	required := num(obj(v.g.settings, "rule"), "reviews")
	if required == 0 || t.snapshot["checks"] != "passed" {
		return true
	}
	head := str(t.snapshot, "head")
	author := num(t.snapshot, "author")
	if required < 1 || author < 1 || !checkSHA.MatchString(head) || !hmac.Equal([]byte(t.digest), []byte(t.observationDigest(c, v.g.bindingEpoch, t.snapshot))) {
		return false
	}
	approved := map[int64]bool{}
	for _, raw := range list(t.snapshot, "reviews") {
		vote, _ := raw.(M)
		if vote["state"] == "CHANGES_REQUESTED" && vote["eligible"] != false {
			return false
		}
		if vote["state"] == "APPROVED" && vote["commit_id"] == head && vote["eligible"] == true {
			user := num(vote, "user")
			if user < 1 || user == author || num(vote, "id") < 1 {
				return false
			}
			approved[user] = true
		}
	}
	return int64(len(approved)) >= required
}

func (v *checkView) fresh(c *command, t checkTarget) string {
	if t.freshness == "unauthorized" || v.conn == nil || !v.conn.has(t.ref, "read", c.now) || v.g.lead != c.termID {
		return "unauthorized"
	}
	if !v.valid || !v.reviewed(c, t) {
		return "incomplete"
	}
	if v.g.ended == nil && !c.now.Before(t.planned.Add(2*time.Minute)) {
		return "stale"
	}
	if t.freshness != "current" {
		return t.freshness
	}
	if t.dirty != t.covered || t.observed == nil || c.now.Before(*t.observed) {
		return "syncing"
	}
	return "current"
}

func (v *checkView) canContact(c *command, t checkTarget) bool {
	return v.g.ended == nil && c.mode == "on" && c.nextMode("tracking") == "on" && v.fresh(c, t) == "current" && str(t.snapshot, "checks") == "passed" && str(t.snapshot, "state") == "open" && t.observation != "" && (t.stage == 0 || reached(c.now, t.reminder))
}

func (v *checkView) publicTargets(c *command) []M {
	out := make([]M, 0, len(v.targets))
	for _, t := range v.targets {
		status := v.fresh(c, t)
		row := M{"target_ref": t.id, "freshness": status, "contacted": false, "can_acknowledge": false}
		if status != "unauthorized" {
			row["alias"] = v.cat.targets[t.ref]["alias"]
			row["branch"], row["next_check_at"] = t.branch, t.next.UTC()
			for _, key := range []string{"head", "base_commit", "checked_commit", "merge_commit", "merged_at", "reason", "state", "checks"} {
				if value, ok := t.snapshot[key]; ok {
					row[key] = value
				}
			}
			if status == "incomplete" && row["checks"] == "passed" {
				row["checks"] = "indeterminate"
			}
			if t.observation != "" {
				row["observation_ref"] = t.observation
			}
			if t.observed != nil {
				row["observed_at"] = t.observed.UTC()
			}
			row["can_acknowledge"] = v.canContact(c, t)
			row["contacted"] = t.stage > 0
			if t.reminder != nil {
				row["remind_at"] = t.reminder.UTC()
			}
		}
		out = append(out, row)
	}
	return out
}

func (v *checkView) targetReason(c *command) string {
	if v.g.ended != nil {
		return "ended"
	}
	if v.g.required && !v.bound {
		return "unbound"
	}
	reason := "ready"
	for _, t := range v.targets {
		if v.fresh(c, t) != "current" {
			return "verify"
		}
		if t.snapshot["state"] == "closed_unmerged" || t.snapshot["checks"] == "failed" {
			reason = "failed"
			continue
		}
		if reason == "failed" {
			continue
		}
		if v.canContact(c, t) {
			reason = "coordinate"
			continue
		}
		if reason != "coordinate" && (t.snapshot["state"] != "merged" || t.snapshot["checks"] != "passed") {
			reason = "waiting"
		}
	}
	return reason
}

func (v *checkView) projection(c *command) M {
	g := v.g
	actions := []string{}
	out := M{"group_id": g.id, "item_id": g.item, "required": g.required, "ended": g.ended != nil, "X": g.x(), "bound": v.bound, "prior_cleared": true, "expected_seq": 1, "reason": v.targetReason(c), "targets": v.publicTargets(c), "used": 0, "reserved": 0, "remaining": 3, "limit": 3}
	if g.ended == nil {
		if v.conn != nil {
			actions = append(actions, "tracking.refresh")
		}
		if !g.required {
			actions = append(actions, "tracking.end")
		}
		for _, t := range v.targets {
			if v.canContact(c, t) {
				actions = append(actions, "tracking.acknowledge")
				break
			}
		}
		if g.required && c.nextMode("required_checks") == "on" && v.i.inProgress() {
			actions = append(actions, "required.recheck")
		}
	}
	if v.allowed {
		rule := v.cat.rules[str(obj(g.settings, "rule"), "rule_ref")]
		display := M{"required": g.required, "rule": checkSubset(rule, "rule_ref", "label", "checks", "reviews")}
		aliases := []M{}
		for _, t := range v.targets {
			aliases = append(aliases, checkSubset(v.cat.targets[t.ref], "alias", "branch"))
		}
		display["targets"] = aliases
		if g.required && v.bound {
			svc := v.cat.services[str(obj(g.settings, "service"), "provider_ref")]
			display["provider"] = checkPublicService(svc, c.now)
			display["disclosure"] = checkSubset(v.cat.disclosures[str(obj(g.settings, "disclosure"), "disclosure_ref")], "disclosure_ref", "label", "fields")
			display["attempt_limit"], display["proof_seconds"], display["allow_extra_commits"] = 3, 86400, true
		}
		out["policy"] = display
	}
	out["available_actions"] = actions
	return out
}

func checkItemsRead(c *command) (M, error) {
	if !c.cfg.WorkItemsOn() || !c.eligible || c.mode != "on" && c.mode != "drain" {
		return nil, fail(404, "unavailable")
	}
	for name := range c.query {
		if name != "cursor" && name != "limit" {
			return nil, fail(400, "invalid_query")
		}
	}
	i, e := c.myItem(str(c.target, "item_id"))
	if e != nil {
		return nil, e
	}
	if i.cleared(c.now) || i.Frozen {
		return nil, fail(404, "unavailable")
	}
	required, e := nextRequiredGroup(c, i.ID)
	if e != nil {
		return nil, e
	}
	out := M{"item_id": i.ID, "J": c.revision(i), "item_revision": c.revision(i), "protected": required != "", "required": required != "", "items": []M{}, "attestations": []M{}, "draft_id": nil, "review": nil}
	if c.nextMode("tracking") != "disabled" {
		if lead := c.mine(i, "L"); lead != nil {
			rows, e := c.tx.Query(c.ctx, `SELECT id::text,revision,required,ended_at IS NOT NULL,COALESCE(lead_term=$2 AND connection_ref IS NOT NULL AND binding_digest IS NOT NULL,false)
   FROM work_check_groups WHERE item_id=$1 AND (required OR lead_term=$2) ORDER BY required DESC,created_at DESC,id DESC`, i.ID, lead.ID)
			if e != nil {
				return nil, e
			}
			items := []M{}
			for rows.Next() {
				var ref string
				var revision int64
				var needed, ended, bound bool
				if e = rows.Scan(&ref, &revision, &needed, &ended, &bound); e != nil {
					rows.Close()
					return nil, e
				}
				row := M{"group_id": ref, "X": fmt.Sprint("X", revision), "required": needed, "ended": ended, "bound": bound}
				items = append(items, row)
				if needed {
					out["group_id"], out["X"] = ref, row["X"]
				}
			}
			if e = rows.Err(); e != nil {
				return nil, e
			}
			page, e := c.page(items)
			if e != nil {
				return nil, e
			}
			out["items"], out["next_cursor"] = page["items"], page["next_cursor"]
		}
	}
	if c.nextMode("required_checks") != "disabled" {
		if e = nextRequiredDetails(c, i, out); e != nil {
			return nil, e
		}
	}
	return out, nil
}

func checkGroupRead(c *command) (M, error) {
	for key := range c.query {
		if key != "include_parts" || c.query.Get(key) == "" {
			return nil, fail(400, "invalid_query")
		}
	}
	v, e := checkViewLoad(c, str(c.target, "group_id"), false)
	if e != nil {
		return nil, e
	}
	out := v.projection(c)
	if v.g.required {
		if e = regressionProjection(c, v, out); e != nil {
			return nil, e
		}
	} else if len(c.query) > 0 {
		return nil, fail(400, "invalid_query")
	}
	return out, nil
}

func checkTargetsRead(c *command) (M, error) {
	if len(c.query) != 0 {
		return nil, fail(400, "invalid_query")
	}
	v, e := checkViewLoad(c, str(c.target, "group_id"), false)
	if e != nil {
		return nil, e
	}
	return M{"group_id": v.g.id, "X": v.g.x(), "items": v.publicTargets(c)}, nil
}

func checkHasTable(c *command, table string) (bool, error) {
	var ok bool
	e := c.tx.QueryRow(c.ctx, "SELECT to_regclass($1) IS NOT NULL", "public."+table).Scan(&ok)
	return ok, e
}

func checkProofRead(c *command) (M, error) {
	if len(c.query) != 0 {
		return nil, fail(400, "invalid_query")
	}
	group, proof := str(c.target, "group_id"), str(c.target, "proof_ref")
	if !isID(group) || !isID(proof) {
		return nil, fail(404, "unavailable")
	}
	received, e := nextReceivedProof(c, group, proof)
	if e != nil && !errors.Is(e, pgx.ErrNoRows) {
		return nil, e
	}
	if received != nil {
		return received, nil
	}
	i, e := checkItemForGroup(c, group)
	if e != nil {
		return nil, e
	}
	result, e := nextExecutionProof(c, i, proof)
	if e != nil {
		return nil, e
	}
	if str(result, "group_id") != group {
		return nil, fail(404, "unavailable")
	}
	state, e := requiredProofState(c, proof, result["dependencies"].([]string), true)
	if e != nil {
		return nil, e
	}
	if state != "ok" {
		return nil, fail(409, "proof_unavailable")
	}
	return M{"proof_ref": proof, "projection": result["projection"], "expires_at": result["expires_at"], "observed_until": result["observed_until"], "applicable": true}, nil
}

func checkAllow(out M, kind string) {
	actions, _ := out["available_actions"].([]string)
	if !slices.Contains(actions, kind) {
		out["available_actions"] = append(actions, kind)
	}
}

func init() {
	nextRead("/items/:item_id/checks", "", checkItemsRead)
	nextRead("/check-groups/:group_id", "tracking", checkGroupRead)
	nextRead("/check-groups/:group_id/targets", "tracking", checkTargetsRead)
	nextRead("/check-groups/:group_id/proofs/:proof_ref", "required_checks", checkProofRead)
}
