package collaboration

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

type checkGroup struct {
	id, item, policy, lead, connection, binding string
	required                                    bool
	revision, bindingEpoch                      int64
	settings                                    M
	created                                     time.Time
	ended                                       *time.Time
}

func (g *checkGroup) x() string { return fmt.Sprint("X", g.revision) }

func checkGroupLoad(c *command, ref string, write bool) (*checkGroup, error) {
	if !isID(ref) {
		return nil, fail(404, "unavailable")
	}
	g := &checkGroup{id: ref}
	lock := " FOR SHARE OF g"
	if write {
		lock = " FOR UPDATE OF g"
	}
	e := c.tx.QueryRow(c.ctx, `SELECT g.item_id::text,g.policy_ref::text,g.required,g.revision,COALESCE(g.lead_term::text,''),COALESCE(g.connection_ref::text,''),
 COALESCE(g.binding_digest,''),g.binding_epoch,g.created_at,g.ended_at,p.settings
 FROM work_check_groups g JOIN work_check_policies p ON p.id=g.policy_ref WHERE g.id=$1`+lock, ref).
		Scan(&g.item, &g.policy, &g.required, &g.revision, &g.lead, &g.connection, &g.binding, &g.bindingEpoch, &g.created, &g.ended, &g.settings)
	if e != nil {
		return nil, e
	}
	return g, c.resample()
}
func checkItemForGroup(c *command, ref string) (*item, error) {
	if !isID(ref) {
		return nil, fail(404, "unavailable")
	}
	var itemID string
	if e := c.tx.QueryRow(c.ctx, "SELECT item_id::text FROM work_check_groups WHERE id=$1", ref).Scan(&itemID); e != nil {
		return nil, e
	}
	return c.item(itemID)
}
func nextRequiredGroup(c *command, itemID string) (string, error) {
	installed, e := checkHasTable(c, "work_check_groups")
	if e != nil || !installed {
		return "", e
	}
	var group string
	e = c.tx.QueryRow(c.ctx, "SELECT id::text FROM work_check_groups WHERE item_id=$1 AND required", itemID).Scan(&group)
	if errors.Is(e, pgx.ErrNoRows) {
		return "", nil
	}
	return group, e
}
func nextRequiredGroupItem(c *command, groupID string) (string, int64, error) {
	if !isID(groupID) {
		return "", 0, fail(404, "unavailable")
	}
	var itemID string
	var revision int64
	e := c.tx.QueryRow(c.ctx, "SELECT item_id::text,revision FROM work_check_groups WHERE id=$1 AND required", groupID).Scan(&itemID, &revision)
	return itemID, revision, e
}

func nextRequiredSummary(c *command, groupID string) (M, error) {
	g, e := checkGroupLoad(c, groupID, false)
	if e != nil {
		return nil, e
	}
	if !g.required || g.ended != nil {
		return nil, fail(404, "unavailable")
	}
	rule, svc := obj(g.settings, "rule"), obj(g.settings, "service")
	return M{"target_count": len(list(g.settings, "targets")), "checks": rule["checks"], "reviews": rule["reviews"], "environment": svc["environment"], "suites": svc["suites"], "attempt_limit": 3, "proof_seconds": 86400}, nil
}

func checkFrozenService(svc M) M {
	m := checkSubset(svc, "provider_ref", "version", "configuration", "environment", "suites", "max_cost", "currency", "payer", "isolation", "scope", "runtime_seconds", "queue_seconds", "min_seconds", "admission_ref")
	m["provider_identity"] = fmt.Sprintf("%x", sha256.Sum256(canonical(checkSubset(svc, "endpoint", "test_environment", "create_first_ref", "seal_first_ref"))))
	return m
}
func checkRule(rule M) M { return checkSubset(rule, "rule_ref", "version", "checks", "reviews") }
func checkTargetIdentity(t M) M {
	return checkSubset(t, "target_ref", "repository", "pull_id", "number", "branch", "alias")
}

func checkSelection(c *command, cat *checkCatalog, in M, required, self bool) (M, error) {
	conn, e := loadCheckConnection(c, cat, str(in, "connection_ref"))
	if e != nil {
		return nil, e
	}
	if conn == nil {
		return nil, fail(404, "unavailable")
	}
	refs, ok := checkIDs(list(in, "targets"), 8)
	if !ok {
		return nil, fail(422, "invalid_targets")
	}
	inst := cat.installations[conn.provider]
	ruleRef := str(in, "rule_ref")
	rule := cat.rules[ruleRef]
	if rule == nil || !checkContains(inst, "rules", ruleRef) {
		return nil, fail(404, "unavailable")
	}
	purposes := []string{"read"}
	if required {
		purposes = []string{"configure"}
		if self {
			purposes = append(purposes, "execute")
		}
	}
	scope, until, e := conn.basis(c, refs, purposes...)
	if e != nil {
		return nil, e
	}
	targets, aliases := []M{}, []M{}
	seen := map[[2]int64]bool{}
	for _, ref := range refs {
		target := cat.targets[ref]
		key := [2]int64{num(target, "repository"), num(target, "pull_id")}
		if target == nil || str(target, "provider_ref") != conn.provider || seen[key] {
			return nil, fail(422, "invalid_targets")
		}
		seen[key] = true
		targets = append(targets, checkTargetIdentity(target))
		aliases = append(aliases, checkSubset(target, "alias", "branch"))
	}
	settings := M{"targets": targets, "rule": checkRule(rule), "installation": conn.provider}
	display := M{"targets": aliases, "rule": checkSubset(rule, "rule_ref", "label", "checks", "reviews"), "required": required}
	if required {
		serviceRef, disclosureRef := str(in, "provider_ref"), str(in, "disclosure_ref")
		svc, disclosure := cat.services[serviceRef], cat.disclosures[disclosureRef]
		if !cat.checkServiceAdmitted(svc) || disclosure == nil || !checkContains(inst, "services", serviceRef) || !checkContains(inst, "disclosures", disclosureRef) || cat.quota < 1 {
			return nil, fail(409, "provider_unavailable")
		}
		settings["service"] = checkFrozenService(svc)
		settings["disclosure"] = checkSubset(disclosure, "disclosure_ref", "version", "fields")
		coord := obj(in, "coordination")
		first, last := checkCompletion(svc, c.now)
		from, end, e := checkCoordination(coord, c.now, first, last, until, int(num(coord, "source_count")), false)
		if e != nil {
			return nil, e
		}
		display["provider"] = checkPublicService(svc, c.now)
		display["disclosure"] = checkSubset(disclosure, "disclosure_ref", "label", "fields")
		display["allow_extra_commits"], display["attempt_limit"], display["proof_seconds"] = true, 3, 86400
		display["common_start"], display["common_end"], display["coordination"] = from, end, coord
	}
	return M{"settings": settings, "display": display, "fingerprint": c.digest("checks.selection", []any{settings, scope}), "scope": scope, "expires_at": until}, nil
}

func nextCheckPolicy(c *command, i *item, in M, self bool) (M, error) {
	if c.mine(i, "O") == nil || i.Frozen || i.cleared(c.now) {
		return nil, fail(404, "unavailable")
	}
	cat, e := checkCatalogLoad(c.cfg)
	if e != nil {
		return nil, e
	}
	return checkSelection(c, cat, in, true, self)
}

func nextCreateRequired(c *command, i *item, in M, fingerprint string) (string, error) {
	return checkGroupCreate(c, i, in, fingerprint, true)
}

func checkGroupCreate(c *command, i *item, in M, fingerprint string, required bool) (string, error) {
	cat, e := checkCatalogLoad(c.cfg)
	if e != nil {
		return "", e
	}
	if required {
		if e = c.lockSubject("checks.quota", c.deployment); e != nil {
			return "", e
		}
		var n int64
		if e = c.tx.QueryRow(c.ctx, "SELECT count(*) FROM work_check_groups WHERE required AND ended_at IS NULL").Scan(&n); e != nil {
			return "", e
		}
		if n >= cat.quota {
			return "", retryAfter(60)
		}
	} else {
		if e = c.lockSubject("checks.personal", c.actor); e != nil {
			return "", e
		}
		var n int
		if e = c.tx.QueryRow(c.ctx, `SELECT count(*) FROM work_check_groups g JOIN work_terms t ON t.id=g.lead_term WHERE t.user_id=$1 AND NOT g.required AND g.ended_at IS NULL`, c.actor).Scan(&n); e != nil {
			return "", e
		}
		if n >= 20 {
			return "", retryAfter(60)
		}
	}
	selection, e := checkSelection(c, cat, in, required, i.Mode == "self")
	if e != nil {
		return "", e
	}
	if fingerprint != str(selection, "fingerprint") {
		return "", fail(409, "policy_changed")
	}
	settings := obj(selection, "settings")
	var lead, connection, binding any
	if t := i.seat("L"); t != nil {
		lead = t.ID
	}
	if !required {
		if c.mine(i, "L") == nil {
			return "", fail(404, "unavailable")
		}
		connection, binding = in["connection_ref"], selection["scope"]
	}
	policy, group := id(), id()
	if _, e = c.tx.Exec(c.ctx, "INSERT INTO work_check_policies(id,item_id,required,fingerprint,settings) VALUES($1,$2,$3,$4,$5)", policy, i.ID, required, fingerprint, settings); e != nil {
		return "", e
	}
	if _, e = c.tx.Exec(c.ctx, `INSERT INTO work_check_groups(id,item_id,required,policy_ref,lead_term,connection_ref,binding_digest)
 VALUES($1,$2,$3,$4,$5,$6,$7)`, group, i.ID, required, policy, lead, connection, binding); e != nil {
		return "", e
	}
	for n, raw := range list(settings, "targets") {
		target := raw.(M)
		if _, e = c.tx.Exec(c.ctx, `INSERT INTO work_check_targets(group_id,position,target_ref,repository,pull_id,branch)
   VALUES($1,$2,$3,$4,$5,$6)`, group, n+1, target["target_ref"], target["repository"], target["pull_id"], target["branch"]); e != nil {
			return "", e
		}
	}
	return group, nil
}

func checkFixedRefs(cat *checkCatalog, conn *checkConnection, settings M) ([]string, bool) {
	if conn == nil {
		return nil, false
	}
	inst := cat.installations[conn.provider]
	rule := obj(settings, "rule")
	ruleRef := str(rule, "rule_ref")
	if !checkContains(inst, "rules", ruleRef) || !bytes.Equal(canonical(rule), canonical(checkRule(cat.rules[ruleRef]))) {
		return nil, false
	}
	if svc := obj(settings, "service"); svc != nil {
		ref, dref := str(svc, "provider_ref"), str(obj(settings, "disclosure"), "disclosure_ref")
		if !checkContains(inst, "services", ref) || !checkContains(inst, "disclosures", dref) || !cat.checkServiceAdmitted(cat.services[ref]) || !bytes.Equal(canonical(svc), canonical(checkFrozenService(cat.services[ref]))) || !bytes.Equal(canonical(obj(settings, "disclosure")), canonical(checkSubset(cat.disclosures[dref], "disclosure_ref", "version", "fields"))) {
			return nil, false
		}
	}
	refs := []string{}
	for _, raw := range list(settings, "targets") {
		target, _ := raw.(M)
		ref := ""
		for _, entry := range list(inst, "targets") {
			option := entry.(M)
			if num(option, "repository") == num(target, "repository") && num(option, "pull_id") == num(target, "pull_id") && num(option, "number") == num(target, "number") && str(option, "branch") == str(target, "branch") {
				if ref != "" {
					return nil, false
				}
				ref = str(option, "target_ref")
			}
		}
		if ref == "" {
			return nil, false
		}
		refs = append(refs, ref)
	}
	return refs, len(refs) > 0 && len(refs) <= 8
}

func nextCheckEligibility(c *command, groupID, connection string) (M, error) {
	cat, e := checkCatalogLoad(c.cfg)
	if e != nil {
		return nil, e
	}
	conn, e := loadCheckConnection(c, cat, connection)
	if e != nil {
		return nil, e
	}
	g, e := checkGroupLoad(c, groupID, false)
	if e != nil {
		return nil, e
	}
	if !g.required || g.ended != nil || conn == nil {
		return nil, fail(404, "unavailable")
	}
	refs, valid := checkFixedRefs(cat, conn, g.settings)
	if !valid {
		return nil, fail(409, "policy_changed")
	}
	basis, expires, e := conn.basis(c, refs, "execute")
	if e != nil {
		return nil, e
	}
	return M{"fingerprint": basis, "expires_at": expires, "targets": refs}, nil
}

func nextBindRequired(c *command, i *item, groupID, connection, fingerprint string) (int64, error) {
	lead := c.mine(i, "L")
	if lead == nil || i.Frozen || !i.inProgress() {
		return 0, fail(404, "unavailable")
	}
	eligible, e := nextCheckEligibility(c, groupID, connection)
	if e != nil {
		return 0, e
	}
	g, e := checkGroupLoad(c, groupID, true)
	if e != nil {
		return 0, e
	}
	if e = c.match("X", g.revision); e != nil {
		return 0, e
	}
	if g.item != i.ID || str(eligible, "fingerprint") != fingerprint || !c.now.Before(eligible["expires_at"].(time.Time)) {
		return 0, fail(409, "eligibility_changed")
	}
	if g.lead == lead.ID && g.connection == connection && g.binding == fingerprint {
		return g.revision, nil
	}
	if e = checkStopGroup(c, g.id, "binding_changed"); e != nil {
		return 0, e
	}
	if e = checkClearReminders(c, g.id, ""); e != nil {
		return 0, e
	}
	_, e = c.tx.Exec(c.ctx, `UPDATE work_check_groups SET lead_term=$2,connection_ref=$3,binding_digest=$4,binding_epoch=binding_epoch+1,revision=revision+1 WHERE id=$1`, g.id, lead.ID, connection, fingerprint)
	if e != nil {
		return 0, e
	}
	_, e = c.tx.Exec(c.ctx, `UPDATE work_check_targets SET target_ref=($2::uuid[])[position],generation=generation+1,lease_generation=lease_generation+1,lease_until=NULL,
 dirty_seq=dirty_seq+1,freshness='syncing',snapshot='{}',evidence_digest=NULL,observation_ref=NULL,observed_at=NULL,next_check_at=clock_timestamp(),planned_at=clock_timestamp()
 WHERE group_id=$1`, g.id, eligible["targets"])
	return g.revision + 1, e
}
