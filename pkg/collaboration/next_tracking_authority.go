package collaboration

import (
	"errors"
	"slices"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
)

type checkConnection struct {
	id, provider, subject, credential, evidence, link string
	installation, installationEpoch, scope, version   int64
	expires, verified                                 time.Time
	grants                                            map[string]map[string]time.Time
}

func checkGeneration(c *command, required bool) (string, error) {
	names := []string{"desk", "tracking"}
	if required {
		names = append(names, "regression", "required_checks")
	}
	rows, e := c.tx.Query(c.ctx, "SELECT feature,generation FROM work_next_policies WHERE feature=ANY($1::text[]) ORDER BY feature FOR SHARE", names)
	if e != nil {
		return "", e
	}
	generations := M{}
	for rows.Next() {
		var k string
		var generation int64
		if e = rows.Scan(&k, &generation); e != nil {
			rows.Close()
			return "", e
		}
		generations[k] = generation
	}
	if e = rows.Err(); e != nil {
		return "", e
	}
	if len(generations) != len(names) {
		return "", fail(503, "policy_unavailable")
	}
	var control, member int64
	if e = c.tx.QueryRow(c.ctx, `SELECT generation,COALESCE((SELECT generation FROM work_next_members WHERE user_id=$1),0)
 FROM work_next_control WHERE singleton`, c.actor).Scan(&control, &member); e != nil {
		return "", e
	}
	return c.digest("checks.generation", []any{c.incarnation, c.modeEpoch, c.actor, c.epoch, control, member, generations}), nil
}

func checkCredAvailable(inst M) bool {
	return checkSecret(inst, "identity_env") != "" && checkSecret(inst, "credential_env") != "" && checkSecret(inst, "webhook_env") != "" && checkSecret(inst, "credential_env") != checkSecret(inst, "identity_env")
}

func loadCheckConnection(c *command, cat *checkCatalog, ref string) (*checkConnection, error) {
	if !isID(ref) {
		return nil, fail(404, "unavailable")
	}
	x := &checkConnection{id: ref, grants: map[string]map[string]time.Time{}}
	e := c.tx.QueryRow(c.ctx, `SELECT provider_ref::text,installation,installation_epoch,scope_epoch,external_subject,credential_ref,evidence_ref,version,expires_at,verified_at,link_ref::text
 FROM work_check_connections WHERE id=$1 AND actor=$2 AND epoch=$3 AND deployment=$4 AND incarnation=$5 AND revoked_at IS NULL FOR SHARE`, ref, c.actor, c.epoch, c.deployment, c.incarnation).
		Scan(&x.provider, &x.installation, &x.installationEpoch, &x.scope, &x.subject, &x.credential, &x.evidence, &x.version, &x.expires, &x.verified, &x.link)
	if errors.Is(e, pgx.ErrNoRows) {
		return nil, nil
	}
	if e != nil {
		return nil, e
	}
	install := cat.installations[x.provider]
	if num(install, "installation") != x.installation || num(install, "epoch") != x.installationEpoch || !checkCredAvailable(install) {
		return nil, nil
	}
	rows, e := c.tx.Query(c.ctx, `SELECT target_ref::text,repository,pull_id,purpose,expires_at FROM work_connection_grants
 WHERE connection_ref=$1 AND scope_epoch=$2 AND revoked_at IS NULL AND evidence_ref=$3 ORDER BY target_ref,purpose FOR SHARE`, ref, x.scope, x.evidence)
	if e != nil {
		return nil, e
	}
	for rows.Next() {
		var target, purpose string
		var repo, pull int64
		var expires time.Time
		if e = rows.Scan(&target, &repo, &pull, &purpose, &expires); e != nil {
			rows.Close()
			return nil, e
		}
		d := cat.targets[target]
		if d == nil || str(d, "provider_ref") != x.provider || num(d, "repository") != repo || num(d, "pull_id") != pull {
			continue
		}
		if x.grants[target] == nil {
			x.grants[target] = map[string]time.Time{}
		}
		x.grants[target][purpose] = expires
	}
	if e = rows.Err(); e != nil {
		return nil, e
	}
	if e = c.resample(); e != nil {
		return nil, e
	}
	if !c.now.Before(x.expires) || x.verified.After(c.now) {
		return nil, nil
	}
	return x, nil
}

func (x *checkConnection) has(ref, purpose string, now time.Time) bool {
	if x == nil || !now.Before(x.expires) {
		return false
	}
	for _, v := range checkPurposes(purpose) {
		if !now.Before(x.grants[ref][v]) {
			return false
		}
	}
	return true
}
func checkPurposes(purpose string) []string {
	switch purpose {
	case "configure":
		return []string{"read", "configure", "disclose"}
	case "execute":
		return []string{"read", "execute", "checkout", "charge", "inspect"}
	default:
		return []string{purpose}
	}
}
func (x *checkConnection) basis(c *command, targets []string, purposes ...string) (string, time.Time, error) {
	if x == nil || len(targets) == 0 {
		return "", time.Time{}, fail(404, "unavailable")
	}
	until := x.expires
	fields := []any{x.id, x.scope, x.installationEpoch, x.version, x.subject, x.credential, x.evidence, c.actor, c.epoch}
	for _, target := range targets {
		for _, purpose := range purposes {
			if !x.has(target, purpose, c.now) {
				return "", time.Time{}, fail(409, "connection_scope_changed")
			}
			for _, part := range checkPurposes(purpose) {
				d := x.grants[target][part]
				until = checkEarlier(until, d)
				fields = append(fields, []any{target, part, d.UnixMicro()})
			}
		}
	}
	return c.digest("checks.scope", fields), until, nil
}

func checkSelectors(c *command, kind string) (M, error) {
	purpose := c.query.Get("purpose")
	for k := range c.query {
		if k != "limit" && k != "cursor" && !(kind == "connections" && k == "purpose") {
			return nil, fail(400, "invalid_query")
		}
	}
	if kind == "connections" && purpose != "read" && purpose != "configure" && purpose != "execute" {
		return nil, fail(400, "invalid_query")
	}
	cat, e := checkCatalogLoad(c.cfg)
	if e != nil {
		return nil, e
	}
	rows, e := c.tx.Query(c.ctx, "SELECT id::text FROM work_check_connections WHERE actor=$1 AND epoch=$2 AND revoked_at IS NULL AND expires_at>$3 ORDER BY id", c.actor, c.epoch, c.now)
	if e != nil {
		return nil, e
	}
	refs, e := pgx.CollectRows(rows, pgx.RowTo[string])
	if e != nil {
		return nil, e
	}
	options := map[string]M{}
	installations := []M{}
	for _, inst := range cat.installations {
		if checkCredAvailable(inst) {
			installations = append(installations, checkSubset(inst, "provider_ref", "label"))
		}
	}
	sort.Slice(installations, func(i, j int) bool {
		return str(installations[i], "provider_ref") < str(installations[j], "provider_ref")
	})
	for _, ref := range refs {
		conn, e := loadCheckConnection(c, cat, ref)
		if e != nil {
			return nil, e
		}
		if conn == nil {
			continue
		}
		inst := cat.installations[conn.provider]
		targets := []M{}
		available := []string{}
		for _, raw := range list(inst, "targets") {
			target := raw.(M)
			resource := str(target, "target_ref")
			for _, k := range []string{"read", "configure", "execute"} {
				if conn.has(resource, k, c.now) && !slices.Contains(available, k) {
					available = append(available, k)
				}
			}
			if conn.has(resource, purpose, c.now) {
				targets = append(targets, checkSubset(target, "target_ref", "alias", "branch"))
			}
		}
		rules, providers, disclosures := []string{}, []string{}, []string{}
		if slices.Contains(available, "read") {
			for key, r := range cat.rules {
				if checkContains(inst, "rules", key) {
					rules = append(rules, key)
					if kind == "rules" {
						options[key] = checkSubset(r, "rule_ref", "label", "checks", "reviews")
					}
				}
			}
		}
		if slices.Contains(available, "configure") || slices.Contains(available, "execute") {
			for key, p := range cat.services {
				if checkContains(inst, "services", key) && cat.checkServiceAdmitted(p) {
					providers = append(providers, key)
					if kind == "providers" {
						options[key] = checkPublicService(p, c.now)
					}
				}
			}
		}
		if slices.Contains(available, "configure") {
			for key, d := range cat.disclosures {
				if checkContains(inst, "disclosures", key) {
					disclosures = append(disclosures, key)
					if kind == "disclosures" {
						options[key] = checkSubset(d, "disclosure_ref", "label", "fields")
					}
				}
			}
		}
		if kind == "connections" && len(targets) > 0 {
			sort.Strings(rules)
			sort.Strings(providers)
			sort.Strings(disclosures)
			options[ref] = M{"connection_ref": ref, "version": conn.version, "expires_at": conn.expires.UTC(), "label": inst["label"], "purposes": available, "targets": targets, "rule_refs": rules, "provider_refs": providers, "disclosure_refs": disclosures}
		}
	}
	ids := make([]string, 0, len(options))
	for k := range options {
		ids = append(ids, k)
	}
	sort.Strings(ids)
	values := make([]M, 0, len(ids))
	for _, k := range ids {
		values = append(values, options[k])
	}
	page, e := c.page(values)
	if e != nil {
		return nil, e
	}
	if kind == "connections" {
		page["providers"] = installations
	}
	return page, nil
}

func init() {
	for _, kind := range []string{"connections", "rules", "providers", "disclosures"} {
		nextRead("/"+kind, "tracking", func(c *command) (M, error) { return checkSelectors(c, kind) })
	}
}
