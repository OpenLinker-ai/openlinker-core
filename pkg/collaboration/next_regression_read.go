package collaboration

import (
	"crypto/hmac"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

type regressionRun struct {
	id, group, status, reason, actor, lead, connection, provider, manifest, key, remote, generation, proof, authority string
	seq, revision, epoch, incarnation, binding, lease                                                                 int64
	attempts                                                                                                          int
	created, dispatch, next                                                                                           time.Time
	permitted, accepted, started, ended, stopped, sealed, superseded, unknown, escalated, reviewed, cleared, leased   *time.Time
	cost                                                                                                              *int64
	applicable                                                                                                        bool
	dependencies                                                                                                      []string
	projection, planning, payload                                                                                     M
}

const regressionRunColumns = `SELECT r.id::text,r.group_id::text,r.status,r.reason,r.actor::text,r.lead_term::text,
 r.connection_ref::text,r.provider_ref::text,r.manifest_ref,r.business_key,COALESCE(r.remote_ref,''),r.generation,COALESCE(r.proof_ref::text,''),c.authority_ref,
 r.seq,r.revision,r.epoch,r.incarnation,r.binding_epoch,r.lease_generation,r.attempts,r.created_at,r.dispatch_until,r.next_check_at,
 r.permitted_at,r.accepted_at,r.started_at,r.ended_at,r.stop_requested_at,r.sealed_at,r.superseded_at,r.unknown_at,r.escalated_at,r.reviewed_at,
 r.cleared_at,r.lease_until,r.cost,r.applicable,r.dependencies,r.projection,r.planning,m.payload
 FROM work_regression_runs r JOIN work_regression_custody c ON c.business_key=r.business_key
 JOIN work_regression_manifests m ON m.manifest_ref=r.manifest_ref AND m.group_id=r.group_id `

func regressionScan(row pgx.Row) (*regressionRun, error) {
	r := &regressionRun{}
	e := row.Scan(&r.id, &r.group, &r.status, &r.reason, &r.actor, &r.lead, &r.connection, &r.provider, &r.manifest, &r.key, &r.remote, &r.generation, &r.proof, &r.authority,
		&r.seq, &r.revision, &r.epoch, &r.incarnation, &r.binding, &r.lease, &r.attempts, &r.created, &r.dispatch, &r.next,
		&r.permitted, &r.accepted, &r.started, &r.ended, &r.stopped, &r.sealed, &r.superseded, &r.unknown, &r.escalated, &r.reviewed, &r.cleared, &r.leased, &r.cost,
		&r.applicable, &r.dependencies, &r.projection, &r.planning, &r.payload)
	if e != nil {
		return nil, e
	}
	return r, nil
}

func regressionLoad(c *command, group, run string, write bool) (*regressionRun, error) {
	if !isID(group) || !isID(run) {
		return nil, fail(404, "unavailable")
	}
	lock := " FOR SHARE OF r"
	if write {
		lock = " FOR UPDATE OF r"
	}
	r, e := regressionScan(c.tx.QueryRow(c.ctx, regressionRunColumns+"WHERE r.group_id=$1 AND r.id=$2"+lock, group, run))
	if e != nil {
		return nil, e
	}
	return r, c.resample()
}

func regressionLatest(c *command, group string) (*regressionRun, error) {
	r, e := regressionScan(c.tx.QueryRow(c.ctx, regressionRunColumns+"WHERE r.group_id=$1 ORDER BY r.seq DESC LIMIT 1 FOR SHARE OF r", group))
	if errors.Is(e, pgx.ErrNoRows) {
		return nil, nil
	}
	if e != nil {
		return nil, e
	}
	return r, c.resample()
}

func regressionAuthority(c *command, svc M, key string) string {
	return "v2." + c.digest("regression.custody.v2", []any{key, checkSubset(svc, "provider_ref", "endpoint", "custody_env", "test_environment")})
}

func regressionCustodyMatches(c *command, svc M, key, authority string) bool {
	credential := checkSecret(svc, "custody_env")
	if key == "" || credential == "" || credential == checkSecret(svc, "credential_env") || !checkContains(svc, "operations", "lookup") || !checkContains(svc, "operations", "verify") {
		return false
	}
	if hmac.Equal([]byte(authority), []byte(regressionAuthority(c, svc, key))) {
		return true
	}
	if len(authority) != 43 || !isID(str(svc, "admission_ref")) {
		return false
	}
	previous := c.digest("regression.custody", checkSubset(svc, "provider_ref", "endpoint", "custody_env", "admission_ref"))
	return hmac.Equal([]byte(authority), []byte(previous))
}

func (r *regressionRun) mayInspect(c *command, cat *checkCatalog) bool {
	svc := cat.services[r.provider]
	return regressionCustodyMatches(c, svc, r.key, r.authority)
}
func (r *regressionRun) mayStop(c *command, cat *checkCatalog) bool {
	svc := cat.services[r.provider]
	return r.cleared == nil && r.stopped == nil && (r.permitted == nil || r.mayInspect(c, cat) && checkContains(svc, "operations", "seal") && checkContains(svc, "operations", "stop"))
}

func (r *regressionRun) current(c *command, v *checkView) bool {
	return v != nil && v.bound && v.g.required && v.g.ended == nil && r.actor == c.actor && r.epoch == c.epoch && r.lead == v.g.lead && r.connection == v.g.connection && r.binding == v.g.bindingEpoch && r.incarnation == c.incarnation
}

func (r *regressionRun) proofFor(c *command, v *checkView, b *regressionBudget, immediate bool) (M, error) {
	if !r.current(c, v) || !r.applicable || r.superseded != nil || r.status != "verified" || !isID(r.proof) || r.ended == nil || !checkRecent(c.now, *r.ended, 24*time.Hour) {
		return nil, fail(409, "proof_unavailable")
	}
	manifest, e := regressionVector(c, v, b, immediate)
	if e != nil {
		return nil, e
	}
	if manifest.ref != r.manifest || !isID(str(r.projection, "policy_ref")) || str(r.projection, "policy_ref") != v.g.policy || str(r.projection, "manifest_ref") != manifest.ref {
		return nil, fail(409, "proof_changed")
	}
	expires := checkEarlier(r.ended.Add(24*time.Hour), v.until)
	if !c.now.Before(expires) {
		return nil, fail(409, "proof_expired")
	}
	if immediate && !c.now.Before(manifest.observed) {
		return nil, fail(503, "observations_unavailable")
	}
	return M{"projection": r.projection, "dependencies": r.dependencies, "expires_at": expires.UTC(), "observed_until": manifest.observed.UTC(), "group_id": r.group, "run_ref": r.id, "ended_at": r.ended.UTC()}, nil
}

func nextExecutionProof(c *command, i *item, ref string) (M, error) {
	if !isID(ref) || c.mine(i, "L") == nil || c.nextMode("required_checks") == "disabled" {
		return nil, fail(404, "unavailable")
	}
	var group, run string
	e := c.tx.QueryRow(c.ctx, `SELECT g.id::text,r.id::text FROM work_regression_runs r JOIN work_check_groups g ON g.id=r.group_id
 WHERE g.item_id=$1 AND g.required AND r.proof_ref=$2 AND r.actor=$3 AND r.epoch=$4`, i.ID, ref, c.actor, c.epoch).Scan(&group, &run)
	if e != nil {
		return nil, e
	}
	v, e := checkViewLoad(c, group, false)
	if e != nil {
		return nil, e
	}
	b, e := regressionBudgetLoad(c, group, false)
	if e != nil {
		return nil, e
	}
	r, e := regressionLoad(c, group, run, false)
	if e != nil {
		return nil, e
	}
	if r.proof != ref {
		return nil, fail(409, "proof_changed")
	}
	return r.proofFor(c, v, b, true)
}

func regressionVisibility(c *command, v *checkView, b *regressionBudget, r *regressionRun) (M, error) {
	proof, e := r.proofFor(c, v, b, true)
	if e != nil {
		var p *problem
		if errors.As(e, &p) || errors.Is(e, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, e
	}
	installed, e := checkHasTable(c, "work_proof_dependencies")
	if e != nil {
		return nil, e
	}
	if installed {
		state, e := requiredProofState(c, r.proof, r.dependencies, true)
		if e != nil {
			return nil, e
		}
		if state == "invalid" {
			return nil, nil
		}
		if state != "ok" {
			proof["source_pending"] = true
		}
	}
	return proof, nil
}

func regressionRunPublic(c *command, v *checkView, cat *checkCatalog, b *regressionBudget, r *regressionRun) (M, error) {
	current := r.current(c, v)
	original := r.actor == c.actor && r.epoch == c.epoch
	if !current && (!original && v == nil || !r.mayInspect(c, cat) || r.cleared != nil) {
		return nil, fail(404, "unavailable")
	}
	out := M{"run_ref": r.id, "seq": r.seq, "E": fmt.Sprint("E", r.revision), "status": r.status, "reason": r.reason, "applicable": false, "can_stop": r.mayStop(c, cat)}
	if v != nil {
		b.project(out)
	}
	if r.cleared == nil {
		out["next_check_at"] = r.next.UTC()
	}
	if !current {
		out["reason"] = "custody"
		return out, nil
	}
	if r.accepted != nil {
		out["accepted_at"] = r.accepted.UTC()
	}
	if r.started != nil {
		out["started_at"] = r.started.UTC()
	}
	if r.ended != nil {
		out["ended_at"] = r.ended.UTC()
	}
	if r.cost != nil {
		out["cost"] = *r.cost
	}
	if r.applicable {
		p, e := regressionVisibility(c, v, b, r)
		if e != nil {
			return nil, e
		}
		if p != nil {
			out["proof_ref"], out["expires_at"], out["observed_until"], out["applicable"] = r.proof, p["expires_at"], p["observed_until"], true
			if p["source_pending"] == true {
				out["reason"] = "source_pending"
			}
		} else if r.ended != nil && !c.now.Before(r.ended.Add(24*time.Hour)) {
			out["reason"] = "expired"
		} else {
			out["reason"] = "verify"
		}
	}
	return out, nil
}

func regressionAccess(c *command, write bool) (*item, *checkView, *checkCatalog, *regressionBudget, error) {
	group := str(c.target, "group_id")
	i, e := checkItemForGroup(c, group)
	if e != nil {
		return nil, nil, nil, nil, e
	}
	var v *checkView
	var cat *checkCatalog
	if lead := c.mine(i, "L"); lead != nil && !i.cleared(c.now) && !i.Frozen {
		v, e = checkViewLoad(c, group, write)
		if e != nil {
			return nil, nil, nil, nil, e
		}
		if !v.g.required {
			return nil, nil, nil, nil, fail(404, "unavailable")
		}
		cat = v.cat
	} else {
		cat, e = checkCatalogLoad(c.cfg)
		if e != nil {
			return nil, nil, nil, nil, e
		}
		g, e := checkGroupLoad(c, group, write)
		if e != nil {
			return nil, nil, nil, nil, e
		}
		if !g.required {
			return nil, nil, nil, nil, fail(404, "unavailable")
		}
	}
	b, e := regressionBudgetLoad(c, group, write)
	return i, v, cat, b, e
}

func regressionRunsRead(c *command) (M, error) {
	run := str(c.target, "run_ref")
	for k := range c.query {
		if run != "" || k != "limit" && k != "cursor" {
			return nil, fail(400, "invalid_query")
		}
	}
	_, v, cat, b, e := regressionAccess(c, false)
	if e != nil {
		return nil, e
	}
	group := str(c.target, "group_id")
	if run != "" {
		r, e := regressionLoad(c, group, run, false)
		if e != nil {
			return nil, e
		}
		return regressionRunPublic(c, v, cat, b, r)
	}
	rows, e := c.tx.Query(c.ctx, regressionRunColumns+`WHERE r.group_id=$1 AND (r.actor=$2 AND r.epoch=$3 OR $4 AND r.cleared_at IS NULL)
 ORDER BY r.seq DESC FOR SHARE OF r`, group, c.actor, c.epoch, v != nil)
	if e != nil {
		return nil, e
	}
	runs, e := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*regressionRun, error) { return regressionScan(row) })
	if e != nil {
		return nil, e
	}
	result := []M{}
	for _, r := range runs {
		out, e := regressionRunPublic(c, v, cat, b, r)
		if e != nil {
			var p *problem
			if errors.As(e, &p) && p.status == 404 {
				continue
			}
			return nil, e
		}
		result = append(result, out)
	}
	if v == nil && len(result) == 0 {
		return nil, fail(404, "unavailable")
	}
	out, e := c.page(result)
	if e != nil {
		return nil, e
	}
	if v != nil {
		b.project(out)
	}
	return out, nil
}

func regressionProjection(c *command, v *checkView, out M) error {
	if c.nextMode("regression") == "disabled" {
		return nil
	}
	if _, e := regressionInclude(c.query.Get("include_parts")); e != nil {
		return e
	}
	b, e := regressionBudgetLoad(c, v.g.id, false)
	if e != nil {
		return e
	}
	b.project(out)
	prior, e := regressionLatest(c, v.g.id)
	if e != nil {
		return e
	}
	if prior != nil {
		if prior.cleared == nil {
			out["prior_cleared"] = false
			out["reason"] = "running"
			if prior.status == "unknown" || prior.status == "stop_requested" || prior.status == "quarantined" {
				out["reason"] = prior.status
			}
			if prior.mayInspect(c, v.cat) {
				out["run_ref"] = prior.id
				if prior.mayStop(c, v.cat) {
					checkAllow(out, "regression.stop")
				}
			}
			return nil
		}
		if prior.current(c, v) {
			out["run_ref"] = prior.id
		}
	}
	if v.g.ended != nil || !v.bound {
		return nil
	}
	if b.blocked != "" {
		out["reason"] = b.blocked
		return nil
	}
	if out["reason"] != "ready" {
		return nil
	}
	if prior != nil && prior.applicable && prior.ended != nil && c.now.Before(prior.ended.Add(24*time.Hour)) {
		p, e := regressionVisibility(c, v, b, prior)
		if e != nil {
			return e
		}
		if p != nil {
			out["reason"], out["proof_ref"], out["expires_at"], out["observed_until"] = "deliver", prior.proof, p["expires_at"], p["observed_until"]
			if p["source_pending"] == true {
				out["reason"] = "verify"
			} else if c.nextMode("required_checks") != "disabled" && v.i.inProgress() {
				checkAllow(out, "required.preview")
			}
			return nil
		}
		out["reason"] = "verify"
		return nil
	}
	if b.used+b.reserved >= 3 {
		out["reason"] = "exhausted"
		return nil
	}
	if c.mode != "on" || c.nextMode("regression") != "on" || !v.i.inProgress() {
		out["reason"] = "unavailable"
		return nil
	}
	m, e := regressionVector(c, v, b, false)
	if e != nil {
		var p *problem
		if errors.As(e, &p) {
			out["reason"] = "verify"
			return nil
		}
		return e
	}
	plan, e := regressionPlan(c, v, b, m, "")
	if e != nil {
		var p *problem
		if errors.As(e, &p) && p.status != 422 {
			out["reason"] = "planning"
			return nil
		}
		return e
	}
	first, last := checkCompletion(m.service, c.now)
	if !last.Add(time.Hour).Before(checkEarlier(first.Add(24*time.Hour), plan.hard)) {
		out["reason"] = "planning"
		return nil
	}
	available, e := regressionCapacity(c, m.service, false)
	if e != nil {
		return e
	}
	if !available {
		out["reason"] = "unavailable"
		return nil
	}
	out["manifest_ref"], out["manifest"], out["planning_ref"], out["authors"] = m.ref, m.display, plan.ref, plan.authors
	generation, e := checkGeneration(c, true)
	if e != nil {
		return e
	}
	out["planning_scope_ref"] = c.digest("regression.plan.scope", []any{c.actor, c.epoch, generation, v.g.lead, v.g.id, v.g.revision, b.seq + 1, plan.scope, m.ref, checkFrozenService(m.service)})
	out["hard_until"] = plan.hard.UTC()
	out["completion_range"], out["expires_at"] = []time.Time{first, last}, plan.expires
	checkAllow(out, "regression.preview")
	return nil
}

func init() {
	nextRead("/check-groups/:group_id/runs", "regression", regressionRunsRead)
	nextRead("/check-groups/:group_id/runs/:run_ref", "regression", regressionRunsRead)
}
