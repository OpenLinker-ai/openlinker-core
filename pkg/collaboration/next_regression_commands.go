package collaboration

import (
	"bytes"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

func init() {
	for _, kind := range []string{"regression.preview", "regression.start", "regression.stop"} {
		nextAction(kind, func(c *command) (M, error) { return regressionOperation(c, nil, true) }, func(c *command, result M) error { _, e := regressionOperation(c, result, false); return e })
	}
}

func regressionCapacity(c *command, svc M, lock bool) (bool, error) {
	if lock {
		if e := c.lockSubject("regression.provider", str(svc, "provider_ref")); e != nil {
			return false, e
		}
	}
	var pending, daily int64
	e := c.tx.QueryRow(c.ctx, `SELECT count(*) FILTER(WHERE x.cleared_at IS NULL),
 count(*) FILTER(WHERE x.cleared_at IS NULL AND r.accepted_at IS NULL OR
   x.remote_ref IS NOT NULL AND COALESCE(r.accepted_at,x.created_at)>=date_trunc('day',$2::timestamptz,'UTC'))
 FROM work_regression_custody x LEFT JOIN work_regression_runs r USING(business_key)
 WHERE x.provider_ref=$1 AND (x.cleared_at IS NULL OR x.cleared_at>=date_trunc('day',$2::timestamptz,'UTC'))`, svc["provider_ref"], c.now).Scan(&pending, &daily)
	return pending < num(svc, "concurrency") && daily < num(svc, "daily"), e
}

func regressionOperation(c *command, result M, write bool) (M, error) {
	if c.kind == "regression.stop" {
		return regressionStop(c, result, write)
	}
	group := str(c.target, "group_id")
	v, e := checkViewLoad(c, group, write)
	if e != nil {
		return nil, e
	}
	g := v.g
	if !g.required || !v.bound || c.nextMode("regression") == "disabled" {
		return nil, fail(404, "unavailable")
	}
	if result != nil {
		if c.kind == "regression.start" {
			r, e := regressionLoad(c, g.id, str(result, "run_ref"), false)
			if e != nil {
				return nil, e
			}
			if !r.current(c, v) || r.seq != num(result, "seq") {
				return nil, fail(404, "unavailable")
			}
		}
		return nil, nil
	}
	if c.nextMode("regression") != "on" || c.mode != "on" || !v.i.inProgress() || g.ended != nil {
		return nil, fail(409, "execution_unavailable")
	}
	if e = c.match("X", g.revision); e != nil {
		return nil, e
	}
	b, e := regressionBudgetLoad(c, g.id, write)
	if e != nil {
		return nil, e
	}
	if b.blocked != "" || b.reserved != 0 || b.used >= 3 || num(c.input, "expected_seq") != b.seq+1 {
		return nil, fail(409, "execution_unavailable")
	}
	prior, e := regressionLatest(c, g.id)
	if e != nil {
		return nil, e
	}
	if prior != nil && (prior.cleared == nil || prior.applicable && prior.ended != nil && c.now.Before(prior.ended.Add(24*time.Hour))) {
		return nil, fail(409, "execution_unavailable")
	}
	m, e := regressionVector(c, v, b, write)
	if e != nil {
		return nil, e
	}
	if m.ref != str(c.input, "manifest_ref") {
		return nil, fail(409, "manifest_changed")
	}
	var data M
	var expires time.Time
	coord := obj(c.input, "coordination")
	if c.kind == "regression.start" {
		var fingerprint string
		data, fingerprint, expires, e = checkPreviewRead(c, "regression", v.i, g.id, g.revision)
		if e != nil {
			return nil, e
		}
		if m.ref != fingerprint || num(data, "expected_seq") != b.seq+1 {
			return nil, fail(409, "manifest_changed")
		}
		coord = obj(data, "coordination")
	}
	if str(coord, "planning_ref") == "" {
		return nil, fail(422, "invalid_plan")
	}
	p, e := regressionPlan(c, v, b, m, str(coord, "planning_ref"))
	if e != nil {
		return nil, e
	}
	available, e := regressionCapacity(c, m.service, write)
	if e != nil {
		return nil, e
	}
	if !available {
		return nil, retryAfter(60)
	}
	if !c.now.Before(p.expires) {
		return nil, fail(410, "planning_expired")
	}
	if write && (!c.now.Before(m.observed) || !checkRecent(c.now, v.conn.verified, 120*time.Second)) {
		return nil, fail(503, "observations_unavailable")
	}
	first, last := checkCompletion(m.service, c.now)
	from, until, e := checkCoordination(coord, c.now, first, last, p.hard, p.authors, true)
	if e != nil {
		return nil, e
	}
	if !write {
		return nil, nil
	}
	if c.kind == "regression.preview" {
		_, e = c.tx.Exec(c.ctx, `INSERT INTO work_regression_manifests(manifest_ref,group_id,lead_term,binding_epoch,evidence_digest,payload)
 VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(manifest_ref) DO NOTHING`, m.ref, g.id, g.lead, g.bindingEpoch, m.digest, m.payload)
		if e != nil {
			return nil, e
		}
		display := M{"manifest": m.display, "coordination": coord, "completion_range": []time.Time{first, last}, "common_start": from, "common_end": until, "latest_submit_at": until, "attempt_limit": 3, "proof_seconds": 86400, "allow_extra_commits": true}
		b.project(display)
		return checkPreviewCreate(c, "regression", v.i, g.id, g.revision, m.ref, c.input, display, p.expires)
	}
	var stored M
	e = c.tx.QueryRow(c.ctx, `SELECT payload FROM work_regression_manifests WHERE manifest_ref=$1 AND group_id=$2 AND lead_term=$3 AND binding_epoch=$4 AND evidence_digest=$5 FOR SHARE`, m.ref, g.id, g.lead, g.bindingEpoch, m.digest).Scan(&stored)
	if e != nil {
		return nil, e
	}
	if !bytes.Equal(canonical(stored), canonical(m.payload)) {
		return nil, fail(409, "manifest_changed")
	}
	generation, e := checkGeneration(c, true)
	if e != nil {
		return nil, e
	}
	if e = checkPreviewConsume(c); e != nil {
		return nil, e
	}
	if !c.now.Before(expires) || !c.now.Before(p.expires) || !c.now.Before(m.observed) || !checkRecent(c.now, v.conn.verified, 120*time.Second) {
		return nil, fail(410, "preview_expired")
	}
	if b.key == "" {
		_, e = c.tx.Exec(c.ctx, `INSERT INTO work_regression_budgets(group_id,item_id,policy_ref,budget_key,vector_digest,configuration,checkouts)
 VALUES($1,$2,$3,$4,$5,$6,$7)`, g.id, v.i.ID, g.policy, m.key, m.vector, m.configuration, m.checkouts)
		if e != nil {
			return nil, e
		}
	}
	tag, e := c.tx.Exec(c.ctx, `UPDATE work_regression_budgets SET reserved=1,last_seq=last_seq+1 WHERE group_id=$1 AND budget_key=$2 AND last_seq=$3 AND blocked IS NULL AND reserved=0 AND used<3`, g.id, m.key, b.seq)
	if e != nil {
		return nil, e
	}
	if tag.RowsAffected() != 1 {
		return nil, fail(409, "execution_unavailable")
	}
	run := id()
	business := c.digest("regression.dispatch", []any{c.incarnation, g.connection, g.id, m.ref, b.seq + 1})
	authority := regressionAuthority(c, m.service, business)
	_, e = c.tx.Exec(c.ctx, `INSERT INTO work_regression_custody(business_key,provider_ref,authority_ref,created_at) VALUES($1,$2,$3,$4)`, business, m.service["provider_ref"], authority, c.now)
	if e != nil {
		return nil, e
	}
	dispatchUntil := checkEarlier(p.expires, expires)
	planning := p.snapshot()
	planning["coordination"], planning["hard_until"] = coord, p.hard.UTC()
	_, e = c.tx.Exec(c.ctx, `INSERT INTO work_regression_runs(id,group_id,seq,incarnation,generation,actor,epoch,lead_term,connection_ref,binding_epoch,provider_ref,manifest_ref,business_key,created_at,dispatch_until,planning)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)`, run, g.id, b.seq+1, c.incarnation, generation, c.actor, c.epoch, g.lead, g.connection, g.bindingEpoch, m.service["provider_ref"], m.ref, business, c.now, dispatchUntil, planning)
	if e != nil {
		return nil, e
	}
	if e = checkBump(c, g.id); e != nil {
		return nil, e
	}
	return M{"run_ref": run, "seq": b.seq + 1}, nil
}

func regressionStop(c *command, result M, write bool) (M, error) {
	i, v, cat, _, e := regressionAccess(c, write)
	if e != nil {
		return nil, e
	}
	group, ref := str(c.target, "group_id"), str(c.target, "run_ref")
	r, e := regressionLoad(c, group, ref, write)
	if e != nil {
		return nil, e
	}
	if v == nil && (r.actor != c.actor || r.epoch != c.epoch) {
		return nil, fail(404, "unavailable")
	}
	if v == nil {
		c.bind(i.ID, r.lead)
	}
	if result != nil {
		if !r.mayInspect(c, cat) || str(result, "run_ref") != r.id {
			return nil, fail(404, "unavailable")
		}
		return nil, nil
	}
	if !r.mayStop(c, cat) {
		return nil, fail(409, "stop_unavailable")
	}
	if e = c.match("E", r.revision); e != nil {
		return nil, e
	}
	if !write {
		return nil, nil
	}
	if e = regressionInterrupt(c, r, "requested"); e != nil {
		return nil, e
	}
	if e = checkBump(c, group); e != nil {
		return nil, e
	}
	return M{"run_ref": ref, "stop_state": r.status}, nil
}

func regressionInterrupt(c *command, r *regressionRun, reason string) error {
	if r.cleared != nil || r.stopped != nil {
		return nil
	}
	if e := c.resample(); e != nil {
		return e
	}
	if r.permitted == nil {
		tag, e := c.tx.Exec(c.ctx, `UPDATE work_regression_budgets SET reserved=0 WHERE group_id=$1 AND reserved=1 AND last_seq=$2`, r.group, r.seq)
		if e != nil {
			return e
		}
		if tag.RowsAffected() != 1 {
			return fail(503, "reservation_mismatch")
		}
		r.status = "canceled"
		_, e = c.tx.Exec(c.ctx, `UPDATE work_regression_runs SET status='canceled',reason=$2,revision=revision+1,cleared_at=$3,stop_requested_at=$3,superseded_at=$3,
  applicable=false,lease_generation=lease_generation+1,lease_until=NULL WHERE id=$1 AND permitted_at IS NULL AND cleared_at IS NULL`, r.id, reason, c.now)
		if e != nil {
			return e
		}
		_, e = c.tx.Exec(c.ctx, "UPDATE work_regression_custody SET cleared_at=$2 WHERE business_key=$1", r.key, c.now)
		return e
	}
	r.status = "stop_requested"
	_, e := c.tx.Exec(c.ctx, `UPDATE work_regression_runs SET status='stop_requested',reason=$2,revision=revision+1,stop_requested_at=$3,
 superseded_at=COALESCE(superseded_at,$3),applicable=false,lease_generation=lease_generation+1,lease_until=NULL,next_check_at=$3
 WHERE id=$1 AND permitted_at IS NOT NULL AND cleared_at IS NULL AND stop_requested_at IS NULL`, r.id, reason, c.now)
	return e
}

func checkStopGroup(c *command, group, reason string) error {
	installed, e := checkHasTable(c, "work_regression_runs")
	if e != nil || !installed {
		return e
	}
	if _, e = regressionBudgetLoad(c, group, true); e != nil {
		return e
	}
	active, e := regressionScan(c.tx.QueryRow(c.ctx, regressionRunColumns+"WHERE r.group_id=$1 AND r.cleared_at IS NULL FOR UPDATE OF r", group))
	if e != nil && !errors.Is(e, pgx.ErrNoRows) {
		return e
	}
	if active != nil {
		if e = regressionInterrupt(c, active, reason); e != nil {
			return e
		}
	}
	_, e = c.tx.Exec(c.ctx, `UPDATE work_regression_runs SET applicable=false,superseded_at=COALESCE(superseded_at,$2),reason=$3,revision=revision+1
 WHERE group_id=$1 AND applicable`, group, c.now, reason)
	return e
}
