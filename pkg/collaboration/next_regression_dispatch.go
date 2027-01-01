package collaboration

import (
	"bytes"
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

type regressionJob struct {
	ref, group, actor, connection string
	epoch                         int64
	stop                          bool
}

func (h *Handler) regressionReconcile(ctx context.Context, limit int, existing bool) error {
	cat, e := checkCatalogLoad(h.cfg)
	if e != nil {
		return e
	}
	ids := make([]string, 0, len(cat.services))
	for ref := range cat.services {
		ids = append(ids, ref)
	}
	if len(ids) == 0 && !existing {
		return nil
	}
	rows, e := h.pool.Query(ctx, `SELECT id::text,group_id::text,actor::text,connection_ref::text,epoch,stop_requested_at IS NOT NULL FROM work_regression_runs
 WHERE (provider_ref=ANY($1::uuid[]) OR $2 AND stop_requested_at IS NOT NULL) AND cleared_at IS NULL AND (permitted_at IS NOT NULL)=$2
 AND (lease_until IS NULL OR lease_until<=clock_timestamp()) AND next_check_at<=clock_timestamp()
 ORDER BY (stop_requested_at IS NULL),next_check_at,id LIMIT $3`, ids, existing, limit)
	if e != nil {
		return e
	}
	jobs, e := pgx.CollectRows(rows, func(row pgx.CollectableRow) (regressionJob, error) {
		var job regressionJob
		e := row.Scan(&job.ref, &job.group, &job.actor, &job.connection, &job.epoch, &job.stop)
		return job, e
	})
	if e != nil {
		return e
	}
	return checkWalk(ctx, jobs, func(job regressionJob) error {
		known := true
		if !job.stop {
			e := job.synchronize(ctx, h, cat)
			if e != nil {
				var p *problem
				if !errors.As(e, &p) && !errors.Is(e, pgx.ErrNoRows) {
					return e
				}
				known = false
			}
		}
		var claim *regressionClaim
		e := pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
			c, e := checkBackground(h, ctx, tx, h.nextID)
			if e != nil {
				return e
			}
			claim, e = job.claim(c, existing, known)
			return e
		})
		if e != nil || claim == nil {
			return e
		}
		step, cancel := context.WithTimeout(ctx, 28*time.Second)
		result := claim.execute(step)
		cancel()
		return pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
			c, e := checkBackground(h, ctx, tx, h.nextID)
			if e != nil {
				return e
			}
			return job.finish(c, claim, result, known)
		})
	})
}

func (j regressionJob) synchronize(ctx context.Context, h *Handler, cat *checkCatalog) error {
	var conn *checkConnection
	var principal string
	e := pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		c, e := checkBackground(h, ctx, tx, h.nextID)
		if e != nil {
			return e
		}
		if e = checkAssume(c, j.actor, j.epoch); e != nil {
			return e
		}
		if !c.eligible || c.nextMode("regression") != "on" {
			return nil
		}
		conn, e = loadCheckConnection(c, cat, j.connection)
		if e != nil {
			return e
		}
		principal = c.digest("checks.external_actor", []any{c.actor, c.epoch})
		return nil
	})
	if e != nil || conn == nil {
		return e
	}
	if e = checkAuthority(ctx, h, h.nextID, conn, cat, j.actor, principal, j.epoch, nil); e != nil {
		return e
	}
	return h.checkDueTargets(ctx, h.nextID, j.group, 8, true)
}

type regressionLocked struct {
	run     *regressionRun
	view    *checkView
	budget  *regressionBudget
	service M
}

func (j regressionJob) lock(c *command) (*regressionLocked, error) {
	if e := checkAssume(c, j.actor, j.epoch); e != nil {
		return nil, e
	}
	i, e := checkItemForGroup(c, j.group)
	if e != nil {
		return nil, e
	}
	var v *checkView
	var cat *checkCatalog
	if c.eligible && c.mine(i, "L") != nil && !i.Frozen && !i.cleared(c.now) && i.ClosedAt == nil {
		v, e = checkViewLoad(c, j.group, true)
		if e != nil {
			return nil, e
		}
		cat = v.cat
	} else {
		if _, e = checkGroupLoad(c, j.group, true); e != nil {
			return nil, e
		}
		cat, e = checkCatalogLoad(c.cfg)
		if e != nil {
			return nil, e
		}
	}
	b, e := regressionBudgetLoad(c, j.group, true)
	if e != nil {
		return nil, e
	}
	r, e := regressionLoad(c, j.group, j.ref, true)
	if e != nil {
		return nil, e
	}
	if r.cleared != nil || r.seq != b.seq || r.actor != j.actor || r.epoch != j.epoch {
		return nil, nil
	}
	return &regressionLocked{run: r, budget: b, view: v, service: cat.services[r.provider]}, nil
}
func (state *regressionLocked) usable(c *command, dispatch bool) error {
	r, v, b := state.run, state.view, state.budget
	if !r.current(c, v) || c.nextMode("regression") != "on" || !v.i.inProgress() || r.stopped != nil || r.superseded != nil || !v.cat.checkServiceAdmitted(state.service) || !regressionCustodyMatches(c, state.service, r.key, r.authority) {
		return fail(409, "authority_changed")
	}
	generation, e := checkGeneration(c, true)
	if e != nil {
		return e
	}
	if generation != r.generation {
		return fail(409, "authority_changed")
	}
	m, e := regressionVector(c, v, b, true)
	if e != nil {
		return e
	}
	if m.ref != r.manifest || !bytes.Equal(canonical(m.payload), canonical(r.payload)) {
		return fail(409, "manifest_changed")
	}
	if dispatch {
		if _, e = regressionSelected(c, v, r.planning); e != nil {
			return e
		}
		first, last := checkCompletion(state.service, c.now)
		hard, e := checkTime(str(r.planning, "hard_until"))
		if e != nil {
			return fail(409, "planning_changed")
		}
		if _, _, e = checkCoordination(obj(r.planning, "coordination"), c.now, first, last, hard, int(num(r.planning, "authors")), true); e != nil {
			return e
		}
	}
	if e = c.resample(); e != nil {
		return e
	}
	if dispatch && !c.now.Before(r.dispatch) {
		return fail(409, "dispatch_expired")
	}
	if !c.now.Before(m.observed) || !checkRecent(c.now, v.conn.verified, 120*time.Second) {
		return fail(503, "observations_unavailable")
	}
	return nil
}

func (j regressionJob) claim(c *command, existing, known bool) (*regressionClaim, error) {
	state, e := j.lock(c)
	if e != nil || state == nil {
		return nil, e
	}
	r, svc := state.run, state.service
	if c.now.Before(r.next) || r.leased != nil && c.now.Before(*r.leased) || existing != (r.permitted != nil) {
		return nil, nil
	}
	if r.stopped == nil {
		e = state.usable(c, !existing)
		unavailable := !known
		stop := !existing && !c.now.Before(r.dispatch)
		if e != nil {
			var p *problem
			if !errors.As(e, &p) {
				return nil, e
			}
			unavailable = unavailable || p.status == 503
			stop = stop || p.status != 503
		}
		if existing && r.permitted != nil && r.accepted != nil && !c.now.Before(r.accepted.Add(time.Duration(num(svc, "runtime_seconds")+num(svc, "queue_seconds"))*time.Second)) {
			stop = true
		}
		if stop {
			if e = regressionInterrupt(c, r, "input_unavailable"); e != nil {
				return nil, e
			}
			if e = checkBump(c, j.group); e != nil {
				return nil, e
			}
			return nil, nil
		}
		if unavailable && !existing {
			_, e = c.tx.Exec(c.ctx, `UPDATE work_regression_runs SET next_check_at=LEAST(dispatch_until,clock_timestamp()+interval '10 seconds') WHERE id=$1`, j.ref)
			return nil, e
		}
	}
	claim := &regressionClaim{run: r, provider: svc}
	e = c.tx.QueryRow(c.ctx, `UPDATE work_regression_runs SET lease_generation=lease_generation+1,lease_until=clock_timestamp()+interval '35 seconds' WHERE id=$1 RETURNING lease_generation,lease_until`, r.id).Scan(&r.lease, &r.leased)
	if e != nil {
		return nil, e
	}
	if !regressionCustodyMatches(c, svc, r.key, r.authority) || r.stopped != nil && (!checkContains(svc, "operations", "seal") || !checkContains(svc, "operations", "stop")) {
		if !existing || r.stopped == nil {
			return nil, fail(503, "custody_unavailable")
		}
		if r.escalated == nil {
			r.escalated = &c.now
		}
		return nil, state.persist(c, r.status)
	}
	if existing {
		return claim, nil
	}
	if e = state.usable(c, true); e != nil {
		return nil, e
	}
	if e = c.resample(); e != nil {
		return nil, e
	}
	claim.permit = id()
	claim.permitUntil = checkEarlier(r.dispatch, c.now.Add(time.Duration(num(svc, "permit_seconds"))*time.Second))
	if !c.now.Before(claim.permitUntil) {
		if e = regressionInterrupt(c, r, "dispatch_expired"); e != nil {
			return nil, e
		}
		return nil, checkBump(c, r.group)
	}
	_, e = c.tx.Exec(c.ctx, `INSERT INTO work_dispatch_permits(run_ref,group_id,seq,permit_ref,issued_at,expires_at,lease_generation)
 VALUES($1,$2,$3,$4,$5,$6,$7)`, r.id, r.group, r.seq, claim.permit, c.now, claim.permitUntil, r.lease)
	if e != nil {
		return nil, e
	}
	tag, e := c.tx.Exec(c.ctx, `UPDATE work_regression_runs SET permitted_at=$2,status='dispatching',revision=revision+1 WHERE id=$1
 AND permitted_at IS NULL AND cleared_at IS NULL AND lease_generation=$3 AND lease_until>clock_timestamp() AND dispatch_until>clock_timestamp()`, r.id, c.now, r.lease)
	if e != nil {
		return nil, e
	}
	if tag.RowsAffected() != 1 {
		return nil, fail(409, "dispatch_expired")
	}
	claim.request = M{"business_key": r.key, "permit_ref": claim.permit, "permit_until": claim.permitUntil.UTC(), "manifest": r.payload}
	if e = checkBump(c, r.group); e != nil {
		return nil, e
	}
	return claim, nil
}

func regressionCadence(attempts int) time.Duration {
	switch attempts {
	case 0:
		return time.Minute
	case 1:
		return 5 * time.Minute
	case 2:
		return 30 * time.Minute
	default:
		return 6 * time.Hour
	}
}

func (j regressionJob) finish(c *command, claim *regressionClaim, result regressionReport, known bool) error {
	state, e := j.lock(c)
	if e != nil || state == nil {
		return e
	}
	r, b := state.run, state.budget
	if r.lease != claim.run.lease || r.leased == nil || !c.now.Before(*r.leased) || r.permitted == nil || r.key != claim.run.key {
		return nil
	}
	if !bytes.Equal(canonical(state.service), canonical(claim.provider)) || r.authority != claim.run.authority || !regressionCustodyMatches(c, state.service, r.key, r.authority) {
		return nil
	}
	var permittedUntil time.Time
	if e = c.tx.QueryRow(c.ctx, `SELECT expires_at FROM work_dispatch_permits WHERE run_ref=$1 AND group_id=$2 AND seq=$3 AND issued_at=$4 FOR SHARE`, r.id, r.group, r.seq, r.permitted).Scan(&permittedUntil); e != nil {
		return e
	}
	if result.accepted != nil && (result.accepted.Before(*r.permitted) || !result.accepted.Before(permittedUntil) || result.accepted.After(c.now)) {
		result.contradiction = true
		result.accepted = nil
	}
	if result.started != nil && result.started.After(c.now) || result.ended != nil && result.ended.After(c.now) {
		result.contradiction = true
	}
	if result.accepted != nil && r.accepted == nil {
		duplicate, e := regressionRemoteConflict(c, r.provider, result.remote, r.key)
		if e != nil {
			return e
		}
		if duplicate {
			result.contradiction = true
		} else {
			tag, e := c.tx.Exec(c.ctx, `UPDATE work_regression_budgets SET reserved=0,used=used+1 WHERE group_id=$1 AND last_seq=$2 AND reserved=1 AND used<3`, r.group, r.seq)
			if e != nil {
				return e
			}
			if tag.RowsAffected() != 1 {
				return fail(503, "reservation_mismatch")
			}
			r.remote, r.accepted = result.remote, result.accepted
			b.used, b.reserved = b.used+1, 0
		}
	}
	if e = c.resample(); e != nil {
		return e
	}
	if r.leased == nil || !c.now.Before(*r.leased) {
		return fail(409, "lease_expired")
	}
	oldStatus := r.status
	r.next = c.now.Add(time.Minute)
	if result.sealed {
		r.sealed = &c.now
	}
	blocked := ""
	if result.empty && result.sealed && !result.contradiction && r.accepted == nil && r.stopped != nil {
		tag, e := c.tx.Exec(c.ctx, `UPDATE work_regression_budgets SET reserved=0 WHERE group_id=$1 AND last_seq=$2 AND reserved=1`, r.group, r.seq)
		if e != nil {
			return e
		}
		if tag.RowsAffected() != 1 {
			return fail(503, "reservation_mismatch")
		}
		r.status, r.reason, r.cleared = "canceled", "sealed_empty", &c.now
	} else if result.contradiction {
		r.status, r.reason, blocked = "quarantined", "contradictory_report", "quarantined"
	} else if result.ended != nil && r.accepted != nil {
		if !result.matches(r.payload) {
			r.status, r.reason, blocked = "quarantined", "report_mismatch", "quarantined"
		} else {
			r.started, r.ended = result.started, result.ended
			cost := num(result.report, "cost")
			r.cost = &cost
			r.status = result.outcome
			if r.stopped == nil || r.sealed != nil {
				r.cleared = &c.now
			}
			if r.status == "code_failed" {
				blocked = "code_failed"
				r.reason = "code_failed"
			}
			if result.outcome == "passed" {
				r.status = "verified"
				if r.stopped == nil && r.superseded == nil && b.blocked == "" {
					e = state.usable(c, false)
					var p *problem
					if e != nil && !errors.As(e, &p) {
						return e
					}
					if !known || p != nil && p.status == 503 {
						r.status, r.reason, r.cleared = "unknown", "verification_pending", nil
					} else if e == nil && checkRecent(c.now, *r.ended, 24*time.Hour) {
						proof, projection, dependencies, e := regressionProof(c, state.view, r)
						if e != nil {
							return e
						}
						r.proof, r.projection, r.dependencies, r.applicable, r.reason = proof, projection, dependencies, true, ""
					} else {
						r.reason = "inapplicable"
					}
				}
			}
		}
	} else if r.stopped != nil {
		r.status = "stop_requested"
	} else if result.outcome == "running" && r.accepted != nil {
		r.status, r.reason = "running", ""
		if result.started != nil {
			r.started = result.started
		}
	} else {
		r.status, r.reason = "unknown", "awaiting_provider"
	}
	if blocked != "" {
		if _, e = c.tx.Exec(c.ctx, `UPDATE work_regression_budgets SET blocked=CASE WHEN blocked='code_failed' THEN blocked ELSE $2 END WHERE group_id=$1`, r.group, blocked); e != nil {
			return e
		}
	}
	if b.blocked == "quarantined" && r.status != "code_failed" {
		r.status, r.reason, r.applicable = "quarantined", "review_required", false
	}
	return state.persist(c, oldStatus)
}

func regressionRemoteConflict(c *command, provider, remote, key string) (bool, error) {
	if e := c.lockSubject("regression.remote", provider+"."+remote); e != nil {
		return false, e
	}
	var duplicate bool
	e := c.tx.QueryRow(c.ctx, `SELECT EXISTS(SELECT FROM work_regression_custody WHERE provider_ref=$1 AND remote_ref=$2 AND business_key<>$3)
 OR EXISTS(SELECT FROM work_regression_runs WHERE provider_ref=$1 AND remote_ref=$2 AND business_key<>$3)`, provider, remote, key).Scan(&duplicate)
	return duplicate, e
}
