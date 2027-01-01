package collaboration

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog/log"
)

type checkJob struct {
	Target, Group, Actor string
	Epoch                int64
}
type checkClaim struct {
	checkJob
	connection                     *checkConnection
	catalog                        *checkCatalog
	reader                         checkGitReader
	principal, generation          string
	binding, lease, dirty, version int64
	authorized                     bool
}

func checkHasSchema(h *Handler, ctx context.Context) (bool, bool, error) {
	var tracking, regression bool
	e := h.pool.QueryRow(ctx, `SELECT to_regclass('public.work_next_control') IS NOT NULL AND to_regclass('public.work_check_targets') IS NOT NULL,to_regclass('public.work_regression_runs') IS NOT NULL`).Scan(&tracking, &regression)
	return tracking, regression, e
}

func (h *Handler) ReconcileChecks(ctx context.Context, limit int) error {
	if h == nil || h.pool == nil || h.cfg == nil || limit < 1 || limit > 500 {
		return fail(503, "checks_unavailable")
	}
	tracking, regression, e := checkHasSchema(h, ctx)
	if e != nil || !tracking {
		return e
	}
	var first error
	if regression {
		cat, e := checkCatalogLoad(h.cfg)
		if e != nil {
			return e
		}
		if e = h.checkDisclosures(ctx, cat); e != nil {
			return e
		}
		if e = h.checkDetached(ctx, cat, limit); e != nil {
			first = e
		}
		if e = h.regressionReconcile(ctx, limit, true); e != nil && first == nil {
			first = e
		}
	}
	if e = h.checkDueTargets(ctx, h.nextID, "", limit, false); e != nil && first == nil {
		first = e
	}
	if regression {
		if e = h.regressionReconcile(ctx, limit, false); e != nil && first == nil {
			first = e
		}
	}
	return first
}

func checkWorker(h *Handler, ctx context.Context) {
	if h.cfg == nil || h.cfg.WorkCheckRegistry == "" {
		return
	}
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			step, cancel := context.WithTimeout(ctx, 40*time.Second)
			e := h.ReconcileChecks(step, 80)
			cancel()
			if e != nil && ctx.Err() == nil {
				log.Warn().Msg("check reconciliation deferred")
			}
		}
	}
}
func init() { nextStart(checkWorker) }

func checkWalk[T any](ctx context.Context, jobs []T, work func(T) error) error {
	if len(jobs) == 0 {
		return nil
	}
	ch := make(chan T, len(jobs))
	for _, job := range jobs {
		ch <- job
	}
	close(ch)
	var once sync.Once
	var first error
	var wait sync.WaitGroup
	for range min(4, len(jobs)) {
		wait.Add(1)
		go func() {
			defer wait.Done()
			for j := range ch {
				if ctx.Err() != nil {
					return
				}
				if e := work(j); e != nil && !errors.Is(e, pgx.ErrNoRows) && !errors.Is(e, errLockSetChanged) {
					var p *problem
					if errors.As(e, &p) && p.status < 500 {
						continue
					}
					once.Do(func() { first = e })
				}
			}
		}()
	}
	wait.Wait()
	if first != nil {
		return first
	}
	return ctx.Err()
}

func (h *Handler) checkDueTargets(ctx context.Context, instance, group string, limit int, urgent bool) error {
	cat, e := checkCatalogLoad(h.cfg)
	if e != nil || len(cat.installations) == 0 {
		return e
	}
	providers := make([]string, 0, len(cat.installations))
	for provider := range cat.installations {
		providers = append(providers, provider)
	}
	rows, e := h.pool.Query(ctx, `WITH due AS (
 SELECT t.id AS target,t.group_id AS gid,term.user_id AS actor,term.epoch,t.next_check_at,
 row_number() OVER(PARTITION BY term.user_id ORDER BY t.next_check_at,t.position,t.id) AS ordinal
 FROM work_check_targets t JOIN work_check_groups g ON g.id=t.group_id
 JOIN work_check_connections x ON x.id=g.connection_ref AND x.revoked_at IS NULL AND x.expires_at>clock_timestamp()
 JOIN work_terms term ON term.id=g.lead_term AND term.ended_at IS NULL
 WHERE g.ended_at IS NULL AND x.provider_ref=ANY($1::uuid[]) AND ($2::uuid IS NULL OR g.id=$2)
 AND (t.lease_until IS NULL OR t.lease_until<=clock_timestamp())
 AND (NOT $3 AND t.next_check_at<=clock_timestamp() OR $3 AND (t.observed_at IS NULL OR t.observed_at<=clock_timestamp()-interval '120 seconds' OR t.freshness<>'current' OR t.dirty_seq<>t.covered_seq)
 AND (t.attempts=0 OR t.next_check_at<=clock_timestamp()))
 AND (t.freshness<>'unauthorized' OR NOT g.required AND EXISTS(
 SELECT FROM work_connection_grants k WHERE k.connection_ref=x.id AND k.scope_epoch=x.scope_epoch AND k.target_ref=t.target_ref
 AND k.purpose='read' AND k.revoked_at IS NULL AND k.expires_at>clock_timestamp())))
 SELECT target::text,gid::text,actor::text,epoch FROM due ORDER BY ordinal,next_check_at,target LIMIT $4`, providers, nullableID(group), urgent, limit)
	if e != nil {
		return e
	}
	jobs, e := pgx.CollectRows(rows, pgx.RowToStructByPos[checkJob])
	if e != nil {
		return e
	}
	reads := &checkGitReadGroup{}
	return checkWalk(ctx, jobs, func(job checkJob) error {
		var claim *checkClaim
		e := pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
			c, e := checkBackground(h, ctx, tx, instance)
			if e != nil {
				return e
			}
			if e = checkAssume(c, job.Actor, job.Epoch); e != nil {
				return e
			}
			if c.nextMode("tracking") == "disabled" {
				return nil
			}
			claim, e = job.claim(c, urgent)
			return e
		})
		if e != nil || claim == nil {
			return e
		}
		step, cancel := context.WithTimeout(ctx, 25*time.Second)
		defer cancel()
		reader := claim.reader
		reader.ctx = checkGitReadContext(step, h.pool, reader.install, reads)
		var snapshot M
		if !urgent {
			e = checkAuthority(step, h, instance, claim.connection, claim.catalog, claim.Actor, claim.principal, claim.Epoch, claim)
			if e == nil && !claim.authorized {
				return nil
			}
		}
		if e == nil {
			snapshot, e = reader.observe()
		}
		remoteErr := e
		return pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
			c, e := checkBackground(h, ctx, tx, instance)
			if e != nil {
				return e
			}
			if e = checkAssume(c, job.Actor, job.Epoch); e != nil {
				return e
			}
			return claim.finish(c, snapshot, remoteErr)
		})
	})
}

func checkPinnedCommit(c *command, group string, t checkTarget) (string, error) {
	var pin string
	e := c.tx.QueryRow(c.ctx, `SELECT entry->>'commit' FROM work_regression_budgets b CROSS JOIN LATERAL jsonb_array_elements(b.checkouts) AS entry
 WHERE b.group_id=$1 AND (entry->>'repository')::bigint=$2 AND entry->>'branch'=$3`, group, t.repo, t.branch).Scan(&pin)
	if errors.Is(e, pgx.ErrNoRows) {
		return "", nil
	}
	return pin, e
}

func (job checkJob) claim(c *command, urgent bool) (*checkClaim, error) {
	v, e := checkViewLoad(c, job.Group, true)
	if e != nil {
		return nil, e
	}
	g := v.g
	if g.ended != nil || !v.valid || v.conn == nil || g.required && !v.bound {
		return nil, nil
	}
	for _, t := range v.targets {
		if t.id != job.Target || !v.conn.has(t.ref, "read", c.now) {
			continue
		}
		if !urgent && c.now.Before(t.next) || urgent && v.fresh(c, t) == "current" && t.observed != nil && checkRecent(c.now, *t.observed, 120*time.Second) {
			return nil, nil
		}
		generation, e := checkGeneration(c, g.required)
		if e != nil {
			return nil, e
		}
		claim := &checkClaim{checkJob: job, connection: v.conn, catalog: v.cat, generation: generation, binding: g.bindingEpoch, dirty: t.dirty, version: t.generation, principal: c.digest("checks.external_actor", []any{c.actor, c.epoch})}
		claim.reader = checkGitReader{install: v.cat.installations[v.conn.provider], target: v.cat.targets[t.ref], rule: obj(g.settings, "rule")}
		if g.required {
			claim.reader.pin, e = checkPinnedCommit(c, g.id, t)
			if e != nil {
				return nil, e
			}
		}
		e = c.tx.QueryRow(c.ctx, `UPDATE work_check_targets SET lease_generation=lease_generation+1,lease_until=clock_timestamp()+interval '30 seconds'
 WHERE id=$1 AND (lease_until IS NULL OR lease_until<=clock_timestamp())
 AND (attempts=0 OR next_check_at<=clock_timestamp()) RETURNING lease_generation`, t.id).Scan(&claim.lease)
		if errors.Is(e, pgx.ErrNoRows) {
			return nil, nil
		}
		return claim, e
	}
	return nil, nil
}

func (claim *checkClaim) finish(c *command, snapshot M, remoteErr error) error {
	if c.nextMode("tracking") == "disabled" {
		return nil
	}
	v, e := checkViewLoad(c, claim.Group, true)
	if e != nil {
		return e
	}
	g := v.g
	if g.ended != nil || !v.valid || g.bindingEpoch != claim.binding || g.connection != claim.connection.id || v.conn == nil || v.conn.version != claim.connection.version || g.required && !v.bound {
		return nil
	}
	generation, e := checkGeneration(c, g.required)
	if e != nil {
		return e
	}
	if generation != claim.generation {
		return nil
	}
	for n, t := range v.targets {
		if t.id != claim.Target || t.generation != claim.version || !v.conn.has(t.ref, "read", c.now) {
			continue
		}
		var attempts int
		e = c.tx.QueryRow(c.ctx, `UPDATE work_check_targets SET lease_until=NULL WHERE id=$1 AND lease_generation=$2 AND lease_until>clock_timestamp() RETURNING attempts`, t.id, claim.lease).Scan(&attempts)
		if errors.Is(e, pgx.ErrNoRows) {
			return nil
		}
		if e != nil {
			return e
		}
		if e = c.resample(); e != nil {
			return e
		}
		var pin string
		if g.required {
			pin, e = checkPinnedCommit(c, g.id, t)
			if e != nil {
				return e
			}
		}
		superseded := t.dirty != claim.dirty || pin != claim.reader.pin
		if superseded && remoteErr == nil {
			_, e = c.tx.Exec(c.ctx, "UPDATE work_check_targets SET next_check_at=clock_timestamp(),freshness='syncing' WHERE id=$1", t.id)
			return e
		}
		if remoteErr != nil {
			delay := time.Duration(5<<min(attempts, 6)) * time.Second
			var remote *checkRemoteError
			state := "incomplete"
			if errors.As(remoteErr, &remote) {
				delay = max(delay, remote.retry)
				if remote.removed {
					state = "unauthorized"
				}
				if remote.removed || remote.status == 401 || remote.status == 403 || remote.status == 404 || remote.status == 429 {
					delay = max(delay, time.Minute<<min(attempts, 6))
				}
			}
			delay = min(delay, time.Duration(1<<63-1)-15*time.Second)
			delay += time.Duration(rand.Int64N(int64(1 + min(delay/4, 15*time.Second))))
			if superseded {
				_, e = c.tx.Exec(c.ctx, "UPDATE work_check_targets SET attempts=attempts+1,next_check_at=$2,freshness='syncing' WHERE id=$1", t.id, c.now.Add(delay))
				return e
			}
			if snapshot == nil {
				snapshot = checkSubset(t.snapshot, "state", "head", "base_commit", "checked_commit", "merge_commit", "merged_at")
			}
			snapshot["checks"] = "indeterminate"
			snapshot["reason"] = "verification_incomplete"
			_, e = c.tx.Exec(c.ctx, `UPDATE work_check_targets SET attempts=attempts+1,next_check_at=$2,freshness=$3,snapshot=$4 WHERE id=$1`, t.id, c.now.Add(delay), state, snapshot)
			if e != nil {
				return e
			}
			if state == "unauthorized" && g.required {
				return checkUnbind(c, g.id, "scope_changed")
			}
			if state == "unauthorized" && t.freshness != "unauthorized" {
				if e = checkClearReminders(c, g.id, t.id); e != nil {
					return e
				}
				return checkBump(c, g.id)
			}
			return nil
		}
		digest := t.observationDigest(c, g.bindingEpoch, snapshot)
		changed := t.digest != digest || t.observation == ""
		if changed {
			if e = checkClearReminders(c, g.id, t.id); e != nil {
				return e
			}
			if g.required && t.evidence > 0 {
				if e = checkStopGroup(c, g.id, "evidence_changed"); e != nil {
					return e
				}
			}
			t.evidence++
			t.observation = id()
			_, e = c.tx.Exec(c.ctx, `INSERT INTO work_check_observations(id,target_id,evidence_epoch,generation,covered_seq,observed_at,evidence_digest,snapshot)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8)`, t.observation, t.id, t.evidence, t.generation, t.dirty, c.now, digest, snapshot)
			if e != nil {
				return e
			}
			if e = checkBump(c, g.id); e != nil {
				return e
			}
			c.nextMetric("condition_verified", "tracking", g.item, t.id, t.evidence, c.now, time.Time{})
		}
		interval := time.Minute
		if snapshot["state"] == "closed_unmerged" || snapshot["state"] == "draft" || snapshot["state"] == "merged" && snapshot["checks"] == "passed" {
			interval = 5 * time.Minute
		}
		t.planned = c.now.Add(interval)
		status := "current"
		if snapshot["checks"] == "indeterminate" {
			status = "incomplete"
		}
		_, e = c.tx.Exec(c.ctx, `UPDATE work_check_targets SET freshness=$2,snapshot=$3,evidence_digest=$4,evidence_epoch=$5,observation_ref=$6,observed_at=$7,
 covered_seq=dirty_seq,attempts=0,next_check_at=$8,planned_at=$8 WHERE id=$1`, t.id, status, snapshot, digest, t.evidence, t.observation, c.now, t.planned)
		if e != nil {
			return e
		}
		if !g.required {
			t.freshness, t.snapshot, t.covered, t.observed = status, snapshot, t.dirty, &c.now
			t.digest = digest
			v.targets[n] = t
			if v.targetReason(c) == "ready" {
				return checkEndGroup(c, g.id, "completed")
			}
		}
		break
	}
	return nil
}
