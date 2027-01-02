package collaboration

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

type regressionCustody struct {
	key, provider, authority, remote string
	since, claimed                   time.Time
}

func (h *Handler) checkDetached(ctx context.Context, cat *checkCatalog, limit int) error {
	var jobs []regressionCustody
	e := pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		c, e := checkBackground(h, ctx, tx, h.nextID)
		if e != nil {
			return e
		}
		if e = c.loadNextPolicy(); e != nil {
			return e
		}
		if !c.nextState.coherent {
			return fail(503, "checks_unavailable")
		}
		rows, e := tx.Query(ctx, `WITH selected AS (
  SELECT business_key FROM work_regression_custody WHERE detached_at IS NOT NULL AND cleared_at IS NULL AND next_check_at<=clock_timestamp()
   ORDER BY next_check_at,business_key LIMIT $1 FOR UPDATE SKIP LOCKED
  ) UPDATE work_regression_custody x SET next_check_at=clock_timestamp()+interval '35 seconds',escalated_at=COALESCE(x.escalated_at,clock_timestamp())
  FROM selected s WHERE s.business_key=x.business_key RETURNING x.business_key,x.provider_ref::text,x.authority_ref,COALESCE(x.remote_ref,''),x.created_at,x.next_check_at`, limit)
		if e != nil {
			return e
		}
		jobs, e = pgx.CollectRows(rows, func(row pgx.CollectableRow) (regressionCustody, error) {
			var j regressionCustody
			e := row.Scan(&j.key, &j.provider, &j.authority, &j.remote, &j.since, &j.claimed)
			return j, e
		})
		if e != nil {
			return e
		}
		valid := jobs[:0]
		var blocked []string
		for _, job := range jobs {
			if !job.authorized(c, cat) {
				blocked = append(blocked, job.key)
				continue
			}
			valid = append(valid, job)
		}
		jobs = valid
		if len(blocked) > 0 {
			_, e = tx.Exec(ctx, "UPDATE work_regression_custody SET next_check_at=clock_timestamp()+interval '6 hours' WHERE business_key=ANY($1::text[])", blocked)
		}
		return e
	})
	if e != nil {
		return e
	}
	return checkWalk(ctx, jobs, func(j regressionCustody) error {
		var provider M
		var remaining time.Duration
		err := pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
			c, e := checkBackground(h, ctx, tx, h.nextID)
			if e != nil {
				return e
			}
			provider, e = j.current(c)
			remaining = j.claimed.Sub(c.now)
			return e
		})
		if err != nil || provider == nil {
			return err
		}
		claim := regressionClaim{provider: provider, run: &regressionRun{key: j.key, remote: j.remote, stopped: &j.since}}
		step, cancel := context.WithTimeout(ctx, min(28*time.Second, remaining))
		result := claim.execute(step)
		cancel()
		return pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
			c, e := checkBackground(h, ctx, tx, h.nextID)
			if e != nil {
				return e
			}
			current, e := j.current(c)
			if e != nil || current == nil {
				return e
			}
			remote := j.remote
			if !result.contradiction && remote == "" && result.accepted != nil && !result.accepted.Before(j.since) && !result.accepted.After(c.now) {
				duplicate, e := regressionRemoteConflict(c, j.provider, result.remote, j.key)
				if e != nil {
					return e
				}
				if !duplicate {
					remote = result.remote
				} else {
					result.contradiction = true
				}
			}
			terminal := result.ended != nil && !result.ended.After(c.now) && remote != "" && remote == result.remote
			clear := result.sealed && !result.contradiction && (result.empty && remote == "" || terminal)
			next := c.now.Add(6 * time.Hour)
			_, e = tx.Exec(ctx, `UPDATE work_regression_custody SET remote_ref=$2,next_check_at=$3,cleared_at=CASE WHEN $4 THEN $5::timestamptz ELSE NULL END
   WHERE business_key=$1 AND detached_at IS NOT NULL AND next_check_at=$6 AND cleared_at IS NULL
   AND provider_ref=$7 AND authority_ref=$8 AND COALESCE(remote_ref,'')=$9 AND next_check_at>clock_timestamp()`, j.key, nullableID(remote), next, clear, c.now, j.claimed, j.provider, j.authority, j.remote)
			return e
		})
	})
}

func (j regressionCustody) authorized(c *command, cat *checkCatalog) bool {
	svc := cat.services[j.provider]
	return regressionCustodyMatches(c, svc, j.key, j.authority) && checkContains(svc, "operations", "seal") && checkContains(svc, "operations", "stop")
}

func (j regressionCustody) current(c *command) (M, error) {
	if e := c.loadNextPolicy(); e != nil {
		return nil, e
	}
	if !c.nextState.coherent {
		return nil, fail(503, "checks_unavailable")
	}
	var claimed bool
	err := c.tx.QueryRow(c.ctx, `SELECT true FROM work_regression_custody WHERE business_key=$1 AND provider_ref=$2
AND authority_ref=$3 AND COALESCE(remote_ref,'')=$4 AND created_at=$5 AND next_check_at=$6
AND detached_at IS NOT NULL AND cleared_at IS NULL FOR UPDATE`, j.key, j.provider, j.authority, j.remote, j.since, j.claimed).Scan(&claimed)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	current, err := checkCatalogLoad(c.cfg)
	if err != nil {
		return nil, err
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	if c.now.Before(j.since) || !c.now.Before(j.claimed) {
		return nil, nil
	}
	if !j.authorized(c, current) {
		_, err = c.tx.Exec(c.ctx, "UPDATE work_regression_custody SET next_check_at=clock_timestamp()+interval '6 hours' WHERE business_key=$1", j.key)
		return nil, err
	}
	return current.services[j.provider], nil
}
