package collaboration

import (
	"context"
	"errors"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog/log"
)

type requiredLease struct {
	scope                               string
	generation, seq, fence, incarnation int64
	baseline, restore                   bool
	covered                             *time.Time
	acquired                            time.Time
}

func requiredSourceWorker(h *Handler, ctx context.Context) {
	if h.cfg == nil || h.cfg.WorkCheckRegistry == "" || h.pool == nil {
		return
	}
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			work, cancel := context.WithTimeout(ctx, 45*time.Second)
			err := h.ReconcileProofSources(work, 64)
			cancel()
			if err != nil && ctx.Err() == nil {
				log.Warn().Msg("proof source verification deferred")
			}
		}
	}
}

func requiredReadySource(c *command, restore bool) (bool, error) {
	ok, err := requiredInstalled(c)
	if err != nil || !ok {
		return false, err
	}
	err = c.tx.QueryRow(c.ctx, `SELECT incarnation FROM work_mode
 WHERE singleton AND ready AND (
 (NOT $1::boolean AND verified AND mode<>'blocked') OR
 ($1::boolean AND NOT verified AND mode='blocked')) FOR SHARE`, restore).Scan(&c.incarnation)
	if requiredAbsent(err) {
		return false, nil
	}
	return err == nil, err
}

func (h *Handler) requiredLeaseSource(ctx context.Context, scopes []string, restore bool) (requiredLease, error) {
	l := requiredLease{restore: restore}
	err := pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		c := &command{ctx: ctx, tx: tx}
		ok, err := requiredReadySource(c, restore)
		if err != nil || !ok {
			return err
		}
		l.incarnation = c.incarnation
		if err = c.resample(); err != nil {
			return err
		}
		l.acquired = c.now
		err = tx.QueryRow(ctx, `WITH due AS (
    SELECT s.scope_id FROM work_proof_sources s WHERE s.external AND s.scope_id=ANY($1)
     AND s.next_check_at<=$2 AND (s.lease_until IS NULL OR s.lease_until<=$2)
     AND EXISTS(SELECT 1 FROM work_proof_dependencies d WHERE d.scope_id=s.scope_id)
    ORDER BY s.next_check_at,s.scope_id LIMIT 1 FOR UPDATE SKIP LOCKED
   ) UPDATE work_proof_sources s SET lease_generation=s.lease_generation+1,lease_until=$2::timestamptz+interval '30 seconds'
    FROM due WHERE s.scope_id=due.scope_id
    RETURNING s.scope_id,s.source_generation,s.contiguous_seq,s.lease_generation,s.gaps,s.covered_through`, scopes, l.acquired).
			Scan(&l.scope, &l.generation, &l.seq, &l.fence, &l.baseline, &l.covered)
		if requiredAbsent(err) {
			return nil
		}
		return err
	})
	return l, err
}

func (l requiredLease) read(ctx context.Context, config M) (M, error) {
	q := url.Values{}
	q.Set("scope", strings.TrimPrefix(l.scope, "external:"))
	q.Set("source_generation", strconv.FormatInt(l.generation, 10))
	q.Set("baseline", strconv.FormatBool(l.baseline))
	from := l.seq
	if l.baseline {
		from = 0
	}
	q.Set("after", strconv.FormatInt(from, 10))
	return checkRemoteObject(ctx, str(config, "endpoint")+"?"+q.Encode(), checkSecret(config, "credential_env"), nil)
}

func (l requiredLease) record(c *command, event M, generation int64, covered time.Time) (bool, error) {
	if !exact(event, "seq", "reason", "proof_ref", "effective_at") || !requiredLossReason(str(event, "reason")) ||
		event["proof_ref"] != nil && !isID(str(event, "proof_ref")) || num(event, "seq") <= 0 {
		return false, nil
	}
	at, err := checkTime(str(event, "effective_at"))
	if err != nil || at.After(covered) {
		return false, nil
	}
	tag, err := c.tx.Exec(c.ctx, `INSERT INTO work_proof_losses AS current(scope_id,source_generation,seq,proof_ref,reason,effective_at,confirmed_at)
 VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(scope_id,source_generation,seq)
 DO UPDATE SET reason=current.reason WHERE current.reason=excluded.reason AND current.effective_at=excluded.effective_at
 AND current.proof_ref IS NOT DISTINCT FROM excluded.proof_ref`,
		l.scope, generation, num(event, "seq"), nullableID(str(event, "proof_ref")), str(event, "reason"), at, c.now)
	return tag.RowsAffected() == 1, err
}

func (l requiredLease) consume(c *command, page M) (bool, error) {
	if !exact(page, "scope", "source_generation", "after", "contiguous_seq", "covered_through", "baseline", "complete", "events") ||
		str(page, "scope") != strings.TrimPrefix(l.scope, "external:") {
		return false, nil
	}
	gen, after, through := num(page, "source_generation"), num(page, "after"), num(page, "contiguous_seq")
	covered, err := checkTime(str(page, "covered_through"))
	baseline, valid := page["baseline"].(bool)
	if err != nil || covered.After(c.now) || !valid || gen < l.generation || after < 0 || through < after {
		return false, nil
	}
	events := list(page, "events")
	continuous := events != nil && page["complete"] == true && through-after == int64(len(events))
	if !baseline && (l.baseline || gen != l.generation || after > l.seq) || baseline && after != 0 ||
		gen == l.generation && through < l.seq || l.covered != nil && covered.Before(*l.covered) {
		continuous = false
	}
	for n, entry := range events {
		event, _ := entry.(M)
		ok, err := l.record(c, event, gen, covered)
		if err != nil {
			return false, err
		}
		if !ok || num(event, "seq") != after+int64(n)+1 {
			continuous = false
		}
	}
	if !continuous {
		return false, nil
	}
	if baseline {
		var incomplete bool
		err = c.tx.QueryRow(c.ctx, `SELECT EXISTS(
   SELECT 1 FROM work_proof_losses a WHERE a.scope_id=$1 AND NOT EXISTS(
    SELECT 1 FROM work_proof_losses b WHERE b.scope_id=a.scope_id AND b.source_generation=$2 AND b.seq<=$3
     AND a.proof_ref IS NOT DISTINCT FROM b.proof_ref AND a.effective_at=b.effective_at AND a.reason=b.reason
   ))`, l.scope, gen, through).Scan(&incomplete)
		if err != nil || incomplete {
			return false, err
		}
	}
	_, err = c.tx.Exec(c.ctx, `UPDATE work_proof_sources SET source_generation=$2,contiguous_seq=$3,covered_through=$4,
  gaps=false,last_observed_at=$5,lease_until=NULL,next_check_at=$5::timestamptz+interval '60 seconds' WHERE scope_id=$1`,
		l.scope, gen, through, covered, c.now)
	return err == nil, err
}

func (h *Handler) requiredFinishSource(ctx context.Context, l requiredLease, page M, unreachable bool) error {
	var complete bool
	err := pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		c := &command{ctx: ctx, tx: tx, now: l.acquired}
		ok, err := requiredReadySource(c, l.restore)
		if err != nil || !ok || c.incarnation != l.incarnation {
			return err
		}
		ok, err = requiredLockSources(c, []string{l.scope}, true)
		if err != nil || !ok {
			return err
		}
		var until time.Time
		err = tx.QueryRow(ctx, `SELECT lease_until FROM work_proof_sources WHERE scope_id=$1 AND external AND lease_generation=$2
   AND source_generation=$3 AND contiguous_seq=$4 AND lease_until IS NOT NULL FOR UPDATE`, l.scope, l.fence, l.generation, l.seq).Scan(&until)
		if requiredAbsent(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if err = c.resample(); err != nil {
			return err
		}
		if !c.now.Before(until) {
			return nil
		}
		if !unreachable {
			complete, err = l.consume(c, page)
			if err != nil || complete {
				return err
			}
		}
		_, err = tx.Exec(ctx, `UPDATE work_proof_sources SET gaps=gaps OR $2,lease_until=NULL,next_check_at=$3::timestamptz+interval '15 seconds' WHERE scope_id=$1`,
			l.scope, !unreachable, c.now)
		return err
	})
	if err != nil {
		return err
	}
	if !complete {
		return fail(503, "proof_unavailable")
	}
	return nil
}

func (h *Handler) ReconcileProofSources(ctx context.Context, limit int) error {
	return h.requiredReconcile(ctx, limit, false)
}

func (h *Handler) ReconcileRestoredProofSources(ctx context.Context, limit int) error {
	return h.requiredReconcile(ctx, limit, true)
}

func (h *Handler) requiredReconcile(ctx context.Context, limit int, restore bool) error {
	if limit < 1 || limit > 1000 || h.pool == nil {
		return fail(503, "proof_unavailable")
	}
	catalog, err := checkCatalogLoad(h.cfg)
	if err != nil {
		return err
	}
	scopes := make([]string, 0, len(catalog.proofSources))
	for name := range catalog.proofSources {
		scopes = append(scopes, "external:"+name)
	}
	if len(scopes) == 0 {
		return nil
	}
	var deferred error
	for range limit {
		l, err := h.requiredLeaseSource(ctx, scopes, restore)
		if err != nil {
			return err
		}
		if l.scope == "" {
			break
		}
		if l.covered != nil && !l.acquired.Before(l.covered.Add(180*time.Second)) {
			log.Warn().Msg("proof coverage older than 180 seconds")
		}
		page, fetchErr := l.read(ctx, catalog.proofSources[strings.TrimPrefix(l.scope, "external:")])
		if err = h.requiredFinishSource(ctx, l, page, fetchErr != nil); err != nil {
			deferred = errors.Join(deferred, err)
		}
	}
	return deferred
}
