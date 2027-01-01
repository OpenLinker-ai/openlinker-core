package collaboration

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

type planJob struct {
	ID, Source, Binding, Delivery, Key string
	Version                            int64
	At                                 *time.Time
	Submitted, PermissionEnd           time.Time
	SourceVersion                      *int64
	Digest                             []byte
}

func planSchedule(c *command, pid string) error {
	p, e := planLoad(c, pid, true)
	if e != nil {
		return e
	}
	if !planCurrent(c, p) || p.Next == nil || p.Next.After(c.now) {
		return nil
	}
	return planStage(c, p, c.now.Add(time.Microsecond))
}

func planStage(c *command, p *workPlan, before time.Time) error {
	if p.Next == nil || !p.Next.Before(before) {
		return nil
	}
	next, e := p.Calendar.key(p.NextKey)
	if e != nil {
		return e
	}
	cutoff := before.Add(-planRetention)
	if next.Due.Before(cutoff) {
		next, e = p.Calendar.next(cutoff)
		if e != nil {
			return e
		}
	}
	for steps := 0; next.Due.Before(before) && steps < 35; steps++ {
		var planned, offset, processed any
		status, reason := "received", ""
		if next.Skipped {
			status, reason, processed = "ignored", "skipped_time", c.now
		} else {
			planned, offset = next.UTC, next.Offset
			if planWindow(next.UTC, p.From, p.Active, nil, next.End, c.now) == "missed" {
				status, reason, processed = "ignored", "missed", c.now
			}
		}
		if !next.Due.Before(p.From) && !next.Due.Before(p.Active) {
			_, e = c.tx.Exec(c.ctx, `INSERT INTO work_plan_jobs(plan_id,source,rule_version,period_key,planned_at,local_time,utc_offset,skipped_time,due_at,created_at,next_try,status,reason,processed_at)
			VALUES($1,'timer',$2,$3,$4,$5,$6,$7,$8,$9,$9,$10,$11,$12) ON CONFLICT DO NOTHING`,
				p.ID, p.Version, next.Key, planned, next.Local, offset, next.Skipped, next.Due, c.now, status, reason, processed)
			if e != nil {
				return e
			}
		}
		next, e = p.Calendar.advance(next.Key, 1)
		if e != nil {
			return e
		}
	}
	_, e = c.tx.Exec(c.ctx, "UPDATE work_plans SET next_key=$2,next_at=$3 WHERE id=$1", p.ID, next.Key, next.Due)
	return e
}

func (j *planJob) finish(c *command, status, reason string) error {
	_, e := c.tx.Exec(c.ctx, `UPDATE work_plan_jobs SET status=$2,reason=$3,processed_at=$4,period_key=$5,rule_version=NULLIF($6::bigint,0)
	 WHERE id=$1 AND processed_at IS NULL`, j.ID, status, reason, c.now, planOptional(j.Key), j.Version)
	return e
}

func planProcess(c *command, jobID string) error {
	var pid string
	e := c.tx.QueryRow(c.ctx, "SELECT plan_id::text FROM work_plan_jobs WHERE id=$1 AND processed_at IS NULL", jobID).Scan(&pid)
	if errors.Is(e, pgx.ErrNoRows) {
		return nil
	}
	if e != nil {
		return e
	}
	p, e := planLoad(c, pid, true)
	if errors.Is(e, pgx.ErrNoRows) {
		return nil
	}
	if e != nil {
		return e
	}
	j := planJob{ID: jobID}
	e = c.tx.QueryRow(c.ctx, `SELECT source,planned_at,COALESCE(rule_version,0),COALESCE(period_key,''),
	 COALESCE(binding_id::text,''),COALESCE(delivery_ref::text,''),created_at
	 FROM work_plan_jobs WHERE id=$1 AND plan_id=$2 AND processed_at IS NULL FOR UPDATE`, jobID, p.ID).
		Scan(&j.Source, &j.At, &j.Version, &j.Key, &j.Binding, &j.Delivery, &j.Submitted)
	if errors.Is(e, pgx.ErrNoRows) {
		return nil
	}
	if e != nil {
		return e
	}
	if !planCurrent(c, p) {
		return j.finish(c, "ignored", "disabled")
	}
	if j.Source == "external" {
		reason, err := j.checkDelivery(c, p)
		if err != nil {
			return err
		}
		if reason == "needs_check" {
			return j.finish(c, "needs_check", reason)
		}
		if reason != "" {
			return j.finish(c, "ignored", reason)
		}
	}
	if j.At == nil {
		return j.finish(c, "needs_check", "incomplete")
	}
	if !c.now.Before(j.Submitted.Add(24 * time.Hour)) {
		return j.finish(c, "ignored", "missed")
	}
	if j.At.After(c.now) {
		if !j.At.Before(j.Submitted.Add(24 * time.Hour)) {
			return j.finish(c, "needs_check", "future")
		}
		_, e = c.tx.Exec(c.ctx, "UPDATE work_plan_jobs SET status='pending',next_try=$2 WHERE id=$1", jobID, j.At)
		return e
	}
	var from time.Time
	var until *time.Time
	var version int64
	var template M
	cal := p.Calendar
	e = c.tx.QueryRow(c.ctx, `SELECT version,effective_from,effective_to,local_time,day_no,template
	 FROM work_plan_rules WHERE plan_id=$1 AND effective_from<=$2 AND (effective_to IS NULL OR effective_to>$2)
	 AND enabled AND template IS NOT NULL ORDER BY effective_from DESC LIMIT 1`, p.ID, j.At).
		Scan(&version, &from, &until, &cal.Clock, &cal.Day, &template)
	if errors.Is(e, pgx.ErrNoRows) {
		return j.finish(c, "ignored", "unmapped")
	}
	if e != nil {
		return e
	}
	period, e := cal.period(*j.At)
	if e != nil {
		return e
	}
	if j.Source == "timer" && (period.Skipped || !period.UTC.Equal(*j.At) || j.Key != period.Key || j.Version != version) {
		return j.finish(c, "ignored", "unmapped")
	}
	j.Key, j.Version = period.Key, version
	if outcome := planWindow(*j.At, from, p.Active, until, period.End, c.now); outcome != "due" {
		return j.finish(c, "ignored", outcome)
	}
	if e = p.qualified(c); e != nil {
		if problem := knownProblem(e); problem != nil && problem.status == 404 {
			return j.finish(c, "ignored", "account_lost")
		}
		return e
	}
	if _, _, e = planLockPeriod(c, p, period); e != nil {
		return e
	}
	deadline := minPlanTime(period.End, j.At.Add(planDelay))
	if j.Source == "external" {
		deadline = minPlanTime(deadline, j.PermissionEnd)
	}
	if !c.now.Before(deadline) {
		return j.finish(c, "ignored", "missed")
	}
	if p.Goal == "agent" {
		wait, err := j.previousLaunch(c, p, deadline)
		if err != nil || wait {
			return err
		}
	}
	var occupied bool
	e = c.tx.QueryRow(c.ctx, `SELECT EXISTS(SELECT 1 FROM work_plan_occurrences WHERE plan_id=$1 AND period_key=$2 AND manual_id IS NULL)`, p.ID, j.Key).Scan(&occupied)
	if e != nil {
		return e
	}
	if !occupied {
		o := planOccurrence{Key: j.Key, Source: j.Source, Version: j.Version, Template: template, Deadline: deadline}
		e = pgx.BeginFunc(c.ctx, c.tx, func(tx pgx.Tx) error {
			child := *c
			child.tx = tx
			err := o.create(&child, p)
			c.now = child.now
			return err
		})
		if e != nil {
			if problem := knownProblem(e); problem != nil {
				switch {
				case problem.reason == "period_closed":
					return j.finish(c, "ignored", "missed")
				case problem.status == 403 || problem.status == 404 || problem.status == 422:
					return j.finish(c, "needs_check", "target_unavailable")
				}
			}
			return e
		}
	}
	if j.Source == "external" {
		_, e = c.tx.Exec(c.ctx, "UPDATE work_plan_bindings SET high_version=$2,high_digest=$3 WHERE id=$1", j.Binding, j.SourceVersion, j.Digest)
		if e != nil {
			return e
		}
	}
	_, e = c.tx.Exec(c.ctx, "UPDATE work_plans SET last_adjudicated=GREATEST(last_adjudicated,$2) WHERE id=$1", p.ID, j.At)
	if e != nil {
		return e
	}
	return j.finish(c, "committed", "")
}

func (j *planJob) previousLaunch(c *command, p *workPlan, deadline time.Time) (bool, error) {
	var occurrence, status string
	var until time.Time
	var observed bool
	e := c.tx.QueryRow(c.ctx, `SELECT o.id::text,o.status,o.launch_deadline,
		EXISTS(SELECT 1 FROM runs r WHERE r.user_id=$3 AND r.idempotency_key_hash=o.launch_key_hash)
		FROM work_plan_occurrences o WHERE o.plan_id=$1 AND o.period_key=$2 AND o.manual_id IS NULL
		AND o.status IN ('pending','missed') AND o.run_id IS NULL AND o.item_id IS NULL FOR UPDATE OF o`, p.ID, j.Key, p.Owner).
		Scan(&occurrence, &status, &until, &observed)
	if errors.Is(e, pgx.ErrNoRows) {
		return false, nil
	}
	if e != nil {
		return false, e
	}
	if e = c.resample(); e != nil {
		return false, e
	}
	if !c.now.Before(deadline) {
		return true, j.finish(c, "ignored", "missed")
	}
	if observed {
		_, e = c.tx.Exec(c.ctx, `UPDATE work_plan_occurrences SET status='needs_check',resolved_at=NULL,claim_id=NULL,next_attempt_at=NULL WHERE id=$1`, occurrence)
		if e != nil {
			return false, e
		}
		return true, j.finish(c, "needs_check", "identity_conflict")
	}
	if status == "pending" && c.now.Before(until) {
		_, e = c.tx.Exec(c.ctx, `UPDATE work_plan_jobs SET status='pending',next_try=LEAST($2::timestamptz,$3::timestamptz,clock_timestamp()+interval '5 seconds') WHERE id=$1`, j.ID, until, deadline)
		return true, e
	}
	_, e = c.tx.Exec(c.ctx, `WITH released AS (
		DELETE FROM work_plan_occurrences WHERE id=$1 AND run_id IS NULL AND manual_id IS NULL AND status IN ('pending','missed')
		RETURNING plan_id,period_key
	) UPDATE work_plan_jobs j SET status='ignored',reason='missed' FROM released r
	  WHERE j.plan_id=r.plan_id AND j.period_key=r.period_key AND j.source='timer' AND j.status='committed'`, occurrence)
	return false, e
}

func planTick(c *command) error {
	if c.mode != "on" || c.feature("plans") != "on" || c.cfg != nil && c.cfg.WorkItemsMode != "on" {
		return nil
	}
	rows, e := c.tx.Query(c.ctx, `SELECT p.id::text FROM work_plans p JOIN (
		SELECT plan_id,min(due) AS first_due FROM (
			(SELECT id AS plan_id,next_at AS due FROM work_plans WHERE enabled AND next_at<=$1 ORDER BY next_at,id LIMIT 32)
			UNION ALL
			(SELECT plan_id,due_at FROM work_plan_jobs WHERE processed_at IS NULL AND next_try<=$1 ORDER BY next_try,due_at,id LIMIT 64)
		) z GROUP BY plan_id
	 ) q ON p.id=q.plan_id ORDER BY q.first_due,p.id LIMIT 16 FOR UPDATE OF p SKIP LOCKED`, c.now)
	if e != nil {
		return e
	}
	ids, e := pgx.CollectRows(rows, pgx.RowTo[string])
	if e != nil {
		return e
	}
	for _, pid := range ids {
		if e = planSchedule(c, pid); e != nil {
			return e
		}
		rows, e = c.tx.Query(c.ctx, "SELECT id::text FROM work_plan_jobs WHERE plan_id=$1 AND processed_at IS NULL AND next_try<=$2 ORDER BY created_at,id LIMIT 4", pid, c.now)
		if e != nil {
			return e
		}
		jobs, e := pgx.CollectRows(rows, pgx.RowTo[string])
		if e != nil {
			return e
		}
		for _, job := range jobs {
			e = pgx.BeginFunc(c.ctx, c.tx, func(tx pgx.Tx) error {
				child := *c
				child.tx = tx
				return planProcess(&child, job)
			})
			if e != nil {
				if errors.Is(e, context.Canceled) || errors.Is(e, context.DeadlineExceeded) {
					return e
				}
				_, e = c.tx.Exec(c.ctx, `UPDATE work_plan_jobs SET next_try=clock_timestamp()+interval '15 seconds',reason='retry'
				 WHERE id=$1 AND processed_at IS NULL`, job)
				if e != nil {
					return e
				}
			}
		}
	}
	return nil
}
