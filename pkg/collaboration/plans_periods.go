package collaboration

import (
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
)

func planPeriodRow(c *command, p *workPlan, period planPeriod, revision, manualCount int64) M {
	remaining := int64(planManualLimit) - manualCount
	if c.personalOnly || !planCurrent(c, p) || period.Start.After(c.now) || !period.End.After(c.now.Add(-planManualWindow)) || !period.End.After(p.Created) {
		remaining = 0
	}
	return M{"plan_id": p.ID, "period_key": period.Key, "starts_at": period.Start.UTC(), "ends_at": period.End.UTC(),
		"revision": fmt.Sprint("K", revision+p.Revision-1), "status": "open", "source": nil, "rule_version": nil, "chosen_at": nil,
		"item_id": nil, "run_id": nil, "sources": []string{}, "manuals": []M{}, "manual_count": manualCount, "manual_remaining": remaining}
}

func planPeriods(c *command) (M, error) {
	p, e := planLoad(c, str(c.target, "plan_id"), false)
	if e != nil {
		return nil, e
	}
	if e = planQueries(c, false); e != nil {
		return nil, e
	}
	full := false
	if p.Goal == "agent" {
		if e = planRunBudget(c, p.Owner, ""); e != nil {
			if problem := knownProblem(e); problem == nil || problem.status != 429 {
				return nil, e
			}
			full = true
		}
	}
	byKey := map[string]M{}
	current, e := p.Calendar.period(c.now)
	if e != nil {
		return nil, e
	}
	cutoff := c.now.Add(-planManualWindow)
	for current.End.After(cutoff) && current.End.After(p.Created) {
		if !p.Replaced || current.Start.Before(p.From) {
			byKey[current.Key] = planPeriodRow(c, p, current, 1, 0)
		}
		current, e = p.Calendar.advance(current.Key, -1)
		if e != nil {
			return nil, e
		}
	}
	rows, e := c.tx.Query(c.ctx, `SELECT period_key,starts_at,ends_at,revision,manual_count FROM work_plan_periods WHERE plan_id=$1 ORDER BY period_key DESC`, p.ID)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	for rows.Next() {
		var window planPeriod
		var revision, count int64
		if e = rows.Scan(&window.Key, &window.Start, &window.End, &revision, &count); e != nil {
			return nil, e
		}
		byKey[window.Key] = planPeriodRow(c, p, window, revision, count)
	}
	if e = rows.Err(); e != nil {
		return nil, e
	}
	jobs, e := c.tx.Query(c.ctx, `SELECT period_key,source,status,reason FROM work_plan_jobs
		WHERE plan_id=$1 AND period_key IS NOT NULL AND created_at>$2 ORDER BY processed_at NULLS LAST,id`, p.ID, cutoff)
	if e != nil {
		return nil, e
	}
	defer jobs.Close()
	for jobs.Next() {
		var key, source, status, reason string
		if e = jobs.Scan(&key, &source, &status, &reason); e != nil {
			return nil, e
		}
		row := byKey[key]
		if row == nil {
			continue
		}
		if status == "committed" {
			sources := row["sources"].([]string)
			if len(sources) == 0 || (len(sources) == 1 && sources[0] != source) {
				row["sources"] = append(sources, source)
			}
		}
		switch {
		case status == "needs_check":
			row["status"] = "needs_check"
		case row["status"] == "open" && reason == "skipped_time":
			row["status"] = "skipped_time"
		case row["status"] == "open" && reason == "missed":
			row["status"] = "missed"
		}
	}
	if e = jobs.Err(); e != nil {
		return nil, e
	}
	rows, e = c.tx.Query(c.ctx, `SELECT o.period_key,
		CASE WHEN o.status='pending' AND o.launch_deadline<=$4 THEN 'needs_check' ELSE o.status END,
		o.source,o.rule_version,o.manual_id::text,o.chosen_at,i.id::text,r.id::text
		FROM work_plan_occurrences o
		LEFT JOIN work_items i ON i.id=o.item_id AND i.owner_id=$2 AND i.cleared_at IS NULL AND i.frozen_at IS NULL
		 AND (i.body_until IS NULL OR i.body_until>clock_timestamp()) AND (i.state<>'draft' OR i.draft_until>clock_timestamp())
		 AND EXISTS(SELECT 1 FROM work_terms t WHERE t.item_id=i.id AND t.slot='O' AND t.user_id=$2 AND t.epoch=$3 AND t.ended_at IS NULL)
		LEFT JOIN runs r ON r.id=o.run_id AND r.user_id=$2
		WHERE o.plan_id=$1 ORDER BY o.manual_number NULLS FIRST`, p.ID, c.actor, c.epoch, c.now)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	for rows.Next() {
		var key, status, source string
		var ruleVersion int64
		var mid, iid, rid *string
		var chosen time.Time
		if e = rows.Scan(&key, &status, &source, &ruleVersion, &mid, &chosen, &iid, &rid); e != nil {
			return nil, e
		}
		row := byKey[key]
		if row == nil {
			continue
		}
		if mid != nil {
			row["manuals"] = append(row["manuals"].([]M), M{"manual_id": *mid, "created_at": chosen.UTC(),
				"status": status, "rule_version": ruleVersion, "item_id": iid, "run_id": rid})
			continue
		}
		if status == "pending" {
			status = "needs_check"
		}
		row["status"], row["source"], row["rule_version"], row["chosen_at"] = status, source, ruleVersion, chosen.UTC()
		row["item_id"], row["run_id"] = iid, rid
	}
	if e = rows.Err(); e != nil {
		return nil, e
	}
	result := make([]M, 0, len(byKey))
	for _, r := range byKey {
		if full {
			r["manual_remaining"] = int64(0)
		}
		result = append(result, r)
	}
	sort.Slice(result, func(i, j int) bool { return str(result[i], "period_key") > str(result[j], "period_key") })
	return c.page(result)
}

func planLockPeriod(c *command, p *workPlan, period planPeriod) (int64, int64, error) {
	_, e := c.tx.Exec(c.ctx, `INSERT INTO work_plan_periods(plan_id,period_key,starts_at,ends_at)
		VALUES ($1,$2,$3,$4) ON CONFLICT(plan_id,period_key) DO NOTHING`, p.ID, period.Key, period.Start, period.End)
	if e != nil {
		return 0, 0, e
	}
	var revision, count int64
	e = c.tx.QueryRow(c.ctx, `SELECT revision,manual_count FROM work_plan_periods WHERE plan_id=$1 AND period_key=$2
		AND starts_at=$3 AND ends_at=$4 FOR UPDATE`, p.ID, period.Key, period.Start, period.End).Scan(&revision, &count)
	if e != nil {
		return 0, 0, e
	}
	return revision + p.Revision - 1, count, c.resample()
}

func planManualResult(pid, key, mid string, number, revision int64) M {
	return M{"plan_id": pid, "period_key": key, "manual_id": mid, "manual_count": number, "revision": fmt.Sprint("K", revision)}
}

func planManual(c *command) (M, error) {
	p, e := planLoad(c, str(c.target, "plan_id"), true)
	if e != nil {
		return nil, e
	}
	if e = planShape(c, p); e != nil {
		return nil, e
	}
	key, mid := str(c.target, "period_key"), str(c.input, "manual_id")
	var original string
	var number, receipt int64
	e = c.tx.QueryRow(c.ctx, `SELECT COALESCE(reason,''),manual_number,manual_revision FROM work_plan_occurrences
		WHERE plan_id=$1 AND period_key=$2 AND manual_id=$3`, p.ID, key, mid).Scan(&original, &number, &receipt)
	if e == nil {
		if original != str(c.input, "reason") || number != num(c.input, "seen_count")+1 {
			return nil, fail(409, "manual_conflict")
		}
		return planManualResult(p.ID, key, mid, number, receipt), nil
	}
	if !errors.Is(e, pgx.ErrNoRows) {
		return nil, e
	}
	period, e := p.Calendar.key(key)
	if e != nil {
		return nil, fail(422, "invalid_period")
	}
	if period.Start.After(c.now) || !period.End.After(p.Created) || !period.End.After(c.now.Add(-planManualWindow)) {
		return nil, fail(409, "period_closed")
	}
	rev, seen, e := planLockPeriod(c, p, period)
	if e != nil {
		return nil, e
	}
	if e = p.qualified(c); e != nil {
		return nil, e
	}
	if !planCurrent(c, p) {
		return nil, fail(409, "plan_disabled")
	}
	if e = c.match("K", rev); e != nil {
		return nil, e
	}
	if num(c.input, "seen_count") != seen {
		return nil, fail(409, "stale_revision")
	}
	if seen >= planManualLimit {
		return nil, fail(409, "manual_quota")
	}
	o := planOccurrence{Key: key, Source: "manual", Version: p.Version, Template: p.Template, ManualID: mid, Number: seen + 1, Receipt: rev + 1, Reason: str(c.input, "reason")}
	o.Deadline = minPlanTime(period.End.Add(planManualWindow), c.now.Add(planDelay))
	if e = o.create(c, p); e != nil {
		return nil, e
	}
	return planManualResult(p.ID, key, mid, o.Number, o.Receipt), nil
}

func minPlanTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

type planOccurrence struct {
	Key, Source, ManualID, Reason string
	Version, Number, Receipt      int64
	Template                      M
	Deadline                      time.Time
}

func (o planOccurrence) create(c *command, p *workPlan) error {
	var itemID, manualNumber, manualRev, hash, fingerprint, launchDeadline, nextAttempt, resolved any
	status := "created"
	occurrenceID := id()
	if o.ManualID != "" {
		manualNumber, manualRev = o.Number, o.Receipt
	} else {
		if p.Goal == "agent" {
			if e := planRunEvidence(c, p.Owner); e != nil {
				return e
			}
		}
		var overlap bool
		e := c.tx.QueryRow(c.ctx, `SELECT EXISTS(
			SELECT 1 FROM work_plan_occurrences o
			LEFT JOIN work_items i ON i.id=o.item_id
			WHERE o.plan_id=$1 AND o.manual_id IS NULL AND o.period_key<$2 AND (o.resolved_at IS NULL OR o.resolved_at>clock_timestamp())
			 AND o.status IN ('pending','created','needs_check')
			 AND (o.item_id IS NULL OR i.closed_at IS NULL AND
			      (i.state<>'draft' OR i.frozen_at IS NOT NULL OR i.draft_until>clock_timestamp()))
		)`, p.ID, o.Key).Scan(&overlap)
		if e != nil {
			return e
		}
		if overlap {
			status, resolved = "skipped_overlap", c.now
		}
	}
	if status == "created" {
		switch p.Goal {
		case "draft":
			writer := *c
			writer.actor, writer.epoch, writer.kind = p.Owner, p.Epoch, "plan.draft"
			writer.itemID, writer.termID = "", ""
			writer.changed, writer.loaded = nil, nil
			writer.normalizing = false
			i, e := writer.newItem(o.Template)
			if e != nil {
				return e
			}
			itemID = i.ID
			if e = writer.finishChanges(); e != nil {
				return e
			}
			writer.kind, writer.itemID, writer.opRef = "item.create", i.ID, occurrenceID
			writer.input, writer.metadata = M{"create_id": occurrenceID, "draft": o.Template}, nil
			if e = writer.charge(); e != nil {
				return e
			}
		case "agent":
			if e := planAgentTarget(c, p.Owner, o.Template); e != nil {
				return e
			}
			if e := planAccountBudget(c, p.Owner); e != nil {
				return e
			}
			if e := planRunBudget(c, p.Owner, ""); e != nil {
				return e
			}
			if c.runtime == nil {
				return fail(503, "runtime_unavailable")
			}
			request := planRequest(occurrenceID, o.Template)
			ident, e := c.runtime.PrepareRunCreationIdentity(request, "api")
			if e != nil {
				return fail(422, "invalid_target")
			}
			hash, fingerprint = ident.IdempotencyKeyHash, ident.CreationFingerprint
			status, launchDeadline, nextAttempt = "pending", o.Deadline, c.now
		default:
			return fail(422, "invalid_target")
		}
	}
	if e := c.resample(); e != nil {
		return e
	}
	if !c.now.Before(o.Deadline) {
		return fail(409, "period_closed")
	}
	_, e := c.tx.Exec(c.ctx, `INSERT INTO work_plan_occurrences(id,plan_id,period_key,rule_version,source,manual_id,manual_number,manual_revision,
		reason,status,chosen_at,resolved_at,item_id,launch_deadline,launch_key_hash,launch_fingerprint,next_attempt_at)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)`,
		occurrenceID, p.ID, o.Key, o.Version, o.Source, planOptional(o.ManualID), manualNumber, manualRev, planOptional(o.Reason), status, c.now,
		resolved, itemID, launchDeadline, hash, fingerprint, nextAttempt)
	if e != nil {
		return e
	}
	_, e = c.tx.Exec(c.ctx, `UPDATE work_plan_periods SET revision=revision+1,manual_count=manual_count+$3 WHERE plan_id=$1 AND period_key=$2`, p.ID, o.Key, int64BoolPlan(o.ManualID != ""))
	return e
}

func int64BoolPlan(v bool) int64 {
	if v {
		return 1
	}
	return 0
}
