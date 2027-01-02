package collaboration

import (
	"fmt"
	"time"
)

func (r *regressionRun) unknownOccurrence() string {
	return fmt.Sprintf("%s/%d", r.key, r.unknown.UnixMicro())
}

func (state *regressionLocked) persist(c *command, oldStatus string) error {
	r := state.run
	incident := r.cleared == nil && (r.status == "unknown" || r.status == "stop_requested" || r.status == "quarantined")
	if incident {
		if r.unknown == nil {
			at := c.now
			r.unknown = &at
			c.nextMetric("unknown_started", "regression", c.itemID, r.unknownOccurrence(), r.seq, c.now, time.Time{})
		}
		r.next = c.now.Add(regressionCadence(r.attempts))
		r.attempts++
		if !c.now.Before(r.unknown.Add(30*time.Minute)) && r.escalated == nil {
			r.escalated = &c.now
		}
		if !c.now.Before(r.unknown.Add(24*time.Hour)) && (r.reviewed == nil || !c.now.Before(r.reviewed.Add(24*time.Hour))) {
			r.reviewed = &c.now
		}
	} else {
		r.attempts = 0
		if r.unknown != nil {
			c.nextMetric("unknown_resolved", "regression", c.itemID, r.unknownOccurrence(), r.seq, c.now, time.Time{})
		}
		if r.cleared == nil {
			r.unknown, r.escalated, r.reviewed = nil, nil, nil
		}
	}
	if r.dependencies == nil {
		r.dependencies = []string{}
	}
	if e := c.resample(); e != nil {
		return e
	}
	if r.leased == nil || !c.now.Before(*r.leased) {
		return fail(409, "lease_expired")
	}
	tag, e := c.tx.Exec(c.ctx, `UPDATE work_regression_runs SET
 status=$2,reason=$3,remote_ref=$4,accepted_at=$5,started_at=$6,ended_at=$7,cost=$8,sealed_at=$9,cleared_at=$10,applicable=$11,
 proof_ref=$12,projection=$13,dependencies=$14,next_check_at=$15,unknown_at=$16,escalated_at=$17,reviewed_at=$18,attempts=$19,
 revision=revision+CASE WHEN status IS DISTINCT FROM $2 OR reason IS DISTINCT FROM $3 OR remote_ref IS DISTINCT FROM $4
 OR sealed_at IS DISTINCT FROM $9 OR cleared_at IS DISTINCT FROM $10 OR applicable IS DISTINCT FROM $11 THEN 1 ELSE 0 END,lease_until=NULL
 WHERE id=$1 AND lease_generation=$20 AND cleared_at IS NULL AND lease_until>clock_timestamp()`,
		r.id, r.status, r.reason, nullableID(r.remote), r.accepted, r.started, r.ended, r.cost, r.sealed, r.cleared, r.applicable, nullableID(r.proof), r.projection, r.dependencies, r.next, r.unknown, r.escalated, r.reviewed, r.attempts, r.lease)
	if e != nil {
		return e
	}
	if tag.RowsAffected() != 1 {
		return fail(409, "lease_expired")
	}
	tag, e = c.tx.Exec(c.ctx, `UPDATE work_regression_custody SET remote_ref=$2,next_check_at=$3,escalated_at=COALESCE(escalated_at,$4),cleared_at=$5
 WHERE business_key=$1 AND cleared_at IS NULL AND (remote_ref IS NULL OR remote_ref=$2)
 AND provider_ref=$6 AND authority_ref=$7`, r.key, nullableID(r.remote), r.next, r.escalated, r.cleared, r.provider, r.authority)
	if e != nil {
		return e
	}
	if tag.RowsAffected() != 1 {
		return fail(503, "custody_mismatch")
	}
	if oldStatus != r.status || r.cleared != nil {
		return checkBump(c, r.group)
	}
	return nil
}
