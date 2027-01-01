package collaboration

import (
	"errors"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
)

func (a *governanceSession) rosterReporting(action string, input M) (M, error) {
	signed := input
	if action == "roster-report" {
		if !exact(input, "statement", "approvals", "snapshot") || obj(input, "snapshot") == nil {
			return nil, fail(400, "invalid_input")
		}
		signed = M{"statement": input["statement"], "approvals": input["approvals"]}
	}
	approval, e := a.approval(signed, action)
	if e != nil {
		return nil, e
	}
	scope := approval.scope
	rid := str(scope, "roster_id")
	if !isID(rid) || num(scope, "revision") < 1 {
		return nil, fail(400, "invalid_input")
	}
	enabled, hasFlag := scope["enabled"].(bool)
	if action == "roster-approval" && (!hasFlag || !exact(scope, "roster_id", "revision", "enabled")) {
		return nil, fail(400, "invalid_input")
	}
	if action == "roster-report" || enabled {
		if a.cfg.ValidateCollaboration() != nil || a.cfg.WorkItemsMode != "on" || a.cfg.WorkExtension("rosters") != "on" || a.mode != "on" || a.feature("rosters") != "on" {
			return nil, fail(403, "unavailable")
		}
	}
	var version int64
	var approved bool
	e = a.tx.QueryRow(a.ctx, `SELECT revision,stats_approved_at IS NOT NULL FROM public.work_rosters
 WHERE id=$1 AND closed_at IS NULL FOR UPDATE`, rid).Scan(&version, &approved)
	if errors.Is(e, pgx.ErrNoRows) {
		return nil, fail(404, "unavailable")
	}
	if e != nil {
		return nil, e
	}
	if version != num(scope, "revision") {
		return nil, fail(409, "stale_revision")
	}
	if e = a.resample(); e != nil {
		return nil, e
	}
	if !governanceWindow(approval.statement, a.now) {
		return nil, fail(403, "evidence_rejected")
	}
	if action == "roster-approval" {
		if approved == enabled {
			return nil, fail(409, "stale_revision")
		}
		var at *time.Time
		outcome := "disabled"
		if enabled {
			at = &a.now
			outcome = "enabled"
		}
		e = a.tx.QueryRow(a.ctx, `UPDATE public.work_rosters SET stats_approved_at=$1,revision=revision+1
   WHERE id=$2 RETURNING revision`, at, rid).Scan(&version)
		if e != nil {
			return nil, e
		}
		return M{"outcome": outcome, "revision": "R" + strconv.FormatInt(version, 10)}, nil
	}
	if !approved {
		return nil, fail(404, "unavailable")
	}
	raw := obj(input, "snapshot")
	month, err := time.Parse("2006-01", str(scope, "month"))
	if err != nil || !exact(scope, "roster_id", "revision", "month", "snapshot_sha256") ||
		str(scope, "snapshot_sha256") != governanceSHA(canonical(raw)) {
		return nil, fail(403, "evidence_rejected")
	}
	snapshot := make(map[string]bool, len(raw))
	for mid, v := range raw {
		b, ok := v.(bool)
		if !isID(mid) || !ok {
			return nil, fail(400, "invalid_input")
		}
		snapshot[mid] = b
	}
	if _, e = publishRosterMonth(a.command, rid, month, snapshot); e != nil {
		return nil, e
	}
	if e = a.resample(); e != nil {
		return nil, e
	}
	if !governanceWindow(approval.statement, a.now) || !month.Equal(planReportMonth(a.now)) {
		return nil, fail(403, "evidence_rejected")
	}
	return M{"outcome": "sealed", "month": month.Format("2006-01")}, nil
}
