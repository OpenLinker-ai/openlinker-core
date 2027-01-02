package collaboration

import (
	"strconv"
	"strings"
	"time"
)

func governanceChecks(values M, positive bool, names ...string) bool {
	if !exact(values, names...) {
		return false
	}
	for _, name := range names {
		if positive && values[name] != true || !positive && num(values, name) != 0 {
			return false
		}
	}
	return true
}

func governanceLSN(value string) (uint64, bool) {
	hi, lo, ok := strings.Cut(value, "/")
	if !ok || len(hi) > 8 || len(lo) > 8 || strings.ToUpper(value) != value {
		return 0, false
	}
	h, e1 := strconv.ParseUint(hi, 16, 32)
	l, e2 := strconv.ParseUint(lo, 16, 32)
	return h<<32 | l, e1 == nil && e2 == nil && (h > 0 || l > 0)
}

func (a *governanceSession) restore(action string, input M) (M, error) {
	if action == "restore-isolate" {
		return a.isolate()
	}
	if a.mode != "blocked" || a.verified || a.sources || a.p1Sources || a.notices || len(a.extensions) != 0 ||
		num(a.anchor, "mode_epoch") != a.modeEpoch {
		return nil, fail(403, "unverified")
	}
	phase := str(a.anchor, "phase")
	if action == "restore-begin" {
		if phase != "isolated" {
			return nil, fail(403, "old_generation")
		}
		return a.beginRecovery(input)
	}
	if phase != "cleaned" {
		return nil, fail(403, "unverified")
	}
	if action == "restore-proof-sync" {
		if err := a.validateSource(nil); err != nil {
			return nil, err
		}
		if a.catalog.version < 127 {
			return nil, fail(503, "incomplete_inventory")
		}
		var need bool
		if err := a.tx.QueryRow(a.ctx, `SELECT EXISTS (SELECT FROM public.work_proof_sources s
		 JOIN public.work_proof_dependencies d USING(scope_id) WHERE s.external)`).Scan(&need); err != nil {
			return nil, err
		}
		if need && a.cfg.WorkCheckRegistry == "" {
			return nil, fail(403, "evidence_unavailable")
		}
		return M{"mode": a.mode, "verified": false, "incarnation": a.incarnation, "mode_epoch": a.modeEpoch}, nil
	}
	if action == "restore-check" {
		return a.reconcile()
	}
	return a.finishRecovery(input)
}

func (a *governanceSession) isolate() (M, error) {
	source := a.candidateSource()
	if _, err := a.tx.Exec(a.ctx, `UPDATE public.work_operations SET state='closed_unused',reason='restored' WHERE state='open'`); err != nil {
		return nil, err
	}
	if _, err := a.tx.Exec(a.ctx, `UPDATE public.work_mode SET mode='blocked',verified=false,
	  sources_enabled=false,p1_sources_enabled=false,notices_enabled=false,extensions='{}' WHERE singleton`); err != nil {
		return nil, err
	}
	if err := a.loadMode("", true); err != nil {
		return nil, err
	}
	ref := id()
	anchor := M{"phase": "isolated", "isolation_ref": ref, "incarnation": num(a.anchor, "incarnation"),
		"timeline": num(a.anchor, "timeline"), "mode_epoch": a.modeEpoch, "at": a.now}
	anchor["source"] = a.isolateSource(source)
	if err := a.saveAnchor(anchor); err != nil {
		return nil, err
	}
	return M{"mode": a.mode, "verified": false, "mode_epoch": a.modeEpoch, "incarnation": a.incarnation, "isolation_ref": ref, "isolated_at": a.now, "source_state": str(obj(anchor, "source"), "state")}, nil
}

func (a *governanceSession) afterPhase(p governanceApproval) bool {
	approved, err := time.Parse(time.RFC3339Nano, str(p.statement, "issued_at"))
	changed, e := time.Parse(time.RFC3339Nano, str(a.anchor, "at"))
	return err == nil && e == nil && !approved.Before(changed)
}

func (a *governanceSession) continuity(scope M) error {
	bad := fail(403, "evidence_rejected")
	cols := []string{"isolation_ref", "next_incarnation", "system_identifier", "source_timeline", "candidate_timeline",
		"isolated", "consumers_stopped", "routes_closed", "single_writer", "clock_checked", "continuous", "coverage",
		"last_commit_lsn", "replayed_lsn", "continuity_sha256", "objects_sha256", "deletions_sha256"}
	if !isID(str(scope, "isolation_ref")) || str(scope, "isolation_ref") != str(a.anchor, "isolation_ref") ||
		num(scope, "next_incarnation") != a.incarnation+1 || num(scope, "next_incarnation") > maxInteger ||
		num(scope, "source_timeline") != num(a.anchor, "timeline") || num(scope, "candidate_timeline") < num(scope, "source_timeline") ||
		str(scope, "system_identifier") != a.store.system {
		return bad
	}
	for _, key := range []string{"isolated", "consumers_stopped", "routes_closed", "single_writer", "clock_checked", "continuous"} {
		if scope[key] != true {
			return bad
		}
	}
	for _, key := range []string{"continuity_sha256", "objects_sha256", "deletions_sha256"} {
		if !governanceHash(str(scope, key)) {
			return bad
		}
	}
	replayed, ok := governanceLSN(str(scope, "replayed_lsn"))
	if !ok {
		return bad
	}
	switch str(scope, "coverage") {
	case "archive":
		last, ok := governanceLSN(str(scope, "last_commit_lsn"))
		if !ok || last > replayed {
			return bad
		}
	case "synchronous":
		cols = append(cols, "synchronous_replica_sha256", "commit_log_sha256")
		if scope["last_commit_lsn"] != nil || !governanceHash(str(scope, "synchronous_replica_sha256")) || !governanceHash(str(scope, "commit_log_sha256")) {
			return bad
		}
	default:
		return bad
	}
	if str(obj(a.anchor, "source"), "state") == "matched" {
		cols = append(cols, "checkpoint_sha256")
		if _, ok := scope["withdrawal_sha256"]; ok {
			cols = append(cols, "withdrawal_sha256")
		}
	}
	if !exact(scope, cols...) {
		return bad
	}
	var system, position string
	var timeline int64
	if err := a.tx.QueryRow(a.ctx, `SELECT system_identifier::text,timeline_id,pg_current_wal_lsn()::text
	 FROM pg_catalog.pg_control_system() CROSS JOIN pg_catalog.pg_control_checkpoint() WHERE NOT pg_is_in_recovery()`).Scan(&system, &timeline, &position); err != nil {
		return err
	}
	current, ok := governanceLSN(position)
	if !ok || current < replayed || system != a.store.system || timeline != num(scope, "candidate_timeline") {
		return bad
	}
	return a.validateSource(scope)
}

func (a *governanceSession) beginRecovery(input M) (M, error) {
	p, err := a.approval(input, "restore-begin")
	if err != nil {
		return nil, err
	}
	if !a.afterPhase(p) {
		return nil, fail(403, "evidence_rejected")
	}
	if err = a.continuity(p.scope); err != nil {
		return nil, err
	}
	if a.catalog.version >= 119 {
		if err = a.retireRestoredInstances(p); err != nil {
			return nil, err
		}
	} else if _, provided := p.scope["withdrawal_sha256"]; provided {
		return nil, fail(403, "evidence_rejected")
	}
	tag, err := a.tx.Exec(a.ctx, `UPDATE public.work_mode SET incarnation=incarnation+1 WHERE singleton AND NOT verified AND mode='blocked' AND incarnation=$1`, a.incarnation)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != 1 {
		return nil, fail(409, "old_generation")
	}
	if err = a.governanceModeChanged(); err != nil {
		return nil, err
	}
	if err = a.fenceNextRecovery(); err != nil {
		return nil, err
	}
	if err = a.sealRecoveredFlows(); err != nil {
		return nil, err
	}
	if installed, err := planStorage(a.command); err != nil {
		return nil, err
	} else if installed {
		if err = a.closePlanSources("", ""); err != nil {
			return nil, err
		}
	}
	if err = a.cleanRestoredItems(); err != nil {
		return nil, err
	}
	if err = a.cleanRestoredFiles(); err != nil {
		return nil, err
	}
	if err = a.resample(); err != nil {
		return nil, err
	}
	if !governanceWindow(p.statement, a.now) {
		return nil, fail(403, "evidence_rejected")
	}
	anchor := M{"incarnation": a.incarnation, "timeline": num(p.scope, "candidate_timeline"), "phase": "cleaned", "case_ref": p.caseRef,
		"begin_sha256": p.digest, "at": a.now, "mode_epoch": a.modeEpoch}
	anchor["source"] = a.anchor["source"]
	anchor["reviewer"] = p.reviewer
	if h, ok := p.scope["withdrawal_sha256"]; ok {
		anchor["withdrawal_sha256"] = h
	}
	if str(obj(anchor, "source"), "state") == "matched" {
		digest, err := a.recoveredRecordDigest()
		if err != nil {
			return nil, err
		}
		anchor["retained_sha256"] = digest
	}
	if err = a.recordRecovery("restore-begin", input, anchor); err != nil {
		return nil, err
	}
	return M{"mode": a.mode, "verified": false, "mode_epoch": a.modeEpoch, "incarnation": a.incarnation, "cleaned_at": a.now, "begin_sha256": p.digest}, nil
}

func (a *governanceSession) recordRecovery(action string, input, anchor M) error {
	if _, err := a.tx.Exec(a.ctx, "SET CONSTRAINTS ALL IMMEDIATE"); err != nil {
		return err
	}
	if err := a.store.record(governanceRecordName(action, a.incarnation), input); err != nil {
		return err
	}
	anchor[action] = a.digest("admin-record-v1", input)
	return a.saveAnchor(anchor)
}

func (a *governanceSession) finishRecovery(input M) (M, error) {
	p, err := a.approval(input, "restore-finish")
	if err != nil {
		return nil, err
	}
	scope := p.scope
	if !a.afterPhase(p) || p.caseRef != str(a.anchor, "case_ref") ||
		!exact(scope, "begin_sha256", "check_sha256", "evidence_sha256", "denied", "allowed", "differences") ||
		str(scope, "begin_sha256") != str(a.anchor, "begin_sha256") || !governanceHash(str(scope, "evidence_sha256")) ||
		!governanceChecks(obj(scope, "denied"), true, "revoked_term", "old_offer", "erased_body", "old_ticket", "invalid_source", "expired_file", "stale_execution", "old_consumer") ||
		!governanceChecks(obj(scope, "allowed"), true, "current_term", "prior_acceptance", "authorized_read", "precise_end", "cleanup_receipt") ||
		!governanceChecks(obj(scope, "differences"), false, "identity_access", "delivery_decisions", "deletion_storage", "execution_tickets") {
		return nil, fail(403, "evidence_rejected")
	}
	report, err := a.reconcile()
	if err != nil {
		return nil, err
	}
	if str(scope, "check_sha256") != str(report, "check_sha256") {
		return nil, fail(409, "reconciliation_failed")
	}
	if err = a.resample(); err != nil {
		return nil, err
	}
	if !governanceWindow(p.statement, a.now) {
		return nil, fail(403, "evidence_rejected")
	}
	tag, err := a.tx.Exec(a.ctx, `UPDATE public.work_mode SET verified=true,mode='drain'
	 WHERE singleton AND mode='blocked' AND NOT verified AND incarnation=$1 AND mode_epoch=$2`, a.incarnation, a.modeEpoch)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != 1 {
		return nil, fail(409, "old_generation")
	}
	if err = a.governanceModeChanged(); err != nil {
		return nil, err
	}
	a.anchor["phase"] = "released"
	a.anchor["at"] = a.now
	a.anchor["mode_epoch"] = a.modeEpoch
	if err = a.recordRecovery("restore-finish", input, a.anchor); err != nil {
		return nil, err
	}
	return M{"mode": a.mode, "verified": true, "incarnation": a.incarnation, "mode_epoch": a.modeEpoch}, nil
}
