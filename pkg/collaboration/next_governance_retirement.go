package collaboration

import (
	"strings"
	"time"
)

func nextWithdrawalReceipts(proof M, used map[string]bool) bool {
	receipts := obj(proof, "receipts")
	if !exact(receipts, "api", "background", "internal", "console", "direct") {
		return false
	}
	for name := range receipts {
		ref := str(receipts, name)
		if !isID(ref) || used[ref] {
			return false
		}
		used[ref] = true
	}
	return true
}

func (a *governanceSession) existingWithdrawals(except string) (map[string]bool, error) {
	bad := fail(403, "evidence_unavailable")
	names, err := fsGovernanceNames(a.store.root)
	if err != nil {
		return nil, bad
	}
	used := map[string]bool{}
	for _, name := range names {
		switch {
		case strings.HasPrefix(name, "next-change-"):
			change, err := a.store.read(name)
			if err != nil {
				return nil, bad
			}
			if str(obj(change, "record"), "action") != "next-retire" {
				continue
			}
			record, err := a.store.read("withdrawal-" + strings.TrimPrefix(name, "next-change-"))
			if err != nil || !nextWithdrawalReceipts(record, used) {
				return nil, bad
			}
		case strings.HasPrefix(name, "restore-withdrawal-") && name != except:
			entry, err := a.store.read(name)
			if err != nil {
				return nil, bad
			}
			for _, item := range list(entry, "withdrawals") {
				receipt, ok := item.(M)
				if !ok || !nextWithdrawalReceipts(receipt, used) {
					return nil, bad
				}
			}
		}
	}
	return used, nil
}

func (a *governanceSession) checkWithdrawal(record M, p governanceApproval, used map[string]bool) error {
	bad := fail(403, "evidence_rejected")
	if !exact(record, "case_ref", "deployment", "incarnation", "instance_id", "heartbeat_at", "removed_at", "receipts") ||
		str(record, "deployment") != a.deployment || num(record, "incarnation") != a.incarnation || str(record, "case_ref") != p.caseRef ||
		!isID(str(record, "instance_id")) || !nextWithdrawalReceipts(record, used) {
		return bad
	}
	heartbeat, e := time.Parse(time.RFC3339Nano, str(record, "heartbeat_at"))
	removed, e2 := time.Parse(time.RFC3339Nano, str(record, "removed_at"))
	issued, e3 := time.Parse(time.RFC3339Nano, str(p.statement, "issued_at"))
	if e != nil || e2 != nil || e3 != nil || !strings.HasSuffix(str(record, "heartbeat_at"), "Z") || !strings.HasSuffix(str(record, "removed_at"), "Z") ||
		removed.Before(heartbeat) || removed.After(issued) || issued.Sub(removed) > time.Hour || removed.After(a.now) {
		return bad
	}
	var observed time.Time
	if err := a.tx.QueryRow(a.ctx, `SELECT heartbeat_at FROM public.work_next_instances
	 WHERE instance_id=$1 AND retired_at IS NULL FOR UPDATE`, str(record, "instance_id")).Scan(&observed); err != nil || !observed.Equal(heartbeat) {
		return fail(409, "old_generation")
	}
	return nil
}

func (a *governanceSession) nextRetirement(p governanceApproval, c *nextAdminChange) (M, error) {
	bad := fail(403, "evidence_rejected")
	s := p.scope
	c.withdrawal = str(s, "withdrawal_sha256")
	if !exact(s, "instance_id", "heartbeat_at", "removed_at", "withdrawal_sha256") || !governanceHash(c.withdrawal) {
		return nil, bad
	}
	record, err := a.store.read("withdrawal-" + p.caseRef + ".json")
	if err != nil || c.withdrawal != governanceSHA(canonical(record)) {
		return nil, bad
	}
	for _, field := range []string{"instance_id", "heartbeat_at", "removed_at"} {
		if str(s, field) != str(record, field) {
			return nil, bad
		}
	}
	used, err := a.existingWithdrawals("")
	if err != nil {
		return nil, err
	}
	if err = a.checkWithdrawal(record, p, used); err != nil {
		return nil, err
	}
	instance := str(s, "instance_id")
	tag, err := a.tx.Exec(a.ctx, `UPDATE public.work_next_instances SET retired_at=clock_timestamp()
	 WHERE instance_id=$1 AND retired_at IS NULL AND heartbeat_at=$2::text::timestamptz`, instance, str(s, "heartbeat_at"))
	if err != nil || tag.RowsAffected() != 1 {
		return nil, fail(409, "old_generation")
	}
	c.scope = a.digest("next-admin-instance-v1", instance)
	c.generation, c.from, c.to = 1, "serving", "retired"
	return M{"outcome": "retired"}, nil
}

func (a *governanceSession) retireRestoredInstances(p governanceApproval) error {
	bad := fail(403, "evidence_rejected")
	var count int64
	if err := a.tx.QueryRow(a.ctx, "SELECT count(*) FROM public.work_next_instances WHERE retired_at IS NULL").Scan(&count); err != nil {
		return err
	}
	digest, provided := p.scope["withdrawal_sha256"]
	if count == 0 {
		if provided {
			return bad
		}
		return nil
	}
	name := "restore-withdrawal-" + p.caseRef + ".json"
	entry, err := a.store.read(name)
	if err != nil || !provided || !governanceHash(str(p.scope, "withdrawal_sha256")) || digest != governanceSHA(canonical(entry)) ||
		!exact(entry, "deployment", "incarnation", "case_ref", "withdrawals") || str(entry, "case_ref") != p.caseRef ||
		str(entry, "deployment") != a.deployment || num(entry, "incarnation") != a.incarnation || int64(len(list(entry, "withdrawals"))) != count {
		return bad
	}
	used, err := a.existingWithdrawals(name)
	if err != nil {
		return err
	}
	instances := map[string]bool{}
	for _, item := range list(entry, "withdrawals") {
		record, ok := item.(M)
		if !ok || instances[str(record, "instance_id")] {
			return bad
		}
		if err = a.checkWithdrawal(record, p, used); err != nil {
			return err
		}
		instances[str(record, "instance_id")] = true
	}
	tag, err := a.tx.Exec(a.ctx, `UPDATE public.work_next_instances SET retired_at=clock_timestamp() WHERE retired_at IS NULL`)
	if err != nil || tag.RowsAffected() != count {
		return fail(409, "old_generation")
	}
	return nil
}
