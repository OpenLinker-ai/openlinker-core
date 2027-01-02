package collaboration

import (
	"slices"

	"github.com/jackc/pgx/v5"
)

func (a *governanceSession) fenceNextRecovery() error {
	version := a.catalog.version
	if version < 119 {
		return nil
	}
	for _, stmt := range []string{
		"UPDATE public.work_next_policies SET mode='finishing' WHERE mode='on'",
		"UPDATE public.work_next_control SET all_users=false,synthetic=false WHERE singleton AND (all_users OR synthetic)",
		"UPDATE public.work_next_members SET enabled=false WHERE enabled",
		"UPDATE public.work_next_operations SET state='closed_unused',reason='restored' WHERE state='open'",
		"DELETE FROM public.work_next_previews",
	} {
		if _, err := a.tx.Exec(a.ctx, stmt); err != nil {
			return err
		}
	}
	if version >= 121 {
		if _, err := a.tx.Exec(a.ctx, "DELETE FROM public.interaction_receipts WHERE retain_until<=$1", a.now); err != nil {
			return err
		}
		if _, err := a.tx.Exec(a.ctx, `UPDATE public.interaction_requests i
		    SET status=CASE WHEN i.status='answered' THEN 'ineffective' WHEN i.status='pending' THEN 'aborted' ELSE i.status END,
		      closed_reason='authority_changed' FROM public.work_mode w
		    WHERE w.singleton AND (i.status IN ('pending','answered') OR
		     (i.status IN ('execution_unknown','delivered','started') AND i.closed_reason IS NULL))
		     AND (i.body->>'_control_epoch') IS DISTINCT FROM w.control_epoch::text`); err != nil {
			return err
		}
	}
	if version >= 122 {
		if _, err := a.tx.Exec(a.ctx, "DELETE FROM public.work_desk_page_sessions"); err != nil {
			return err
		}
	}
	if version >= 125 {
		if err := nextCheckRestore(a.ctx, a.tx); err != nil {
			return fail(409, "reconciliation_failed")
		}
		if _, err := a.tx.Exec(a.ctx, "UPDATE public.work_target_contacts SET remind_at=NULL WHERE remind_at IS NOT NULL"); err != nil {
			return err
		}
	}
	if version >= 127 {
		if err := nextProofRestore(a.ctx, a.tx); err != nil {
			return fail(409, "reconciliation_failed")
		}
	}
	if version >= 128 {
		if err := a.fenceSnapshots(); err != nil {
			return err
		}
	}
	if version >= 129 {
		if _, err := a.tx.Exec(a.ctx, "UPDATE public.runtime_native_bindings SET enabled=false WHERE enabled"); err != nil {
			return err
		}
	}
	if version >= 134 {
		for _, stmt := range []string{
			"UPDATE public.runtime_delegation_policy SET mode='finishing' WHERE mode='on'",
			"UPDATE public.runtime_delegation_pilots SET enabled=false WHERE enabled",
			"UPDATE public.runtime_delegation_targets SET readonly_verified=false WHERE readonly_verified",
		} {
			if _, err := a.tx.Exec(a.ctx, stmt); err != nil {
				return err
			}
		}
	}
	if version >= 135 {
		if _, err := a.tx.Exec(a.ctx, "DELETE FROM public.runtime_delegation_waiters"); err != nil {
			return err
		}
	}
	return nil
}

func (a *governanceSession) fenceSnapshots() error {
	if _, err := a.tx.Exec(a.ctx, "DELETE FROM public.work_share_previews"); err != nil {
		return err
	}
	if _, err := a.tx.Exec(a.ctx, `UPDATE public.work_share_invitations SET state=CASE WHEN expires_at<=$1 THEN 'expired' ELSE 'closed' END,
	   closed_at=$1,revision=revision+1,code_digest=NULL WHERE state IN ('issued','pending')`, a.now); err != nil {
		return err
	}
	_, err := a.tx.Exec(a.ctx, `UPDATE public.work_share_snapshots s
	   SET revision=revision+1,closed_at=$1,end_reason=CASE WHEN expires_at<=$1 THEN 'expired' ELSE 'lost' END,body=NULL,body_bytes=0
	   WHERE s.closed_at IS NULL AND (s.expires_at<=$1
	    OR EXISTS(SELECT FROM public.work_source_declarations d JOIN public.work_source_rights r USING(source_ref)
	      WHERE d.id=s.declaration_id AND (d.expires_at<=$1 OR r.expires_at<=$1 OR d.revoked_at IS NOT NULL
	        OR r.revoked_at IS NOT NULL OR r.changed_at IS NOT NULL))
	    OR EXISTS(SELECT FROM public.work_accounts a WHERE
	      (a.user_id=s.author_id AND (a.epoch<>s.author_epoch OR NOT a.eligible OR a.erased))
	      OR (a.user_id=s.recipient_id AND (a.epoch<>s.recipient_epoch OR NOT a.eligible OR a.erased))))`, a.now)
	return err
}

func (a *governanceSession) recoveredRecordDigest() (string, error) {
	tables := []string{"users", "work_mode", "work_accounts", "work_operations", "work_offers", "work_terms", "work_decisions",
		"work_stops", "work_launches", "work_file_erasure", "work_file_chunks", "work_deletion_jobs", "interaction_requests"}
	for _, name := range a.catalog.tables {
		switch name {
		case "work_proof_losses", "work_proof_sources":
			continue
		}
		tables = append(tables, name)
	}
	slices.Sort(tables)
	for i, name := range tables {
		tables[i] = pgx.Identifier{"public", name}.Sanitize()
	}
	return a.checkDigest(M{"retained": a.incarnation, "catalog": a.catalog.digest}, tables)
}

func (a *governanceSession) reconcileNextEvidence() error {
	if str(obj(a.anchor, "source"), "state") != "matched" {
		return nil
	}
	bad := fail(409, "reconciliation_failed")
	expected := str(a.anchor, "retained_sha256")
	if !governanceHash(expected) || len(str(a.anchor, "reviewer")) != 43 {
		return bad
	}
	found, err := a.recoveredRecordDigest()
	if err != nil || found != expected {
		return bad
	}
	if digest, ok := a.anchor["withdrawal_sha256"]; ok {
		record, err := a.store.read("restore-withdrawal-" + str(a.anchor, "case_ref") + ".json")
		if err != nil || governanceSHA(canonical(record)) != digest {
			return bad
		}
	}
	if a.catalog.version >= 127 {
		if err = nextProofRecoveryCheck(a.ctx, a.tx, a.now); err != nil {
			return bad
		}
	}
	return nil
}
