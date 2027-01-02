package collaboration

import (
	"crypto/hmac"
	"strings"
	"time"
)

type custodyScope struct {
	business, provider, authority string
	remote                        *string
}

func (a *governanceSession) custodyProof(input M) (governanceApproval, governanceApproval, error) {
	denied := fail(403, "evidence_rejected")
	p, err := a.approval(input, "next-custody")
	if err != nil || !exact(p.scope, "receipt_sha256") {
		return p, governanceApproval{}, denied
	}
	proof, err := a.store.read("custody-received-" + p.caseRef + ".json")
	if err != nil || governanceSHA(canonical(proof)) != str(p.scope, "receipt_sha256") {
		return p, governanceApproval{}, denied
	}
	receipt, err := a.approval(proof, "custody-received")
	if err != nil || receipt.caseRef != p.caseRef || !exact(receipt.scope, "business_key_sha256", "provider_sha256", "authority_sha256", "remote_sha256") {
		return p, receipt, denied
	}
	for _, key := range []string{"business_key_sha256", "provider_sha256", "authority_sha256", "remote_sha256"} {
		if key == "remote_sha256" && receipt.scope[key] == nil {
			continue
		}
		if !governanceHash(str(receipt.scope, key)) {
			return p, receipt, denied
		}
	}
	return p, receipt, nil
}

func (s custodyScope) matches(receipt M, registered bool) bool {
	if !governanceHash(s.business) || s.business != str(receipt, "business_key_sha256") || s.provider != str(receipt, "provider_sha256") || s.authority != str(receipt, "authority_sha256") {
		return false
	}
	if receipt["remote_sha256"] == nil {
		return registered || s.remote == nil
	}
	return s.remote != nil && *s.remote == str(receipt, "remote_sha256")
}

const custodyHashes = `encode(sha256(convert_to(business_key,'UTF8')),'hex'),
 encode(sha256(convert_to(provider_ref::text,'UTF8')),'hex'),
 encode(sha256(convert_to(authority_ref,'UTF8')),'hex'),
 encode(sha256(convert_to(remote_ref,'UTF8')),'hex')`

func (a *governanceSession) nextCustody(input M) (M, error) {
	catalog, err := a.inventoryCatalog()
	if err != nil || catalog.version < 126 {
		return nil, fail(503, "incomplete_inventory")
	}
	if err = catalog.lock(a.ctx, a.tx); err != nil {
		return nil, err
	}
	if err = a.verifyNextRecords(catalog); err != nil {
		return nil, err
	}
	if err = a.resample(); err != nil {
		return nil, err
	}
	p, receipt, err := a.custodyProof(input)
	if err != nil {
		return nil, err
	}
	denied := fail(403, "evidence_rejected")
	var business string
	var s custodyScope
	var detached bool
	err = a.tx.QueryRow(a.ctx, `SELECT business_key,`+custodyHashes+`,detached_at IS NOT NULL
 FROM public.work_regression_custody WHERE cleared_at IS NULL AND escalated_at IS NOT NULL AND receipt_ref IS NULL
  AND encode(sha256(convert_to(business_key,'UTF8')),'hex')=$1 FOR UPDATE`, str(receipt.scope, "business_key_sha256")).Scan(
		&business, &s.business, &s.provider, &s.authority, &s.remote, &detached)
	if err != nil || !s.matches(receipt.scope, false) {
		return nil, denied
	}
	if err = a.resample(); err != nil {
		return nil, err
	}
	if !governanceWindow(p.statement, a.now) || !governanceWindow(receipt.statement, a.now) {
		return nil, denied
	}
	outcome := "prepared"
	if detached {
		tag, err := a.tx.Exec(a.ctx, `UPDATE public.work_regression_custody SET receipt_ref=$1 WHERE business_key=$2
    AND receipt_ref IS NULL AND cleared_at IS NULL AND detached_at IS NOT NULL
    AND NOT EXISTS(SELECT FROM public.work_regression_custody WHERE receipt_ref=$1)`, p.caseRef, business)
		if err != nil || tag.RowsAffected() != 1 {
			return nil, denied
		}
		outcome = "received"
	} else {
		var pending bool
		if err = a.tx.QueryRow(a.ctx, `SELECT EXISTS(SELECT FROM public.work_regression_runs WHERE business_key=$1
    AND stop_requested_at IS NOT NULL AND cleared_at IS NULL)`, business).Scan(&pending); err != nil || !pending {
			return nil, denied
		}
	}
	record := M{"input": input, "incarnation": a.incarnation, "mode_epoch": a.modeEpoch, "at": a.now.UTC().Format(time.RFC3339Nano), "outcome": outcome}
	if _, err = a.tx.Exec(a.ctx, "SET CONSTRAINTS ALL IMMEDIATE"); err != nil {
		return nil, err
	}
	err = a.store.record("custody-"+outcome+"-approval-"+p.caseRef+".json", M{"record": record, "binding": a.digest("next-admin-custody-v1", record)})
	if err != nil {
		return nil, err
	}
	return M{"outcome": outcome, "incarnation": a.incarnation, "mode_epoch": a.modeEpoch}, nil
}

func (a *governanceSession) verifyCustody(catalog *nextInventoryCatalog, names []string) error {
	bad := fail(403, "evidence_unavailable")
	proofs := map[string]custodyScope{}
	if catalog.version >= 126 {
		rows, err := a.tx.Query(a.ctx, `SELECT receipt_ref,`+custodyHashes+`,detached_at IS NOT NULL FROM public.work_regression_custody WHERE receipt_ref IS NOT NULL`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var ref string
			var s custodyScope
			var detached bool
			if err = rows.Scan(&ref, &s.business, &s.provider, &s.authority, &s.remote, &detached); err != nil || !detached || !isID(ref) {
				return bad
			}
			if _, seen := proofs[ref]; seen {
				return bad
			}
			proofs[ref] = s
		}
		if err = rows.Err(); err != nil {
			return err
		}
	}
	for _, name := range names {
		if !strings.HasPrefix(name, "custody-received-approval-") && !strings.HasPrefix(name, "custody-prepared-approval-") {
			continue
		}
		if catalog.version < 126 {
			return bad
		}
		doc, err := a.store.read(name)
		record := obj(doc, "record")
		if err != nil || !exact(doc, "record", "binding") || !exact(record, "input", "incarnation", "mode_epoch", "at", "outcome") ||
			!hmac.Equal([]byte(str(doc, "binding")), []byte(a.digest("next-admin-custody-v1", record))) {
			return bad
		}
		copy := *a
		c := *a.command
		copy.command = &c
		c.incarnation, c.modeEpoch = num(record, "incarnation"), num(record, "mode_epoch")
		c.now, err = time.Parse(time.RFC3339Nano, str(record, "at"))
		if err != nil || c.now.After(a.now) || c.incarnation > a.incarnation || c.modeEpoch > a.modeEpoch {
			return bad
		}
		p, receipt, err := copy.custodyProof(obj(record, "input"))
		state := str(record, "outcome")
		if err != nil || name != "custody-"+state+"-approval-"+p.caseRef+".json" {
			return bad
		}
		if state == "received" {
			if !proofs[p.caseRef].matches(receipt.scope, true) {
				return bad
			}
			delete(proofs, p.caseRef)
		}
	}
	if len(proofs) != 0 {
		return bad
	}
	return nil
}
