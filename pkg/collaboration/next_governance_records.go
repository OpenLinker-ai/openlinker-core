package collaboration

import (
	"crypto/hmac"
	"strings"
)

type nextAdminChange struct {
	action, caseRef, feature                         string
	incarnation, modeEpoch, prior, generation        int64
	scope, from, to, reviewer, statement, withdrawal string
}

func (a *governanceSession) nextChangeRecord(c nextAdminChange) M {
	value := M{"case_digest": a.digest("next-admin-case-v1", c.caseRef),
		"action": c.action, "feature": c.feature, "incarnation": c.incarnation, "mode_epoch": c.modeEpoch,
		"scope_digest": c.scope, "from_generation": c.prior, "generation": c.generation, "previous": c.from,
		"current_value": c.to, "reviewer_digest": c.reviewer, "statement_sha256": c.statement, "withdrawal_sha256": c.withdrawal}
	return M{"record": value, "binding": a.digest("next-admin-change-v1", value)}
}

func (a *governanceSession) verifyNextRecords(catalog *nextInventoryCatalog) error {
	bad := fail(403, "evidence_unavailable")
	names, err := fsGovernanceNames(a.store.root)
	if err != nil {
		return bad
	}
	if err = a.verifyDelegationStops(catalog, names); err != nil {
		return err
	}
	needed := map[string]bool{}
	for _, name := range names {
		if strings.HasPrefix(name, "next-change-") {
			needed[name] = true
		}
	}
	if catalog.version < 119 {
		if len(needed) > 0 {
			return bad
		}
		return a.verifyCustody(catalog, names)
	}
	rows, err := a.tx.Query(a.ctx, `SELECT case_ref::text,deployment::text,incarnation,mode_epoch,action,coalesce(feature,''),
	 scope_digest,from_generation,generation,previous,current_value,reviewer_digest,statement_sha256,record_sha256
	 FROM public.work_next_admin_changes ORDER BY incarnation,changed_at,case_ref`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var c nextAdminChange
		var deployment, digest string
		if err = rows.Scan(&c.caseRef, &deployment, &c.incarnation, &c.modeEpoch, &c.action, &c.feature, &c.scope, &c.prior,
			&c.generation, &c.from, &c.to, &c.reviewer, &c.statement, &digest); err != nil {
			return err
		}
		name := "next-change-" + c.caseRef + ".json"
		if !needed[name] || deployment != a.deployment || c.incarnation > a.incarnation || c.modeEpoch > a.modeEpoch {
			return bad
		}
		if c.action == "next-retire" {
			proof, err := a.store.read("withdrawal-" + c.caseRef + ".json")
			if err != nil {
				return bad
			}
			c.withdrawal = governanceSHA(canonical(proof))
		}
		record, err := a.store.read(name)
		if err != nil || governanceSHA(canonical(record)) != digest || !hmac.Equal(canonical(a.nextChangeRecord(c)), canonical(record)) {
			return bad
		}
		delete(needed, name)
	}
	if rows.Err() != nil || len(needed) != 0 {
		return bad
	}
	return a.verifyCustody(catalog, names)
}

func (a *governanceSession) recordNextChange(c nextAdminChange) error {
	record := a.nextChangeRecord(c)
	if _, err := a.tx.Exec(a.ctx, `INSERT INTO public.work_next_admin_changes(case_ref,deployment,incarnation,mode_epoch,
	 action,feature,scope_digest,from_generation,generation,previous,current_value,reviewer_digest,statement_sha256,record_sha256)
	 VALUES($1,$2,$3,$4,$5,NULLIF($6,''),$7,$8,$9,$10,$11,$12,$13,$14)`,
		c.caseRef, a.deployment, c.incarnation, c.modeEpoch, c.action, c.feature, c.scope, c.prior, c.generation, c.from, c.to,
		c.reviewer, c.statement, governanceSHA(canonical(record))); err != nil {
		return fail(403, "evidence_rejected")
	}
	if _, err := a.tx.Exec(a.ctx, "SET CONSTRAINTS ALL IMMEDIATE"); err != nil {
		return err
	}
	return a.store.record("next-change-"+c.caseRef+".json", record)
}
