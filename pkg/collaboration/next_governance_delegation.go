package collaboration

import (
	"crypto/hmac"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

const delegationAuditPrefix = "delegation-cleared-"

func (a *governanceSession) delegationAuthority(v delegationStopProof) error {
	file, err := a.store.read("delegation-stopped-" + v.caseRef + ".json")
	if err != nil || governanceSHA(canonical(file)) != str(obj(v.approved, "scope"), "receipt_sha256") {
		return fail(403, "evidence_rejected")
	}
	if err = a.resample(); err != nil {
		return err
	}
	if !governanceWindow(v.approved, a.now) || !governanceWindow(v.receipt, a.now) {
		return fail(403, "evidence_rejected")
	}
	return nil
}

func (a *governanceSession) nextDelegationStop(input M) (M, error) {
	denied := fail(403, "evidence_rejected")
	catalog, err := a.inventoryCatalog()
	if err != nil || catalog.version < 135 {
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
	names, err := fsGovernanceNames(a.store.root)
	if err != nil {
		return nil, fail(403, "evidence_unavailable")
	}
	used := map[string]bool{}
	for _, name := range names {
		if strings.HasPrefix(name, delegationAuditPrefix) {
			if _, err = a.delegationAudit(name, used); err != nil {
				return nil, fail(403, "evidence_unavailable")
			}
		}
	}
	v, err := a.delegationProof(input, used, false)
	if err != nil {
		return nil, err
	}
	if err = a.delegationAuthority(v); err != nil {
		return nil, err
	}
	if v.kind == "slot" {
		state := "failed"
		if v.status == "canceled" {
			state = "canceled"
		}
		tag, err := a.tx.Exec(a.ctx, `UPDATE public.runtime_delegation_slots SET state=$3,finished_at=clock_timestamp(),
        fence=fence+1,permit_until=NULL,needs_input=false WHERE work_ref=$1 AND child_run_id=$2
        AND finished_at IS NULL AND state IN ('unknown','stop_requested')`, v.work, v.child, state)
		if err != nil {
			return nil, err
		}
		if tag.RowsAffected() != 1 {
			return nil, denied
		}
	}
	var released time.Time
	err = a.tx.QueryRow(a.ctx, `UPDATE public.runtime_delegation_capacity SET active=false,released_at=clock_timestamp()
   WHERE work_ref=$1 AND child_run_id=$2 AND active AND released_at IS NULL
   AND consumed_units=cost_units AND returned_units=0 RETURNING released_at`, v.work, v.child).Scan(&released)
	if err != nil {
		return nil, err
	}
	if _, err = a.tx.Exec(a.ctx, "SET CONSTRAINTS ALL IMMEDIATE"); err != nil {
		return nil, err
	}
	if err = a.delegationAuthority(v); err != nil {
		return nil, err
	}
	record := M{"input": input, "incarnation": a.incarnation, "mode_epoch": a.modeEpoch, "at": a.now.Format(time.RFC3339Nano), "released_at": released.UTC().Format(time.RFC3339Nano)}
	err = a.store.record(delegationAuditPrefix+v.work+".json", M{"record": record, "binding": a.digest("next-admin-delegation-stop-v1", record)})
	if err != nil {
		return nil, err
	}
	return M{"outcome": "cleared", "incarnation": a.incarnation, "mode_epoch": a.modeEpoch}, nil
}

func (a *governanceSession) delegationAudit(name string, used map[string]bool) (string, error) {
	bad := fail(403, "evidence_unavailable")
	doc, err := a.store.read(name)
	record := obj(doc, "record")
	if err != nil || !exact(doc, "record", "binding") || !exact(record, "input", "incarnation", "mode_epoch", "at", "released_at") ||
		!hmac.Equal([]byte(str(doc, "binding")), []byte(a.digest("next-admin-delegation-stop-v1", record))) {
		return "", bad
	}
	old := *a
	c := *a.command
	old.command = &c
	c.incarnation, c.modeEpoch = num(record, "incarnation"), num(record, "mode_epoch")
	at, ok := delegationTimestamp(record, "at")
	released, valid := delegationTimestamp(record, "released_at")
	if !ok || !valid || at.After(a.now) || released.After(at) || c.incarnation > a.incarnation || c.modeEpoch > a.modeEpoch {
		return "", bad
	}
	c.now = at
	v, err := old.delegationProof(obj(record, "input"), used, true)
	if err != nil || name != delegationAuditPrefix+v.work+".json" || v.released == nil || !v.released.Equal(released) {
		return "", bad
	}
	return v.work, nil
}

func (a *governanceSession) verifyDelegationStops(catalog *nextInventoryCatalog, names []string) error {
	bad := fail(403, "evidence_unavailable")
	used, records := map[string]bool{}, map[string]bool{}
	for _, name := range names {
		if !strings.HasPrefix(name, delegationAuditPrefix) {
			continue
		}
		if catalog.version < 135 {
			return bad
		}
		work, err := a.delegationAudit(name, used)
		if err != nil {
			return bad
		}
		records[work] = true
	}
	if catalog.version < 135 {
		return nil
	}
	type releasedWork struct {
		work     string
		child    uuid.UUID
		single   bool
		reported bool
	}
	after := uuid.Nil
	for {
		rows, err := a.tx.Query(a.ctx, `SELECT c.work_ref::text,c.child_run_id,c.kind='single',coalesce(r.error_code='STOP_UNCONFIRMED',false)
    FROM public.runtime_delegation_capacity c JOIN public.runs r ON r.id=c.child_run_id
    WHERE c.work_ref>$1 AND c.kind IN ('slot','single') AND c.released_at IS NOT NULL
    ORDER BY c.work_ref LIMIT 256`, after)
		if err != nil {
			return err
		}
		items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (releasedWork, error) {
			var v releasedWork
			err := row.Scan(&v.work, &v.child, &v.single, &v.reported)
			return v, err
		})
		if err != nil {
			return err
		}
		ids := make([]uuid.UUID, len(items))
		for i, v := range items {
			ids[i] = v.child
		}
		states, err := runtime.WorkFlowChildStops(a.ctx, a.tx, ids)
		if err != nil {
			return err
		}
		scopes, err := runtime.SingleDelegationTerminals(a.ctx, a.tx, ids)
		if err != nil {
			return err
		}
		for _, v := range items {
			if _, ok := scopes[v.child]; ok != v.single {
				return bad
			}
			unresolved := v.reported || states[v.child] != "natural" && states[v.child] != "stopped"
			if unresolved != records[v.work] && !(unresolved && scopes[v.child] == runtime.OrdinarySingleDelegation) {
				return bad
			}
			delete(records, v.work)
			after = uuid.MustParse(v.work)
		}
		if len(items) < 256 {
			break
		}
	}
	if len(records) != 0 {
		return bad
	}
	return nil
}
