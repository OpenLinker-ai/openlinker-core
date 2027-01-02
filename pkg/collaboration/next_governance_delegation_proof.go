package collaboration

import (
	"crypto/hmac"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

type delegationStopProof struct {
	work, child, kind, status, caseRef string
	approved, receipt                  M
	released                           *time.Time
}

func delegationTimestamp(m M, key string) (time.Time, bool) {
	s := str(m, key)
	t, err := time.Parse(time.RFC3339Nano, s)
	return t, err == nil && strings.HasSuffix(s, "Z") && !t.IsZero()
}

func (a *governanceSession) delegationProof(input M, used map[string]bool, history bool) (delegationStopProof, error) {
	bad := fail(403, "evidence_rejected")
	var v delegationStopProof
	p, err := a.approval(input, "next-delegation-stop")
	if err != nil || !exact(p.scope, "receipt_sha256") || used[p.caseRef] {
		return v, bad
	}
	file, err := a.store.read("delegation-stopped-" + p.caseRef + ".json")
	if err != nil || governanceSHA(canonical(file)) != str(p.scope, "receipt_sha256") {
		return v, bad
	}
	receipt, err := a.approval(file, "delegation-stopped")
	if err != nil || p.caseRef != receipt.caseRef || p.reviewer == "" || !hmac.Equal([]byte(p.reviewer), []byte(receipt.reviewer)) {
		return v, bad
	}
	used[p.caseRef] = true
	s := receipt.scope
	if !exact(s, "work_ref", "parent_run_id", "parent_attempt_id", "child_run_id", "terminal_event_id", "observed_at", "state", "attempts") || str(s, "state") != "stopped" {
		return v, bad
	}
	for _, key := range []string{"work_ref", "parent_run_id", "parent_attempt_id", "child_run_id", "terminal_event_id"} {
		if !isID(str(s, key)) {
			return v, bad
		}
	}
	seen, ok := delegationTimestamp(s, "observed_at")
	signed, _ := delegationTimestamp(receipt.statement, "issued_at")
	approved, _ := delegationTimestamp(p.statement, "issued_at")
	if !ok || seen.After(signed) || signed.After(approved) || signed.Sub(seen) > time.Hour {
		return v, bad
	}
	v.work, v.child, v.caseRef = str(s, "work_ref"), str(s, "child_run_id"), p.caseRef
	v.approved, v.receipt = p.statement, receipt.statement
	if err = a.delegationStopBinding(&v, s, seen, history); err != nil {
		return v, err
	}
	if err = a.delegationAttempts(v.child, list(s, "attempts"), used, seen); err != nil {
		return v, err
	}
	return v, nil
}

func (a *governanceSession) delegationStopBinding(v *delegationStopProof, s M, seen time.Time, history bool) error {
	bad := fail(403, "evidence_rejected")
	var active, reported bool
	query := `SELECT c.kind,r.status,c.active,c.released_at,coalesce(r.error_code='STOP_UNCONFIRMED',false)
 FROM public.runtime_delegation_capacity c JOIN public.run_delegations d ON d.child_run_id=c.child_run_id AND d.parent_run_id=c.parent_run_id
 JOIN public.runs parent ON parent.id=c.parent_run_id AND parent.agent_id=d.caller_agent_id AND parent.user_id=c.actor_id
 JOIN public.run_attempts original ON original.id=c.parent_attempt_id AND original.run_id=parent.id AND original.agent_id=parent.agent_id
 JOIN public.runs r ON r.id=c.child_run_id AND r.user_id=c.actor_id
 WHERE c.work_ref=$1 AND c.deployment_id=$2 AND c.parent_run_id=$3 AND c.parent_attempt_id=$4 AND c.child_run_id=$5 AND r.terminal_event_id=$6
 AND c.consumed_units=c.cost_units AND c.returned_units=0 AND c.cost_units>0
 AND r.status IN ('success','failed','timeout','canceled') AND r.finished_at<=$7
 AND (c.kind='single' OR c.kind='slot' AND EXISTS (
 SELECT FROM public.runtime_delegation_slots s JOIN public.runtime_delegation_batches b ON b.batch_ref=s.batch_ref
 WHERE s.work_ref=c.work_ref AND s.batch_ref=c.batch_ref AND s.child_run_id=r.id AND s.target_agent_id=r.agent_id
 AND b.parent_run_id=c.parent_run_id AND b.parent_attempt_id=c.parent_attempt_id
 AND (c.active AND s.state IN ('unknown','stop_requested') AND s.finished_at IS NULL
      OR NOT c.active AND s.state=CASE WHEN r.status='canceled' THEN 'canceled' ELSE 'failed' END AND s.finished_at IS NOT NULL)))`
	if !history {
		query += " FOR UPDATE OF c,r"
	}
	err := a.tx.QueryRow(a.ctx, query, v.work, a.deployment, str(s, "parent_run_id"), str(s, "parent_attempt_id"), v.child, str(s, "terminal_event_id"), seen).Scan(&v.kind, &v.status, &active, &v.released, &reported)
	if err != nil || active == history || (v.released != nil) != history {
		return bad
	}
	id := uuid.MustParse(v.child)
	if v.kind == "single" {
		scopes, err := runtime.SingleDelegationTerminals(a.ctx, a.tx, []uuid.UUID{id})
		if err != nil {
			return err
		}
		if _, ok := scopes[id]; !ok {
			return bad
		}
	}
	evidence, err := runtime.WorkFlowChildStops(a.ctx, a.tx, []uuid.UUID{id})
	if err != nil {
		return err
	}
	if !reported && evidence[id] != "unknown" {
		return bad
	}
	return nil
}

func (a *governanceSession) delegationAttempts(child string, attempts []any, used map[string]bool, seen time.Time) error {
	bad := fail(403, "evidence_rejected")
	if len(attempts) == 0 {
		return bad
	}
	rows, err := a.tx.Query(a.ctx, `SELECT id::text,coalesce(node_id::text,''),coalesce(runtime_session_id::text,''),lease_id::text,coalesce(runtime_worker_id,''),fencing_token,
 accepted_at IS NOT NULL,finished_at IS NOT NULL AND finished_at<=$2,result_id IS NOT NULL
 FROM public.run_attempts WHERE run_id=$1 ORDER BY offer_no`, child, seen)
	if err != nil {
		return err
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var id, node, session, lease, worker string
		var fence int64
		var accepted, finished, result bool
		if err = rows.Scan(&id, &node, &session, &lease, &worker, &fence, &accepted, &finished, &result); err != nil {
			return err
		}
		if !finished || result && !accepted {
			return bad
		}
		if !accepted {
			continue
		}
		if n >= len(attempts) || node == "" || session == "" || worker == "" {
			return bad
		}
		claim, _ := attempts[n].(M)
		n++
		ref, digest := str(claim, "receipt_ref"), str(claim, "termination_sha256")
		if !exact(claim, "attempt_id", "node_id", "runtime_session_id", "lease_id", "worker_sha256", "fencing_token", "receipt_ref", "termination_sha256") ||
			id != str(claim, "attempt_id") || node != str(claim, "node_id") || session != str(claim, "runtime_session_id") ||
			lease != str(claim, "lease_id") || governanceSHA([]byte(worker)) != str(claim, "worker_sha256") || fence != num(claim, "fencing_token") ||
			!isID(ref) || used[ref] || !governanceHash(digest) || used[digest] {
			return bad
		}
		used[ref], used[digest] = true, true
	}
	if err = rows.Err(); err != nil {
		return err
	}
	if n != len(attempts) {
		return bad
	}
	return nil
}
