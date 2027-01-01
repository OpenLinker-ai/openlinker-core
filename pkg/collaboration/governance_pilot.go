package collaboration

import (
	"crypto/hmac"
	"strconv"
	"strings"
	"time"
)

const governanceImpact = `WITH affected AS (
 SELECT t.item_id,t.id,t.version,t.slot AS kind,i.revision,i.state,
    (t.slot='O' AND i.closed_at IS NULL AND i.frozen_at IS NULL AND
       (i.state<>'draft' OR i.draft_until IS NULL OR i.draft_until>$3)) AS freezes
 FROM public.work_terms t JOIN public.work_items i ON i.id=t.item_id
 WHERE t.user_id=$1 AND t.epoch=$2 AND t.ended_at IS NULL AND (i.hold_until IS NULL OR i.hold_until>$3)
 UNION ALL
 SELECT o.item_id,o.id,o.version,'offer',i.revision,o.stage,false
 FROM public.work_offers o JOIN public.work_items i ON i.id=o.item_id
 JOIN public.work_terms authority ON authority.id=o.owner_term
 CROSS JOIN public.work_mode m
 WHERE o.closed_at IS NULL AND o.expires_at>$3 AND o.invite_epoch=m.invite_epoch AND m.mode='on'
   AND ((o.applicant_id=$1 AND o.applicant_epoch=$2) OR (authority.user_id=$1 AND authority.epoch=$2))
 )
 SELECT count(DISTINCT item_id),count(*) FILTER(WHERE kind<>'offer'),count(*) FILTER(WHERE kind='offer'),
 count(*) FILTER(WHERE freezes),count(*) FILTER(WHERE freezes AND state='draft'),
 COALESCE(jsonb_agg(jsonb_build_array(item_id,id,version,kind,revision,state,freezes) ORDER BY item_id,id,kind),'[]')::text
 FROM affected`

func governancePilotWindow(now time.Time, until int64) bool {
	return now.UnixMicro() < until && until <= now.Add(5*time.Minute).UnixMicro()
}

func (a *governanceSession) pilot(input M, apply bool) (M, error) {
	user, action := str(input, "user_id"), str(input, "action")
	fields := []string{"user_id", "action"}
	if apply {
		fields = append(fields, "confirmation", "owner_freezes")
	}
	if !exact(input, fields...) || !isID(user) || (action != "withdraw" && action != "enroll") {
		return nil, fail(400, "invalid_input")
	}
	add := action == "enroll"
	var enabled, selected, eligible bool
	var epoch int64
	var changed time.Time
	if err := a.tx.QueryRow(a.ctx, `SELECT disabled_at IS NULL AND deleted_at IS NULL FROM public.users WHERE id=$1 FOR UPDATE`, user).Scan(&enabled); err != nil {
		return nil, err
	}
	if err := a.tx.QueryRow(a.ctx, `SELECT epoch,pilot,eligible,updated_at FROM public.work_accounts WHERE user_id=$1 AND NOT erased FOR UPDATE`, user).Scan(&epoch, &selected, &eligible, &changed); err != nil {
		return nil, err
	}
	if selected == add || eligible != (enabled && selected) {
		return nil, fail(409, "stale_confirmation")
	}
	if err := a.resample(); err != nil {
		return nil, err
	}
	var items, terms, offers, freezes, drafts int64
	var facts string
	if err := a.tx.QueryRow(a.ctx, governanceImpact, user, epoch, a.now).Scan(&items, &terms, &offers, &freezes, &drafts, &facts); err != nil {
		return nil, err
	}
	until := a.now.Add(5 * time.Minute).UnixMicro()
	if apply {
		stamp, _, ok := strings.Cut(str(input, "confirmation"), ".")
		var err error
		until, err = strconv.ParseInt(stamp, 10, 64)
		if !ok || err != nil || !governancePilotWindow(a.now, until) || num(input, "owner_freezes") != freezes {
			return nil, fail(409, "stale_confirmation")
		}
	}
	signature := a.digest("pilot-impact-v1", []any{user, action, epoch, changed.UnixMicro(), enabled, a.incarnation, a.modeEpoch, until, facts})
	confirmation := strconv.FormatInt(until, 10) + "." + signature
	if !apply {
		return M{"action": action, "affected_items": items, "active_terms": terms, "open_offers": offers, "owner_freezes": freezes,
			"frozen_drafts": drafts, "expires_at": time.UnixMicro(until).UTC(), "confirmation": confirmation}, nil
	}
	if !hmac.Equal([]byte(confirmation), []byte(str(input, "confirmation"))) {
		return nil, fail(409, "stale_confirmation")
	}
	if add {
		capacity, err := governanceCapacity(a.ctx, a.tx)
		if err != nil {
			return nil, err
		}
		if capacity["pressure"] != "normal" {
			return nil, fail(409, "capacity_limit")
		}
	}
	if _, err := a.tx.Exec(a.ctx, `UPDATE public.work_mode SET pilot_users=CASE
	 WHEN $2 AND NOT $1::uuid=ANY(pilot_users) THEN array_append(pilot_users,$1)
	 WHEN NOT $2 THEN array_remove(pilot_users,$1) ELSE pilot_users END
	 WHERE singleton AND pilot_users IS NOT NULL`, user, add); err != nil {
		return nil, err
	}
	result, err := a.tx.Exec(a.ctx, `UPDATE public.work_accounts SET pilot=$2,eligible=$3 WHERE user_id=$1 AND epoch=$4 AND pilot<>$2 AND NOT erased`, user, add, add && enabled, epoch)
	if err != nil {
		return nil, err
	}
	if result.RowsAffected() != 1 {
		return nil, fail(409, "stale_confirmation")
	}
	outcome := "withdrawn"
	if add {
		outcome = "enrolled"
	}
	return M{"outcome": outcome, "owner_freezes": freezes, "eligible": add && enabled}, nil
}

func (a *governanceSession) closureImpact(input M) (M, error) {
	itemID := str(input, "item_id")
	if !exact(input, "item_id") || !isID(itemID) {
		return nil, fail(400, "invalid_input")
	}
	a.normalizing = true
	i, err := a.item(itemID)
	if err != nil {
		return nil, err
	}
	if err = a.finishChanges(); err != nil {
		return nil, err
	}
	return M{"revision": i.Revision, "incarnation": a.incarnation, "mode_epoch": a.modeEpoch, "body_closed": i.cleared(a.now)}, nil
}

func (a *governanceSession) closeItem(input M) (M, error) {
	approval, err := a.approval(input, "close")
	if err != nil {
		return nil, err
	}
	scope := approval.scope
	itemID := str(scope, "item_id")
	eraseProof, ok := scope["erase_proof"].(bool)
	if !exact(scope, "item_id", "revision", "erase_proof") || !isID(itemID) || num(scope, "revision") < 1 || !ok {
		return nil, fail(400, "invalid_input")
	}
	i, err := a.item(itemID)
	if err != nil {
		return nil, err
	}
	if !governanceWindow(approval.statement, a.now) {
		return nil, fail(403, "evidence_rejected")
	}
	if i.Revision != num(scope, "revision") || a.normalized {
		return nil, fail(409, "stale_revision")
	}
	if !eraseProof && i.cleared(a.now) {
		return nil, fail(409, "already_closed")
	}
	a.kind = "governance_closed"
	if err = a.governanceClose(i, eraseProof); err != nil {
		return nil, err
	}
	if _, err = a.tx.Exec(a.ctx, "SET CONSTRAINTS ALL IMMEDIATE"); err != nil {
		return nil, err
	}
	receipt := M{"action": "close", "case_ref": approval.caseRef, "incarnation": a.incarnation, "mode_epoch": a.modeEpoch,
		"authorized_at": a.now, "erase_proof": eraseProof, "statement_sha256": approval.digest, "approvals": input["approvals"]}
	if err = a.store.record("close-"+approval.caseRef+".json", receipt); err != nil {
		return nil, err
	}
	return M{"outcome": "governance_closed", "proof_closed": eraseProof}, nil
}
