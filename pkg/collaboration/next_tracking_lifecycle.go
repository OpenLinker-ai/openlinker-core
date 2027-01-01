package collaboration

import (
	"bytes"
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

func init() {
	onChange(checkItemChange)
	nextTick(checkCleanup)
}

func checkItemChange(c *command, i *item, event string) error {
	installed, e := checkHasTable(c, "work_check_groups")
	if e != nil || !installed {
		return e
	}
	body := event == "body_removed" || event == "expired"
	lead := ""
	if seat := i.seat("L"); seat != nil {
		lead = seat.ID
	}
	closing := body || i.ClosedAt != nil || i.Frozen
	rows, e := c.tx.Query(c.ctx, `SELECT id::text,required,COALESCE(lead_term::text,'') FROM work_check_groups
 WHERE item_id=$1 AND ended_at IS NULL AND ($2 OR lead_term IS NOT NULL AND lead_term IS DISTINCT FROM $3::uuid) ORDER BY id FOR UPDATE`, i.ID, closing, nullableID(lead))
	if e != nil {
		return e
	}
	type change struct {
		ID       string
		Required bool
		Lead     string
	}
	groups, e := pgx.CollectRows(rows, pgx.RowToStructByPos[change])
	if e != nil {
		return e
	}
	for _, g := range groups {
		reason := "lead_changed"
		if closing {
			reason = "item_closed"
		}
		if g.Required {
			if e = checkUnbind(c, g.ID, reason); e != nil {
				return e
			}
			if !body && i.ClosedAt == nil {
				continue
			}
		}
		if e = checkEndGroup(c, g.ID, reason); e != nil {
			return e
		}
	}
	if _, e = c.tx.Exec(c.ctx, "DELETE FROM work_check_previews WHERE item_id=$1 AND ($2 OR lead_term IS DISTINCT FROM $3::uuid)", i.ID, closing, nullableID(lead)); e != nil {
		return e
	}
	if !body {
		return nil
	}
	if _, e = c.tx.Exec(c.ctx, "DELETE FROM work_check_targets t USING work_check_groups g WHERE g.item_id=$1 AND t.group_id=g.id", i.ID); e != nil {
		return e
	}
	if _, e = c.tx.Exec(c.ctx, "UPDATE work_check_policies SET settings='{}' WHERE item_id=$1", i.ID); e != nil {
		return e
	}
	if _, e = c.tx.Exec(c.ctx, "UPDATE work_check_groups SET connection_ref=NULL,binding_digest=NULL WHERE item_id=$1", i.ID); e != nil {
		return e
	}
	installed, e = checkHasTable(c, "work_regression_runs")
	if e != nil || !installed {
		return e
	}
	for _, q := range []string{
		"UPDATE work_regression_budgets SET checkouts='[]' WHERE item_id=$1",
		"UPDATE work_regression_manifests m SET payload='{}' FROM work_check_groups g WHERE m.group_id=g.id AND g.item_id=$1",
		"UPDATE work_regression_runs r SET planning='{}',applicable=false,projection=NULL FROM work_check_groups g WHERE r.group_id=g.id AND g.item_id=$1",
	} {
		if _, e = c.tx.Exec(c.ctx, q, i.ID); e != nil {
			return e
		}
	}
	escalate := event == "expired" || i.HoldUntil != nil && !c.now.Add(7*24*time.Hour).Before(*i.HoldUntil)
	_, e = c.tx.Exec(c.ctx, `UPDATE work_regression_custody x SET detached_at=CASE WHEN $2 THEN COALESCE(detached_at,$4) ELSE detached_at END,
 escalated_at=CASE WHEN $3 AND x.cleared_at IS NULL THEN COALESCE(x.escalated_at,$4) ELSE x.escalated_at END
 FROM work_regression_runs r JOIN work_check_groups g ON r.group_id=g.id WHERE g.item_id=$1 AND x.business_key=r.business_key`, i.ID, event == "expired", escalate, c.now)
	return e
}

func checkCleanup(c *command) error {
	installed, e := checkHasTable(c, "work_check_groups")
	if e != nil || !installed {
		return e
	}
	for _, q := range []string{
		"DELETE FROM work_check_previews WHERE expires_at<=$1",
		"DELETE FROM work_check_links WHERE expires_at<=$1",
		"DELETE FROM work_check_receipts WHERE accepted_at<=$1::timestamptz-interval '30 days'",
	} {
		if _, e = c.tx.Exec(c.ctx, q, c.now); e != nil {
			return e
		}
	}
	rows, e := c.tx.Query(c.ctx, `SELECT x.id::text,x.version FROM work_check_connections x
 WHERE x.revoked_at IS NULL AND (x.expires_at<=$1 OR NOT EXISTS(
 SELECT 1 FROM work_accounts a JOIN users u ON u.id=a.user_id WHERE a.user_id=x.actor AND a.epoch=x.epoch AND a.eligible AND a.pilot AND NOT a.erased
 AND a.invalidated_at IS NULL AND u.disabled_at IS NULL AND u.deleted_at IS NULL)) ORDER BY x.id LIMIT 100 FOR UPDATE OF x SKIP LOCKED`, c.now)
	if e != nil {
		return e
	}
	type expired struct {
		ID      string
		Version int64
	}
	refs, e := pgx.CollectRows(rows, pgx.RowToStructByPos[expired])
	if e != nil {
		return e
	}
	for _, ref := range refs {
		if _, e = c.tx.Exec(c.ctx, `UPDATE work_check_connections SET revoked_at=$2,credential_ref=NULL,version=version+1 WHERE id=$1 AND version=$3 AND revoked_at IS NULL`, ref.ID, c.now, ref.Version); e != nil {
			return e
		}
		if _, e = c.tx.Exec(c.ctx, "UPDATE work_connection_grants SET revoked_at=$2 WHERE connection_ref=$1 AND revoked_at IS NULL", ref.ID, c.now); e != nil {
			return e
		}
		if e = checkRevokeBindings(c, ref.ID); e != nil {
			return e
		}
	}
	installed, e = checkHasTable(c, "work_regression_runs")
	if e != nil || !installed {
		return e
	}
	for _, q := range []string{
		`UPDATE work_regression_runs SET escalated_at=$1 WHERE cleared_at IS NULL AND unknown_at<=$1::timestamptz-interval '30 minutes' AND escalated_at IS NULL`,
		`UPDATE work_regression_custody x SET escalated_at=$1 FROM work_regression_runs r JOIN work_check_groups g ON r.group_id=g.id JOIN work_items i ON i.id=g.item_id
    WHERE x.business_key=r.business_key AND x.cleared_at IS NULL AND x.escalated_at IS NULL AND (r.escalated_at IS NOT NULL OR i.hold_until<=$1::timestamptz+interval '168 hours')`,
		`DELETE FROM work_regression_manifests m WHERE m.created_at<=$1::timestamptz-interval '10 minutes'
    AND NOT EXISTS(SELECT FROM work_check_previews p WHERE p.group_id=m.group_id AND p.fingerprint=m.manifest_ref AND p.used_at IS NULL)
    AND NOT EXISTS(SELECT FROM work_regression_runs r WHERE r.group_id=m.group_id AND r.manifest_ref=m.manifest_ref)`,
	} {
		if _, e = c.tx.Exec(c.ctx, q, c.now); e != nil {
			return e
		}
	}
	return nil
}

func nextCheckRestore(ctx context.Context, tx pgx.Tx) error {
	var tracking, regression bool
	if e := tx.QueryRow(ctx, `SELECT to_regclass('public.work_check_connections') IS NOT NULL,to_regclass('public.work_regression_runs') IS NOT NULL`).Scan(&tracking, &regression); e != nil {
		return e
	}
	if !tracking {
		return nil
	}
	queries := []string{
		"DELETE FROM work_check_links",
		"DELETE FROM work_check_previews",
		"UPDATE work_target_contacts SET remind_at=NULL WHERE remind_at IS NOT NULL",
		"UPDATE work_check_connections SET revoked_at=clock_timestamp(),credential_ref=NULL,version=version+1 WHERE revoked_at IS NULL",
		"UPDATE work_connection_grants SET revoked_at=clock_timestamp() WHERE revoked_at IS NULL",
		`UPDATE work_check_groups SET revision=revision+1,binding_epoch=binding_epoch+1,connection_ref=NULL,binding_digest=NULL,
 lead_term=CASE WHEN required THEN NULL ELSE lead_term END WHERE ended_at IS NULL`,
		`UPDATE work_check_targets SET dirty_seq=dirty_seq+1,generation=generation+1,lease_until=NULL,lease_generation=lease_generation+1,freshness='unauthorized',
 planned_at=clock_timestamp(),next_check_at=clock_timestamp()`,
	}
	if regression {
		queries = append(queries,
			`UPDATE work_regression_runs SET revision=revision+1,applicable=false,lease_generation=lease_generation+1,lease_until=NULL,reason='restore',
   superseded_at=COALESCE(superseded_at,clock_timestamp()),stop_requested_at=CASE WHEN cleared_at IS NULL THEN COALESCE(stop_requested_at,clock_timestamp()) ELSE stop_requested_at END,
   status=CASE WHEN cleared_at IS NOT NULL THEN status WHEN permitted_at IS NULL THEN 'canceled' ELSE 'stop_requested' END,
   cleared_at=CASE WHEN permitted_at IS NULL THEN COALESCE(cleared_at,clock_timestamp()) ELSE cleared_at END,next_check_at=clock_timestamp()
   WHERE cleared_at IS NULL OR applicable`,
			`UPDATE work_regression_custody x SET cleared_at=r.cleared_at,next_check_at=clock_timestamp() FROM work_regression_runs r
   WHERE x.business_key=r.business_key AND x.cleared_at IS NULL AND r.permitted_at IS NULL AND r.status='canceled'`,
			`UPDATE work_regression_budgets b SET reserved=0 WHERE b.reserved=1 AND EXISTS(SELECT FROM work_regression_runs r
   WHERE r.group_id=b.group_id AND r.seq=b.last_seq AND r.status='canceled' AND r.cleared_at IS NOT NULL AND r.permitted_at IS NULL)`)
	}
	for _, q := range queries {
		if _, e := tx.Exec(ctx, q); e != nil {
			return e
		}
	}
	return nil
}

func (h *Handler) checkDisclosures(ctx context.Context, cat *checkCatalog) error {
	if h.cfg.WorkCheckRegistry == "" {
		return nil
	}
	return pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		c, e := checkBackground(h, ctx, tx, h.nextID)
		if e != nil {
			return e
		}
		ok, e := checkHasTable(c, "work_proof_dependencies")
		if e != nil || !ok {
			return e
		}
		rows, e := tx.Query(ctx, `SELECT DISTINCT p.settings->'disclosure' AS disclosure,p.settings->>'installation' AS installation FROM work_check_policies p
   JOIN work_check_groups g ON g.policy_ref=p.id JOIN work_regression_runs r ON g.id=r.group_id AND r.proof_ref IS NOT NULL
   WHERE p.required AND p.settings?'disclosure' AND p.settings->>'installation'=ANY($1::text[])
   ORDER BY disclosure,installation`, checkInstallationIDs(cat))
		if e != nil {
			return e
		}
		type disclosureBinding struct {
			Disclosure   M
			Installation string
		}
		values, e := pgx.CollectRows(rows, pgx.RowToStructByPos[disclosureBinding])
		if e != nil {
			return e
		}
		for _, binding := range values {
			saved := binding.Disclosure
			ref := str(saved, "disclosure_ref")
			if !isID(ref) {
				return fail(503, "disclosure_unavailable")
			}
			current := checkSubset(cat.disclosures[ref], "disclosure_ref", "version", "fields")
			if !checkContains(cat.installations[binding.Installation], "disclosures", ref) || !bytes.Equal(canonical(saved), canonical(current)) {
				if e = nextProofLoss(c, "local:disclosure:"+ref, c.now, "disclosure_revoked"); e != nil {
					return e
				}
			}
		}
		return nil
	})
}

func checkInstallationIDs(cat *checkCatalog) []string {
	keys := make([]string, 0, len(cat.installations))
	for ref := range cat.installations {
		keys = append(keys, ref)
	}
	return keys
}
