package collaboration

import (
	"time"

	"github.com/jackc/pgx/v5"
)

func init() {
	onTick(planCleanup)
}

func planStorage(c *command) (bool, error) {
	var ready bool
	e := c.tx.QueryRow(c.ctx, `SELECT to_regclass('public.work_plans') IS NOT NULL`).Scan(&ready)
	return ready, e
}

func planMode(c *command) error {
	present, e := planStorage(c)
	if e != nil || !present {
		return e
	}
	if c.mode != "on" || c.feature("plans") != "on" {
		for _, q := range []string{
			`UPDATE work_plans SET enabled=false,next_at=NULL,next_key=NULL,updated_at=$1,revision=revision+1 WHERE enabled`,
			`UPDATE work_plan_jobs SET processed_at=$1,reason='disabled',status='ignored' WHERE processed_at IS NULL`,
			`UPDATE work_plan_occurrences SET status='missed',resolved_at=$1,claim_id=NULL,next_attempt_at=NULL WHERE status='pending'`,
		} {
			if _, e = c.tx.Exec(c.ctx, q, c.now); e != nil {
				return e
			}
		}
	}
	if c.mode != "on" || c.feature("rosters") != "on" {
		_, e = c.tx.Exec(c.ctx, `WITH ended AS (
			UPDATE work_roster_members SET ended_at=$1 WHERE role='invited' AND ended_at IS NULL RETURNING id,roster_id
		), events AS (
			INSERT INTO work_roster_events(roster_id,membership_id,kind,created_at) SELECT roster_id,id,'expired',$1 FROM ended
		) UPDATE work_rosters SET revision=revision+1 WHERE id IN (SELECT roster_id FROM ended)`, c.now)
	}
	return e
}

func planChanged(c *command, i *item, event string) error {
	remove := event == "expired" || event == "body_removed"
	if !remove && i.ClosedAt == nil {
		return nil
	}
	present, e := planStorage(c)
	if e != nil || !present {
		return e
	}
	var settled *time.Time
	switch {
	case i.ClosedAt != nil:
		settled = i.ClosedAt
	case i.State == "canceled" || i.State == "accepted" || event == "expired":
		settled = &c.now
	case i.FrozenAt != nil || i.DraftUntil != nil:
		at, _, _, _ := automaticClosure(i)
		if !at.IsZero() {
			settled = &at
		}
	}
	_, e = c.tx.Exec(c.ctx, `UPDATE work_plan_occurrences SET resolved_at=COALESCE($2,resolved_at),
		item_id=CASE WHEN $3 THEN NULL ELSE item_id END WHERE item_id=$1`, i.ID, settled, remove)
	return e
}

func planRetireInvalid(c *command) error {
	rows, e := c.tx.Query(c.ctx, `SELECT p.id::text FROM work_plans p LEFT JOIN work_accounts a ON a.user_id=p.owner_id
		LEFT JOIN work_plan_principals u ON u.user_id=p.owner_id
		WHERE p.deleted_at IS NULL AND (a.user_id IS NULL OR a.erased OR p.account_generation<>COALESCE(u.generation,1)
		OR (p.goal='draft' AND (NOT a.eligible OR a.epoch<>p.owner_epoch)))
		ORDER BY p.id LIMIT 32 FOR UPDATE OF p SKIP LOCKED`)
	if e != nil {
		return e
	}
	ids, e := pgx.CollectRows(rows, pgx.RowTo[string])
	if e != nil {
		return e
	}
	for _, pid := range ids {
		if e = planRetire(c, pid); e != nil {
			return e
		}
	}
	return nil
}

func planRetire(c *command, pid string) error {
	if e := planStopInputs(c, pid, true); e != nil {
		return e
	}
	if _, e := c.tx.Exec(c.ctx, `UPDATE work_plans SET name=NULL,deleted_at=$2,updated_at=$2,enabled=false,
		next_at=NULL,next_key=NULL,revision=revision+1 WHERE id=$1`, pid, c.now); e != nil {
		return e
	}
	if _, e := c.tx.Exec(c.ctx, "UPDATE work_plan_rules SET template=NULL WHERE plan_id=$1", pid); e != nil {
		return e
	}
	_, e := c.tx.Exec(c.ctx, "UPDATE work_plan_occurrences SET reason=NULL WHERE plan_id=$1", pid)
	return e
}

func planCleanup(c *command) error {
	present, e := planStorage(c)
	if e != nil || !present {
		return e
	}
	if e = planRunEvidence(c, ""); e != nil {
		return e
	}
	if e = planRetireInvalid(c); e != nil {
		return e
	}
	for _, q := range []string{
		`UPDATE work_plans SET enabled=false,revision=revision+1,updated_at=$1,next_key=NULL,next_at=NULL
		 WHERE id IN (SELECT id FROM work_plans WHERE enabled AND incarnation<>(SELECT incarnation FROM work_mode WHERE singleton)
		 LIMIT 64 FOR UPDATE SKIP LOCKED)`,
		`UPDATE work_plan_connections SET revoked_at=$1 WHERE id IN (
		 SELECT s.id FROM work_plan_connections s LEFT JOIN work_accounts a ON a.user_id=s.owner_id
		 WHERE s.revoked_at IS NULL AND (s.expires_at<=$1 OR a.epoch IS DISTINCT FROM s.owner_epoch OR NOT a.eligible OR a.erased)
		 LIMIT 64 FOR UPDATE OF s SKIP LOCKED)`,
		`UPDATE work_plan_bindings SET ended_at=$1,high_version=NULL,high_digest=NULL WHERE id IN (
		 SELECT b.id FROM work_plan_bindings b JOIN work_plan_connections s ON s.id=b.connection_id
		 JOIN work_plan_objects o ON o.connection_id=b.connection_id AND o.object_ref=b.object_ref
		 WHERE b.ended_at IS NULL AND (s.revoked_at IS NOT NULL OR s.expires_at<=$1 OR o.revoked_at IS NOT NULL)
		 LIMIT 64 FOR UPDATE OF b SKIP LOCKED)`,
		`UPDATE work_plan_jobs SET status='ignored',processed_at=$1,reason='missed' WHERE id IN (
		 SELECT j.id FROM work_plan_jobs j JOIN work_plans p ON p.id=j.plan_id LEFT JOIN work_plan_bindings b ON b.id=j.binding_id
		 WHERE j.processed_at IS NULL AND (j.created_at<=$1::timestamptz-interval '24 hours' OR NOT p.enabled OR b.ended_at IS NOT NULL)
		 LIMIT 128 FOR UPDATE OF j SKIP LOCKED)`,
		`UPDATE work_plan_occurrences SET status='missed',resolved_at=$1,claim_id=NULL,next_attempt_at=NULL WHERE id IN (
		 SELECT o.id FROM work_plan_occurrences o JOIN work_plans p ON p.id=o.plan_id WHERE o.status='pending'
		 AND (NOT p.enabled OR o.launch_deadline<=$1)
		 AND NOT EXISTS(SELECT 1 FROM runs r WHERE r.user_id=p.owner_id AND r.idempotency_key_hash=o.launch_key_hash)
		 LIMIT 128 FOR UPDATE OF o SKIP LOCKED)`,
		`WITH completed AS (
		 SELECT o.id,i.closed_at AS at FROM work_plan_occurrences o
		 JOIN work_items i ON i.id=o.item_id
		 WHERE o.resolved_at IS NULL AND o.status='created' AND i.closed_at<=$1
		 LIMIT 128 FOR UPDATE OF o SKIP LOCKED
		) UPDATE work_plan_occurrences o SET resolved_at=c.at FROM completed c WHERE o.id=c.id`,
		`DELETE FROM work_plan_jobs WHERE id IN (SELECT id FROM work_plan_jobs
		 WHERE processed_at IS NOT NULL AND created_at<=$1::timestamptz-interval '720 hours' ORDER BY created_at LIMIT 256 FOR UPDATE SKIP LOCKED)`,
		`DELETE FROM work_plan_deliveries WHERE id IN (SELECT id FROM work_plan_deliveries
		 WHERE received_at<=$1::timestamptz-interval '720 hours' ORDER BY received_at LIMIT 128 FOR UPDATE SKIP LOCKED)`,
		`DELETE FROM work_plan_periods WHERE (plan_id,period_key) IN (
		 SELECT p.plan_id,p.period_key FROM work_plan_periods p WHERE p.ends_at<=$1::timestamptz-interval '744 hours'
		 AND NOT EXISTS(SELECT 1 FROM work_plan_occurrences o WHERE o.plan_id=p.plan_id AND o.period_key=p.period_key
		 AND (o.resolved_at IS NULL OR o.resolved_at>$1)) ORDER BY p.ends_at LIMIT 128 FOR UPDATE OF p SKIP LOCKED)`,
		`DELETE FROM work_plan_bindings WHERE id IN (SELECT b.id FROM work_plan_bindings b WHERE b.ended_at<=$1::timestamptz-interval '720 hours'
		 AND NOT EXISTS(SELECT 1 FROM work_plan_jobs j WHERE j.binding_id=b.id) LIMIT 64 FOR UPDATE OF b SKIP LOCKED)`,
		`DELETE FROM work_plan_connections WHERE id IN (SELECT s.id FROM work_plan_connections s WHERE s.revoked_at<=$1::timestamptz-interval '720 hours'
		 AND NOT EXISTS(SELECT 1 FROM work_plan_bindings b WHERE b.connection_id=s.id)
		 AND NOT EXISTS(SELECT 1 FROM work_plan_deliveries d WHERE d.connection_id=s.id) LIMIT 64 FOR UPDATE OF s SKIP LOCKED)`,
		`DELETE FROM work_plan_rules WHERE (plan_id,version) IN (SELECT r.plan_id,r.version FROM work_plan_rules r
		 WHERE r.effective_to<=$1::timestamptz-interval '720 hours'
		 AND NOT EXISTS(SELECT 1 FROM work_plan_jobs j WHERE j.plan_id=r.plan_id AND j.rule_version=r.version)
		 AND NOT EXISTS(SELECT 1 FROM work_plan_occurrences o WHERE o.plan_id=r.plan_id AND o.rule_version=r.version)
		 LIMIT 64 FOR UPDATE OF r SKIP LOCKED)`,
		`DELETE FROM work_plans WHERE id IN (SELECT p.id FROM work_plans p WHERE p.deleted_at<=$1::timestamptz-interval '744 hours'
		 AND NOT EXISTS(SELECT 1 FROM work_plan_periods d WHERE d.plan_id=p.id)
		 AND NOT EXISTS(SELECT 1 FROM work_plan_jobs j WHERE j.plan_id=p.id)
		 AND NOT EXISTS(SELECT 1 FROM work_plans r WHERE r.replaced_by=p.id)
		 LIMIT 64 FOR UPDATE OF p SKIP LOCKED)`,
	} {
		if _, e = c.tx.Exec(c.ctx, q, c.now); e != nil {
			return e
		}
	}
	return planRosterCleanup(c)
}
