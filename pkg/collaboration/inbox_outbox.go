package collaboration

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
)

type inboxJob struct {
	id, entry, item, user, claim string
	epoch                        int64
}

func inboxMode(c *command) error {
	var mode string
	var oldIncarnation int64
	var enabled, verified bool
	if err := c.tx.QueryRow(c.ctx, `SELECT p.mode,p.incarnation,p.enabled,m.verified
        FROM work_inbox_state p JOIN work_mode m USING(singleton) WHERE p.singleton FOR UPDATE OF p`).Scan(&mode, &oldIncarnation, &enabled, &verified); err != nil {
		return err
	}
	active := c.notices && verified && (c.mode == "on" || c.mode == "drain")
	reset := active != enabled || oldIncarnation != c.incarnation
	_, err := c.tx.Exec(c.ctx, `
        UPDATE work_inbox_state SET mode=$1,incarnation=$2,enabled=$3,generation=generation+$4::boolean::int,
            enabled_from=CASE WHEN NOT $3 THEN NULL WHEN $4 THEN $5 ELSE enabled_from END
        WHERE singleton`, c.mode, c.incarnation, active, reset, c.now)
	if err != nil {
		return err
	}
	if reset {
		if err = inboxReschedule(c, true); err != nil {
			return err
		}
	}
	if c.mode != "on" || oldIncarnation != c.incarnation {
		if _, err = c.tx.Exec(c.ctx, `DELETE FROM work_inbox_entries WHERE kind IN ('fill_seat','accept_offer','verify_offer')`); err != nil {
			return err
		}
		if _, err = c.tx.Exec(c.ctx, `UPDATE work_inbox_seats SET needs_attention=false WHERE needs_attention`); err != nil {
			return err
		}
	}
	if c.mode != "on" && c.mode != "drain" || !verified {
		return nil
	}
	reopened := c.mode == "on" && (mode != "on" || oldIncarnation != c.incarnation)
	event := "normalized"
	if reopened {
		event = "mode_reopened"
	}
	ids, err := inboxIDs(c, `
        SELECT i.id::text FROM work_items i WHERE i.closed_at IS NULL AND i.frozen_at IS NULL AND
         ($1 OR (i.state='review' AND i.reviewer_count>1) OR
            (i.state<>'draft' AND NOT EXISTS(SELECT 1 FROM work_inbox_seats s WHERE s.item_id=i.id)))
         ORDER BY i.id FOR UPDATE`, reopened || mode == "blocked" || mode == "off" || oldIncarnation != c.incarnation)
	if err != nil {
		return err
	}
	for _, id := range ids {
		if err = inboxProject(c, id, event); err != nil {
			return err
		}
	}
	return nil
}

func inboxReschedule(c *command, platform bool) error {
	_, err := c.tx.Exec(c.ctx, `
        UPDATE work_outbox q SET claim_ref=NULL,claim_until=NULL,
          completed_at=CASE WHEN q.semantic_at<=$1 THEN $1 ELSE NULL END,
          outcome=CASE WHEN q.semantic_at<=$1 THEN 'unavailable' END,
          subscription_generation=u.subscription_generation,platform_generation=p.generation,incarnation=p.incarnation
        FROM work_inbox_users u CROSS JOIN work_inbox_state p
        WHERE p.singleton AND u.user_id=q.user_id AND u.epoch=q.epoch AND q.completed_at IS NULL
          AND ($2::boolean OR (u.user_id=$3 AND u.epoch=$4))`, c.now, platform, inboxOptional(c.actor), c.epoch)
	return err
}

type inboxRestrictions struct {
	noEnrollment, noConsensus, noFiles, noParts bool
}

func inboxClaim(ctx context.Context, tx pgx.Tx, now time.Time, limit int, actor string, limits inboxRestrictions) ([]inboxJob, error) {
	rows, err := tx.Query(ctx, `
        WITH chosen AS (
            SELECT id FROM work_outbox job WHERE completed_at IS NULL AND run_at<=$1 AND ($3::uuid IS NULL OR user_id=$3)
                AND (claim_until IS NULL OR claim_until<=$1)
                AND (NOT $4::boolean OR NOT EXISTS (SELECT 1 FROM work_inbox_entries e
                    WHERE e.id=job.entry_id AND e.kind IN ('fill_seat','verify_offer','accept_offer')))
                AND NOT EXISTS (SELECT 1 FROM work_inbox_entries e JOIN work_items i ON i.id=e.item_id
                    WHERE e.id=job.entry_id AND e.kind='review' AND (
                        ($5::boolean AND i.reviewer_count>1)
                        OR ($6::boolean AND EXISTS (SELECT 1 FROM work_delivery_files b
                            WHERE b.item_id=e.item_id AND b.delivery_id=e.delivery_id))
                        OR ($7::boolean AND `+inboxReviewNeedsParts+`)))
            ORDER BY run_at,id LIMIT $2 FOR UPDATE SKIP LOCKED
        ), claimed AS (
            UPDATE work_outbox q SET claim_ref=gen_random_uuid(),claim_until=$1::timestamptz+interval '60 seconds'
            FROM chosen WHERE q.id=chosen.id
            RETURNING q.id,q.entry_id,q.user_id,q.epoch,q.claim_ref
        )
        SELECT q.id::text,q.entry_id::text,e.item_id::text,q.user_id::text,q.epoch,q.claim_ref::text
        FROM claimed q JOIN work_inbox_entries e ON e.id=q.entry_id ORDER BY e.item_id,q.user_id,q.entry_id,q.id`,
		now, limit, inboxOptional(actor), limits.noEnrollment, limits.noConsensus, limits.noFiles, limits.noParts)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (inboxJob, error) {
		var job inboxJob
		err := row.Scan(&job.id, &job.entry, &job.item, &job.user, &job.epoch, &job.claim)
		return job, err
	})
}

func inboxSequence(ctx context.Context, tx pgx.Tx, user string, epoch int64) (int64, error) {
	var next int64
	err := tx.QueryRow(ctx, `UPDATE work_inbox_users SET last_seq=last_seq+1
        WHERE user_id=$1 AND epoch=$2 RETURNING last_seq`, user, epoch).Scan(&next)
	return next, err
}

func inboxComplete(c *command, j inboxJob, outcome string) error {
	_, err := c.tx.Exec(c.ctx, `UPDATE work_outbox SET outcome=$3,completed_at=$4,claim_ref=NULL,claim_until=NULL
        WHERE id=$1 AND claim_ref=$2 AND completed_at IS NULL AND claim_until>$4`, j.id, j.claim, outcome, c.now)
	return err
}

func inboxConsume(c *command, j inboxJob) error {
	args := inboxArgs(c)
	args["actor"], args["epoch"], args["entry"] = j.user, j.epoch, j.entry
	e, err := inboxScanEntry(c.tx.QueryRow(c.ctx, `SELECT `+inboxColumns+` FROM work_inbox_entries e `+inboxJoins+`
        WHERE e.id=@entry AND `+inboxVisible+` FOR UPDATE OF e`, args))
	if errors.Is(err, pgx.ErrNoRows) {
		return inboxComplete(c, j, "unavailable")
	}
	if err != nil {
		return err
	}
	var enabled bool
	var from *time.Time
	var generation, platform, incarnation int64
	err = c.tx.QueryRow(c.ctx, `
        SELECT p.enabled AND u.subscribed,CASE WHEN p.enabled AND u.subscribed THEN GREATEST(p.enabled_from,u.enabled_from) END,
            u.subscription_generation,p.generation,p.incarnation
        FROM work_inbox_users u CROSS JOIN work_inbox_state p
        WHERE p.singleton AND u.user_id=$1 AND u.epoch=$2 FOR UPDATE OF u`, j.user, j.epoch).Scan(&enabled, &from, &generation, &platform, &incarnation)
	if err != nil {
		return err
	}
	var valid bool
	err = c.tx.QueryRow(c.ctx, `
        SELECT subscription_generation=$4 AND platform_generation=$5 AND incarnation=$6
        FROM work_outbox WHERE id=$1 AND entry_id=$2 AND claim_ref=$3
          AND completed_at IS NULL AND claim_until>$7 AND run_at<=$7 FOR UPDATE`,
		j.id, j.entry, j.claim, generation, platform, incarnation, c.now).Scan(&valid)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if !valid || !enabled || !c.notices || c.incarnation != incarnation || from == nil {
		return inboxComplete(c, j, "unavailable")
	}
	point, ok := e.pending(c.now, *from)
	if !ok {
		return inboxComplete(c, j, "processed")
	}
	if point.level == 0 && e.snoozed(c.now) {
		_, err = c.tx.Exec(c.ctx, `UPDATE work_outbox SET run_at=$3,claim_ref=NULL,claim_until=NULL
            WHERE id=$1 AND claim_ref=$2`, j.id, j.claim, e.snoozeEnd)
		return err
	}
	kind := e.kind
	if !inboxEvent(kind) {
		kind = []string{"ordinary", "due_24h", "overdue"}[point.level]
	}
	notice := id()
	insert, err := deskRecordNotice(c, e, point.level, generation, platform, incarnation, notice)
	if err != nil {
		return err
	}
	if !insert {
		return inboxComplete(c, j, "processed")
	}
	seq, err := inboxSequence(c.ctx, c.tx, j.user, j.epoch)
	if err != nil {
		return err
	}
	if _, err = c.tx.Exec(c.ctx, `
        INSERT INTO work_notices(entry_id,user_id,epoch,seq,level,kind,created_at,id)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`, e.id, j.user, j.epoch, seq, point.level, kind, c.now, notice); err != nil {
		return err
	}
	if _, err = c.tx.Exec(c.ctx, `UPDATE work_inbox_entries SET highest_delivered=$2 WHERE id=$1`, e.id, point.level); err != nil {
		return err
	}
	return inboxComplete(c, j, "processed")
}

func inboxTick(c *command) error {
	if c.mode == "on" || c.mode == "drain" {
		if err := inboxDispatch(c); err != nil {
			return err
		}
	}
	if _, err := c.tx.Exec(c.ctx, `
        WITH outdated AS (
            SELECT u.user_id,u.epoch FROM work_inbox_users u JOIN work_accounts a USING(user_id)
            WHERE a.epoch<>u.epoch OR a.erased
            ORDER BY u.user_id,u.epoch LIMIT 100 FOR UPDATE OF u SKIP LOCKED
        ), retired AS (
            DELETE FROM work_inbox_users u USING outdated x
            WHERE (u.user_id,u.epoch)=(x.user_id,x.epoch) RETURNING u.user_id,u.epoch
        )
        DELETE FROM work_snapshots s USING retired r,work_inbox_snapshots k
        WHERE k.id=s.id AND (s.user_id,s.epoch)=(r.user_id,r.epoch)`); err != nil {
		return err
	}
	if _, err := c.tx.Exec(c.ctx, `
        WITH stale AS (
            SELECT q.id FROM work_outbox q CROSS JOIN work_inbox_state p
            WHERE p.singleton AND NOT p.enabled AND q.completed_at IS NULL AND q.run_at<=$1
            ORDER BY q.run_at,q.id LIMIT 500 FOR UPDATE OF q SKIP LOCKED
        )
        UPDATE work_outbox q SET completed_at=$1,outcome='unavailable',claim_ref=NULL,claim_until=NULL
        FROM stale WHERE q.id=stale.id`, c.now); err != nil {
		return err
	}
	_, err := c.tx.Exec(c.ctx, `DELETE FROM work_outbox WHERE id IN
        (SELECT id FROM work_outbox WHERE completed_at<=$1::timestamptz-interval '168 hours'
            ORDER BY completed_at,id LIMIT 500 FOR UPDATE SKIP LOCKED)`, c.now)
	return err
}

func inboxDispatch(c *command) error {
	var jobs []inboxJob
	var ready bool
	if c.notices {
		if err := c.tx.QueryRow(c.ctx, `SELECT EXISTS(SELECT 1 FROM work_outbox
            WHERE completed_at IS NULL AND run_at<=$1 AND (claim_until IS NULL OR claim_until<=$1))`, c.now).Scan(&ready); err != nil {
			return err
		}
	}
	if ready {
		ctx, cancel := context.WithTimeout(c.ctx, 2*time.Second)
		defer cancel()
		err := pgx.BeginFunc(ctx, c.pool, func(tx pgx.Tx) error {
			var err error
			stored := c.storedPolicy()
			votes := stored.extensions["consensus"]
			limits := inboxRestrictions{
				noEnrollment: c.mode != "on" && stored.mode == "on",
				noConsensus:  c.feature("consensus") == "disabled" && (votes == "on" || votes == "finishing"),
				noFiles:      c.feature("files") == "disabled",
				noParts:      c.feature("parts") == "disabled",
			}
			jobs, err = inboxClaim(ctx, tx, c.now, 60, c.actor, limits)
			return err
		})
		if err != nil {
			return err
		}
	}
	ids, err := inboxIDs(c, `
        SELECT DISTINCT item_id::text FROM work_inbox_entries
        WHERE expires_at<=$1 OR hard_until<=$1 ORDER BY item_id::text LIMIT 50`, c.now)
	if err != nil {
		return err
	}
	for _, j := range jobs {
		ids = append(ids, j.item)
	}
	slices.Sort(ids)
	ids = slices.Compact(ids)
	if err = inboxLockItems(c, ids); err != nil {
		return err
	}
	for _, itemID := range ids {
		if err = inboxProject(c, itemID, "normalized"); err != nil {
			return err
		}
	}
	if len(jobs) == 0 {
		return nil
	}
	users := make([]string, 0, len(jobs))
	claims := make([]string, 0, len(jobs))
	for _, j := range jobs {
		users = append(users, j.user)
		claims = append(claims, j.id)
	}
	if _, err = c.tx.Exec(c.ctx, `SELECT user_id FROM work_inbox_users WHERE user_id=ANY($1::uuid[])
        ORDER BY user_id,epoch FOR UPDATE`, users); err != nil {
		return err
	}
	if _, err = c.tx.Exec(c.ctx, `SELECT id FROM work_outbox WHERE id=ANY($1::uuid[]) ORDER BY id FOR UPDATE`, claims); err != nil {
		return err
	}
	if err = c.resample(); err != nil {
		return err
	}
	for _, j := range jobs {
		if err = inboxConsume(c, j); err != nil {
			return err
		}
	}
	return nil
}
