package collaboration

import (
	"errors"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
)

const day = time.Hour * 24

func automaticClosure(i *item) (closeAt, body, hold time.Time, why string) {
	if i.PublishedAt == nil && i.DraftUntil != nil && (i.FrozenAt == nil || !i.FrozenAt.Before(*i.DraftUntil)) {
		closeAt = *i.DraftUntil
		return closeAt, closeAt, closeAt.Add(365 * day), "abandoned"
	}
	if i.FrozenAt == nil {
		return
	}
	closeAt = i.FrozenAt.Add(30 * day)
	body = closeAt.Add(90 * day)
	if i.PublishedAt == nil {
		body = closeAt
		if i.DraftUntil != nil && i.DraftUntil.Before(body) {
			body = *i.DraftUntil
		}
	}
	return closeAt, body, closeAt.Add(365 * day), "owner_lost"
}

type loss struct {
	at                time.Time
	order             int64
	slot, ref, reason string
}

func lossPriority(slot string) int {
	switch slot {
	case "O":
		return 0
	case "L":
		return 1
	case "file":
		return 8
	}
	if len(slot) == 2 && slot[0] == 'R' {
		return int(slot[1]-'0') + 1
	}
	return 9
}
func lossEarlier(a, b loss) bool {
	if !a.at.Equal(b.at) {
		return a.at.Before(b.at)
	}
	if a.order != b.order {
		return a.order < b.order
	}
	if p, q := lossPriority(a.slot), lossPriority(b.slot); p != q {
		return p < q
	}
	return a.ref < b.ref
}

func (c *command) losses(i *item) ([]loss, error) {
	rows, e := c.tx.Query(c.ctx, `SELECT t.id::text,t.slot,x.effective_at,x.fact_order,x.reason FROM work_terms t
 LEFT JOIN work_accounts a ON a.user_id=t.user_id AND a.epoch=t.epoch AND a.eligible AND NOT a.erased
 LEFT JOIN work_invalidations x ON x.user_id=t.user_id AND x.epoch=t.epoch
 WHERE t.item_id=$1 AND t.ended_at IS NULL AND a.user_id IS NULL`, i.ID)
	if e != nil {
		return nil, e
	}
	var out []loss
	for rows.Next() {
		var x loss
		if e = rows.Scan(&x.ref, &x.slot, &x.at, &x.order, &x.reason); e != nil {
			rows.Close()
			return nil, e
		}
		out = append(out, x)
	}
	if e = rows.Err(); e != nil {
		return nil, e
	}
	if i.State == "review" {
		proofs, err := requiredInvalidations(c, i)
		if err != nil {
			return nil, err
		}
		out = append(out, proofs...)
		files, err := fileInvalidations(c, i)
		if err != nil {
			if p := knownProblem(err); len(out) == 0 || p == nil || p.reason != "file_storage_unavailable" {
				return nil, err
			}
		}
		out = append(out, files...)
	}
	if len(out) > 1 {
		batches := make(map[int64]time.Time, len(out))
		for _, x := range out {
			if x.order > 0 && x.at.After(batches[x.order]) {
				batches[x.order] = x.at
			}
		}
		for n, x := range out {
			if at, ok := batches[x.order]; ok {
				out[n].at = at
			}
		}
	}
	sort.Slice(out, func(l, r int) bool { return lossEarlier(out[l], out[r]) })
	return out, nil
}
func (c *command) endTerm(i *item, termID, slot, reason string) error {
	if err := c.bump(i); err != nil {
		return err
	}
	row, err := c.tx.Exec(c.ctx, `UPDATE work_terms SET ended_at=$3,to_seq=$4,reason=$5,version=2 WHERE item_id=$1 AND id=$2 AND ended_at IS NULL`, i.ID, termID, c.now, i.Revision, reason)
	if err != nil {
		return err
	}
	if row.RowsAffected() != 1 {
		return fail(409, "role_conflict")
	}
	if e := c.reloadTerms(i); e != nil {
		return e
	}
	if i.ClosedAt != nil {
		return nil
	}
	if slot == "O" {
		if err = c.closePending(i, "owner_lost", "frozen"); err != nil {
			return err
		}
		i.Frozen = true
		now := c.now
		i.FrozenAt = &now
		_, body, hold, _ := automaticClosure(i)
		i.BodyUntil = &body
		i.HoldUntil = &hold
		_, err = c.tx.Exec(c.ctx, `UPDATE work_items SET frozen_at=$2,body_until=$3,hold_until=$4 WHERE id=$1`, i.ID, c.now, body, hold)
		return err
	}
	if _, err = c.tx.Exec(c.ctx, `UPDATE work_offers SET stage='role_conflict',version=version+1,closed_at=$3,token_digest=NULL,check_code=NULL,handover=NULL
 WHERE item_id=$1 AND incumbent=$2 AND closed_at IS NULL`, i.ID, termID, c.now); err != nil {
		return err
	}
	if _, err = c.tx.Exec(c.ctx, `DELETE FROM work_previews WHERE item_id=$1`, i.ID); err != nil {
		return err
	}
	voidReason := "reviewer_ended"
	if slot == "L" {
		if err = c.closeBlockers(i, "lead_ended"); err != nil {
			return err
		}
		voidReason = "lead_ended"
	}
	if i.State == "review" {
		return c.voidReview(i, voidReason)
	}
	return c.reflectAssignment(i)
}

func (c *command) cancelAt(i *item, at, body, hold time.Time, reason string) error {
	prior := c.now
	c.now = at
	defer func() { c.now = prior }()
	void := "item_canceled"
	if reason == "governance_closed" {
		void = reason
	}
	if err := c.closePending(i, void, "canceled"); err != nil {
		return err
	}
	if err := c.bump(i); err != nil {
		return err
	}
	i.State = "canceled"
	i.ClosedAt = &at
	i.BodyUntil = &body
	i.HoldUntil = &hold
	i.Closure = reason
	_, err := c.tx.Exec(c.ctx, `UPDATE work_items SET state='canceled',closed_at=$2,body_until=$3,hold_until=$4,closure=$5 WHERE id=$1`, i.ID, at, body, hold, reason)
	return err
}

func (c *command) normalize(i *item) error {
	losses, err := c.losses(i)
	if err != nil {
		return err
	}
	current := c.now
	before := i.Revision
	for _, x := range losses {
		if x.at.After(current) {
			return fail(503, "clock_unavailable")
		}
		if i.ClosedAt == nil && i.State == "draft" && i.FrozenAt == nil && reached(x.at, i.DraftUntil) {
			at, b, h, why := automaticClosure(i)
			if err = c.cancelAt(i, at, b, h, why); err != nil {
				return err
			}
		}
		c.now = x.at.UTC()
		if x.slot == "file" || x.slot == "proof" {
			if i.State == "review" {
				err = c.voidReview(i, x.slot+"_unavailable")
			}
		} else {
			err = c.endTerm(i, x.ref, x.slot, x.reason)
		}
		c.now = current
		if err != nil {
			return err
		}
	}
	if i.ClosedAt == nil {
		at, body, hold, why := automaticClosure(i)
		if why != "" && !current.Before(at) {
			if err = c.cancelAt(i, at, body, hold, why); err != nil {
				return err
			}
		}
	}
	if i.ClosedAt == nil {
		tag, e := c.tx.Exec(c.ctx, `WITH stale AS (
 SELECT o.id, CASE WHEN o.expires_at<=$2 THEN 'expired' WHEN o.invite_epoch<>$3 OR m.mode<>'on' THEN 'mode_closed' ELSE 'account_lost' END AS ending
 FROM work_offers o CROSS JOIN work_mode m WHERE m.singleton AND o.item_id=$1 AND o.closed_at IS NULL AND (o.expires_at<=$2 OR o.invite_epoch<>$3 OR m.mode<>'on'
 OR (o.applicant_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM work_accounts a WHERE a.user_id=o.applicant_id AND a.epoch=o.applicant_epoch AND a.eligible))))
 UPDATE work_offers o SET stage=s.ending,closed_at=LEAST($2,o.expires_at),version=o.version+1,token_digest=NULL,check_code=NULL,handover=NULL
 FROM stale s WHERE o.id=s.id`, i.ID, current, c.inviteEpoch)
		if e != nil {
			return e
		}
		if tag.RowsAffected() > 0 {
			if err = c.bump(i); err != nil {
				return err
			}
		}
	}
	if i.Revision != before {
		c.normalized = true
		if c.normalizedIDs == nil {
			c.normalizedIDs = map[string]bool{}
		}
		c.normalizedIDs[i.ID] = true
	}
	return c.enforceRetention(i)
}

func (c *command) enforceRetention(i *item) error {
	body, final := reached(c.now, i.BodyUntil) && i.ClearedAt == nil, reached(c.now, i.HoldUntil)
	if !body && !final {
		return nil
	}
	desk, err := deskRetirementFor(c, i.ID, final)
	if err != nil {
		return err
	}
	if body {
		if err := c.clearBody(i); err != nil {
			return err
		}
	}
	if final {
		if err := c.onItem(i, "expired"); err != nil {
			return err
		}
		if _, err := c.tx.Exec(c.ctx, `DELETE FROM work_operations WHERE item_id=$1`, i.ID); err != nil {
			return err
		}
		if _, err := c.tx.Exec(c.ctx, `DELETE FROM work_items WHERE id=$1`, i.ID); err != nil {
			return err
		}
		delete(c.changed, i.ID)
		delete(c.loaded, i.ID)
	}
	return desk.clear(c, i.ID)
}

func (c *command) clearBody(i *item) error {
	if err := c.onItem(i, "body_removed"); err != nil {
		return err
	}
	for _, sql := range []string{
		`DELETE FROM work_previews WHERE item_id=$1`,
		`DELETE FROM work_sources WHERE item_id=$1`,
		`DELETE FROM work_offers WHERE item_id=$1`,
		`DELETE FROM work_blockers WHERE item_id=$1`,
		`DELETE FROM work_events WHERE item_id=$1`,
		`DELETE FROM work_operations WHERE item_id=$1 AND kind NOT IN ('access.end','term.end','item.cancel')`,
		`UPDATE work_creations SET initial_fingerprint=NULL WHERE item_id=$1`,
		`UPDATE work_deliveries SET summary=NULL,findings=NULL,source_fact=NULL,files=NULL,contributions=NULL,brief_ref=NULL,manifest_ref=NULL WHERE item_id=$1`,
		`UPDATE work_decisions SET criterion_ids=NULL,reason=NULL WHERE item_id=$1`,
		`UPDATE review_votes v SET criterion_ids=NULL,reason=NULL FROM review_rounds r WHERE r.id=v.round_id AND r.item_id=$1`,
		`UPDATE review_rounds SET round_ref='',set_ref='' WHERE item_id=$1`,
		`DELETE FROM work_usage WHERE item_id=$1`,
		`UPDATE work_items SET brief=NULL,brief_ref=NULL,extensions='{}',due_at=NULL,cleared_at=clock_timestamp() WHERE id=$1`,
	} {
		if _, e := c.tx.Exec(c.ctx, sql, i.ID); e != nil {
			return e
		}
	}
	if _, e := c.tx.Exec(c.ctx, `INSERT INTO work_deletion_jobs(medium,completed_at,receipt) VALUES ('authority',clock_timestamp(),'deleted')`); e != nil {
		return e
	}
	i.ClearedAt = &c.now
	i.Brief = nil
	i.BriefRef = ""
	i.Extensions = M{}
	return nil
}
func (c *command) governanceClose(i *item, eraseProof bool) error {
	at := c.now
	if i.ClosedAt == nil {
		if err := c.cancelAt(i, at, at, at.Add(365*day), "governance_closed"); err != nil {
			return err
		}
	}
	if i.BodyUntil == nil || i.BodyUntil.After(at) {
		i.BodyUntil = &at
	}
	if eraseProof {
		i.HoldUntil = &at
	}
	if _, err := c.tx.Exec(c.ctx, "UPDATE work_items SET body_until=$2,hold_until=$3 WHERE id=$1", i.ID, i.BodyUntil, i.HoldUntil); err != nil {
		return err
	}
	if e := c.enforceRetention(i); e != nil {
		return e
	}
	return c.finishChanges()
}

func (c *command) sweep() error {
	rows, err := c.tx.Query(c.ctx, `SELECT DISTINCT i.id::text FROM work_items i
 WHERE (i.frozen_at IS NOT NULL AND i.closed_at IS NULL AND i.frozen_at+interval '720 hours'<=$1)
 OR (i.state='draft' AND i.frozen_at IS NULL AND i.draft_until<=$1)
 OR (i.body_until<=$1 AND i.cleared_at IS NULL) OR i.hold_until<=$1
 OR EXISTS(SELECT 1 FROM work_terms t JOIN work_invalidations v ON t.user_id=v.user_id AND t.epoch=v.epoch WHERE t.item_id=i.id AND t.ended_at IS NULL)
 OR EXISTS(SELECT 1 FROM work_offers o WHERE o.item_id=i.id AND o.closed_at IS NULL AND (o.expires_at<=$1 OR o.invite_epoch<>$2 OR EXISTS(
 SELECT 1 FROM work_invalidations v WHERE v.user_id=o.applicant_id AND v.epoch=o.applicant_epoch)))
 ORDER BY 1 LIMIT 64`, c.now, c.inviteEpoch)
	if err != nil {
		return err
	}
	ids, e := pgx.CollectRows(rows, pgx.RowTo[string])
	if e != nil {
		return e
	}
	for _, s := range ids {
		if _, e = c.item(s); e != nil && !errors.Is(e, pgx.ErrNoRows) {
			if p := knownProblem(e); p == nil || p.status != 404 {
				return e
			}
		}
	}
	for _, sql := range []string{
		`DELETE FROM work_operations WHERE op_ref IN (SELECT op_ref FROM work_operations WHERE retain_until<=$1 ORDER BY op_ref LIMIT 500)`,
		`DELETE FROM work_creations WHERE create_id IN (SELECT create_id FROM work_creations WHERE item_id IS NULL AND deadline<=$1 LIMIT 500)`,
		`DELETE FROM work_snapshots WHERE id IN (SELECT id FROM work_snapshots WHERE expires_at<=$1 LIMIT 500)`,
		`DELETE FROM work_run_origins WHERE run_id IN (SELECT run_id FROM work_run_origins WHERE expires_at<=$1 LIMIT 500)`,
		`DELETE FROM work_previews WHERE id IN (SELECT id FROM work_previews WHERE expires_at<=$1 LIMIT 500)`,
		`DELETE FROM work_offers WHERE id IN (SELECT id FROM work_offers WHERE closed_at<=$1::timestamptz-interval '720 hours' AND stage<>'accepted' LIMIT 500)`,
		`DELETE FROM work_limits WHERE id IN (SELECT id FROM work_limits WHERE at<=$1::timestamptz-interval '1 hour' LIMIT 500)`,
		`UPDATE work_operations SET state='closed_unused',reason='expired' WHERE state='open' AND op_ref IN (SELECT op_ref FROM work_operations WHERE state='open' AND admit_until<=$1 LIMIT 500 FOR UPDATE SKIP LOCKED)`,
	} {
		if _, e = c.tx.Exec(c.ctx, sql, c.now); e != nil {
			return e
		}
	}
	return nil
}
