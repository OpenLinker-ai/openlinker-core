package collaboration

import (
	"errors"

	"github.com/jackc/pgx/v5"
)

func init() {
	onChange(retireNextOperations)
}

func retireNextOperations(c *command, i *item, event string) error {
	if event != "body_removed" && event != "expired" {
		return nil
	}
	if present, err := nextTables(c.ctx, c.tx); err != nil || !present {
		return err
	}
	_, err := c.tx.Exec(c.ctx, `WITH removed AS (
 DELETE FROM public.work_next_operations
 WHERE item_id=$1 OR target->>'item_id'=$1::uuid::text
 RETURNING deployment,user_id,epoch,incarnation,intent_id,window_start,issued_at
 )
 INSERT INTO public.work_next_operations(deployment,user_id,epoch,incarnation,intent_id,
 window_start,issued_at,admit_until,retain_until,state,reason)
 SELECT deployment,user_id,epoch,incarnation,intent_id,window_start,issued_at,
 window_start+interval '24 hours',window_start+interval '24 hours','closed_unused','source_cleared'
 FROM removed WHERE window_start+interval '24 hours'>$2`, i.ID, c.now)
	return err
}

func (c *command) nextOperationSource(o *nextOp, issuing bool) error {
	if o.reason == "source_cleared" {
		return fail(404, "unavailable")
	}
	source := o.item
	if source == "" {
		source = str(o.target, "item_id")
	}
	if source == "" {
		return nil
	}
	if !isID(source) {
		return fail(404, "unavailable")
	}
	sql := `SELECT published_at,draft_until,frozen_at,body_until,hold_until,cleared_at
 FROM public.work_items WHERE id=$1`
	if issuing {
		sql += " FOR SHARE"
	}
	var i item
	err := c.tx.QueryRow(c.ctx, sql, source).Scan(&i.PublishedAt, &i.DraftUntil, &i.FrozenAt, &i.BodyUntil, &i.HoldUntil, &i.ClearedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return fail(404, "unavailable")
	}
	if err != nil {
		return err
	}
	if err = c.resample(); err != nil {
		return err
	}
	_, b, h, why := automaticClosure(&i)
	if i.cleared(c.now) || reached(c.now, i.HoldUntil) || why != "" && (!c.now.Before(b) || !c.now.Before(h)) {
		return fail(404, "unavailable")
	}
	return nil
}
