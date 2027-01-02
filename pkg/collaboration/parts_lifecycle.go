package collaboration

import (
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

func partsEndInclusions(c *command, draftID, state string, at time.Time) error {
	_, err := c.tx.Exec(c.ctx, `UPDATE inclusions SET
		state=CASE WHEN expires_at<=$3 THEN 'expired' ELSE $2 END,version=version+1,disclosure_ref=NULL,
		closed_at=least(expires_at,$3),retire_at=least(expires_at,$3)+interval '720 hours'
		WHERE draft_id=$1 AND closed_at IS NULL AND ($2<>'expired' OR expires_at<=$3)`, draftID, state, at)
	return err
}

func partsSeal(c *command, draftID, state string, at time.Time) error {
	end := "invalidated"
	if state == "consumed" {
		end = state
	}
	if err := partsEndInclusions(c, draftID, end, at); err != nil {
		return err
	}
	if _, err := c.tx.Exec(c.ctx, `DELETE FROM assembly_selections WHERE draft_id=$1`, draftID); err != nil {
		return err
	}
	_, err := c.tx.Exec(c.ctx, `UPDATE assembly_drafts SET state=$2,version=version+1,closed_at=$3,
		draft=NULL,content_ref=NULL,recipient_ref=NULL WHERE id=$1 AND closed_at IS NULL`, draftID, state, at)
	return err
}

func partsDiscardSource(c *command, childID string) error {
	rows, err := c.tx.Query(c.ctx, `SELECT draft_id::text FROM assembly_selections WHERE child_id=$1 ORDER BY draft_id`, childID)
	if err != nil {
		return err
	}
	keys, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, key := range keys {
		if err = partsSeal(c, key, "invalidated", c.now); err != nil {
			return err
		}
	}
	_, err = c.tx.Exec(c.ctx, "DELETE FROM part_candidates WHERE child_id=$1", childID)
	return err
}

func partsStamp(c *command, itemID string) error {
	if itemID == "" || c.changed[itemID] != nil {
		return nil
	}
	var revision int64
	err := c.tx.QueryRow(c.ctx, `WITH changed AS (
		UPDATE work_items SET revision=revision+1,updated_at=$2 WHERE id=$1 AND closed_at IS NULL
		RETURNING id,revision
	) INSERT INTO work_events(item_id,seq,kind,created_at) SELECT id,revision,'part.detached',$2 FROM changed RETURNING seq`,
		itemID, c.now).Scan(&revision)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err == nil && c.loaded[itemID] != nil {
		c.loaded[itemID].Revision = revision
		c.loaded[itemID].UpdatedAt = c.now
	}
	return err
}

func partsUnlink(c *command, childID string, stampedParents map[string]bool) error {
	if err := partsDiscardSource(c, childID); err != nil {
		return err
	}
	var parentID string
	err := c.tx.QueryRow(c.ctx, `WITH old AS (
		DELETE FROM part_links WHERE child_id=$1 RETURNING parent_id,part_id,generation
	) UPDATE work_parts p SET generation=p.generation+1 FROM old
		WHERE p.item_id=old.parent_id AND p.id=old.part_id AND p.generation=old.generation RETURNING p.item_id::text`, childID).Scan(&parentID)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	tag, err := c.tx.Exec(c.ctx, `UPDATE part_children SET state='detached',link_revision=link_revision+1,
		confirmed_term=NULL,confirmation_ref=NULL WHERE child_id=$1 AND state='linked'`, childID)
	if err != nil || tag.RowsAffected() == 0 {
		return err
	}
	if err = c.closeOffers(&item{ID: childID}, "item_closed"); err != nil {
		return err
	}
	if _, err = c.tx.Exec(c.ctx, "DELETE FROM work_previews WHERE item_id=$1 AND used_at IS NULL", childID); err != nil {
		return err
	}
	if err = partsStamp(c, childID); err != nil {
		return err
	}
	if parentID == "" || stampedParents[parentID] {
		return nil
	}
	if stampedParents != nil {
		stampedParents[parentID] = true
	}
	return partsStamp(c, parentID)
}

const partsStaleLink = `
	FROM part_links l JOIN work_items p ON p.id=l.parent_id JOIN work_items ch ON ch.id=l.child_id
	WHERE ($1::uuid IS NULL OR l.parent_id=$1 OR l.child_id=$1)
	AND ($2::boolean OR l.incarnation<>$3 OR l.invite_epoch<>$4
	OR p.state NOT IN ('working','review') OR p.frozen_at IS NOT NULL OR p.cleared_at IS NOT NULL OR p.body_until<=$5
	OR ch.state='canceled' OR ch.frozen_at IS NOT NULL OR ch.cleared_at IS NOT NULL OR ch.body_until<=$5
	OR 3<>(SELECT count(*) FROM work_terms t JOIN work_accounts a
		ON a.user_id=t.user_id AND a.epoch=t.epoch AND a.eligible AND a.pilot AND NOT a.erased
		WHERE t.ended_at IS NULL AND ((t.item_id=l.parent_id AND (t.slot='O' OR t.id=l.coordinator_term))
			OR (t.item_id=l.child_id AND t.slot='O'))))`

func partsRefreshLinks(c *command, scopeID string) error {
	return partsEndLinks(c, scopeID, c.storedPolicy().mode != "on")
}

func partsEndLinks(c *command, scopeID any, all bool) error {
	rows, err := c.tx.Query(c.ctx, "SELECT l.child_id::text"+partsStaleLink+" ORDER BY l.child_id", scopeID, all, c.incarnation, c.inviteEpoch, c.now)
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	stampedParents := make(map[string]bool)
	for _, key := range ids {
		if err = partsUnlink(c, key, stampedParents); err != nil {
			return err
		}
	}
	return nil
}

func partsChange(c *command, i *item, event string) error {
	if ok, err := partsInstalled(c); err != nil || !ok {
		return err
	}
	if event == "body_removed" || event == "expired" {
		if err := partsEndLinks(c, i.ID, true); err != nil {
			return err
		}
		for _, sql := range []string{
			"DELETE FROM work_comments WHERE item_id=$1",
			`DELETE FROM work_operations o USING inclusions k WHERE k.item_id=$1
				AND o.kind IN ('inclusion.agree','inclusion.decline','inclusion.revoke')
				AND o.target->>'inclusion_id'=k.id::text`,
			"DELETE FROM assembly_drafts WHERE item_id=$1",
			"DELETE FROM work_parts WHERE item_id=$1",
			"DELETE FROM part_children WHERE child_id=$1",
		} {
			removed, err := c.tx.Exec(c.ctx, sql, i.ID)
			if err != nil {
				return err
			}
			if removed.RowsAffected() > 0 && c.http != nil && !c.normalizing {
				c.normalized = true
				if c.normalizedIDs == nil {
					c.normalizedIDs = map[string]bool{}
				}
				c.normalizedIDs[i.ID] = true
			}
		}
		return nil
	}
	if err := partsRefreshLinks(c, i.ID); err != nil {
		return err
	}
	if _, err := c.tx.Exec(c.ctx, `DELETE FROM work_comment_mentions m USING work_terms t
		WHERE t.item_id=$1 AND t.id=m.term_id AND t.ended_at IS NOT NULL`, i.ID); err != nil {
		return err
	}
	var candidate, draft bool
	if err := c.tx.QueryRow(c.ctx, `SELECT EXISTS (SELECT 1 FROM part_candidates WHERE child_id=$1),
		EXISTS (SELECT 1 FROM assembly_drafts WHERE item_id=$1 AND closed_at IS NULL)`, i.ID).Scan(&candidate, &draft); err != nil {
		return err
	}
	if candidate {
		source, err := partsSource(c, i.ID)
		if err != nil {
			return err
		}
		if source == nil {
			return partsDiscardSource(c, i.ID)
		}
	}
	if draft {
		_, err := partsOpenDraft(c, i)
		return err
	}
	return nil
}

func partsMode(c *command) error {
	if ok, err := partsInstalled(c); err != nil || !ok {
		return err
	}
	ending := c.mode != "on" || c.feature("parts") == "disabled"
	if err := partsEndLinks(c, nil, ending); err != nil {
		return err
	}
	rows, err := c.tx.Query(c.ctx, `SELECT d.id::text FROM assembly_drafts d JOIN work_items i ON i.id=d.item_id
		WHERE d.closed_at IS NULL AND ($1 OR ($2 AND i.review_mode='unanimous')
		OR ($3 AND jsonb_array_length(d.draft->'extensions'->'files')>0)
		OR (d.draft->>'source_ref' IS NOT NULL AND (NOT $4 OR NOT EXISTS (
			SELECT 1 FROM work_run_origins r WHERE r.source_id::text=d.draft->>'source_ref'
			AND r.incarnation=$5 AND r.expires_at>$6 AND ($7 OR r.basis<>'grant')))))
		ORDER BY d.id FOR UPDATE OF d`, ending, c.feature("consensus") == "disabled",
		c.feature("files") == "disabled", c.sources, c.incarnation, c.now, c.p1Sources)
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, key := range ids {
		if err = partsSeal(c, key, "invalidated", c.now); err != nil {
			return err
		}
	}
	return nil
}

func partsTick(c *command) error {
	if ok, err := partsInstalled(c); err != nil || !ok {
		return err
	}
	task := *c
	task.setPolicy(c.storedPolicy())
	task.changed, task.loaded = nil, nil
	c = &task
	if err := c.resample(); err != nil {
		return err
	}
	rows, err := c.tx.Query(c.ctx, `WITH attached AS (
		SELECT item_id FROM assembly_drafts WHERE closed_at IS NULL AND jsonb_array_length(draft->'extensions'->'files')>0
	) SELECT DISTINCT item_id::text FROM (
		SELECT item_id FROM assembly_drafts WHERE closed_at IS NULL AND expires_at<=$5
		UNION ALL SELECT item_id FROM inclusions WHERE closed_at IS NULL AND expires_at<=$5
		UNION ALL SELECT d.item_id FROM assembly_drafts d WHERE d.closed_at IS NULL AND (
			EXISTS (SELECT 1 FROM work_terms t JOIN work_accounts a ON a.user_id=t.user_id
				WHERE t.item_id=d.item_id AND t.ended_at IS NULL AND a.updated_at>d.edited_at AND a.display_revision>1)
			OR d.draft->>'source_ref' IS NOT NULL AND NOT EXISTS (
				SELECT 1 FROM work_run_origins r JOIN work_terms t ON t.user_id=r.user_id AND t.epoch=r.epoch
				WHERE t.id=d.coordinator_term AND r.source_id::text=d.draft->>'source_ref' AND r.incarnation=$3 AND r.expires_at>$5)
			OR NOT EXISTS (SELECT 1 FROM assembly_selections s WHERE s.draft_id=d.id))
		UNION ALL SELECT l.parent_id`+partsStaleLink+`
		UNION ALL SELECT child_id FROM part_children ch WHERE state='linked'
			AND NOT EXISTS (SELECT 1 FROM part_links WHERE child_id=ch.child_id)
		UNION ALL (SELECT item_id FROM attached ORDER BY item_id LIMIT 8
			OFFSET 8*(floor(extract(epoch FROM $5::timestamptz)/5)::bigint % greatest(1,(SELECT count(*)+7 FROM attached)/8)))
	) due ORDER BY 1 LIMIT 32`, nil, c.mode != "on", c.incarnation, c.inviteEpoch, c.now)
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, key := range ids {
		i, err := c.item(key)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				continue
			}
			if p := knownProblem(err); p != nil && p.status == 404 {
				continue
			}
			return err
		}
		if c.changed[key] == nil {
			if err = partsChange(c, i, "tick"); err != nil {
				return err
			}
		}
		if _, err = partsChildState(c, i); err != nil {
			return err
		}
	}
	if err = c.finishChanges(); err != nil {
		return err
	}
	_, err = c.tx.Exec(c.ctx, `DELETE FROM inclusions WHERE id IN (
		SELECT id FROM inclusions WHERE retire_at<=$1 ORDER BY retire_at,id LIMIT 256 FOR UPDATE SKIP LOCKED)`, c.now)
	return err
}
