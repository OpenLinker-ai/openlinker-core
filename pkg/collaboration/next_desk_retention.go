package collaboration

type deskRetirement struct {
	enabled, preferences, handover bool
	users, keys                    []string
}

func deskRetirementFor(c *command, itemID string, final bool) (deskRetirement, error) {
	var d deskRetirement
	var checks bool
	err := c.tx.QueryRow(c.ctx, `SELECT to_regclass('public.work_desk_occurrences') IS NOT NULL,
 to_regclass('public.work_next_notices') IS NOT NULL,to_regclass('public.work_handover_fences') IS NOT NULL,
 to_regclass('public.work_check_groups') IS NOT NULL`).Scan(&d.enabled, &d.preferences, &d.handover, &checks)
	if err != nil || !d.enabled {
		return d, err
	}
	if d.handover && final {
		d.users, err = inboxIDs(c, `SELECT DISTINCT user_id::text FROM work_terms WHERE item_id=$1`, itemID)
		if err != nil {
			return d, err
		}
	}
	query := `SELECT $1::uuid::text UNION ALL SELECT id::text FROM work_flows WHERE item_id=$1
 UNION ALL SELECT id::text FROM inclusions WHERE item_id=$1
 UNION ALL SELECT op_ref::text FROM work_operations WHERE item_id=$1
 UNION ALL SELECT op_ref::text FROM work_next_operations WHERE item_id=$1`
	if checks {
		query += ` UNION ALL SELECT id::text FROM work_check_groups WHERE item_id=$1`
	}
	d.keys, err = inboxIDs(c, query, itemID)
	return d, err
}

func (d deskRetirement) clear(c *command, itemID string) error {
	if _, err := c.tx.Exec(c.ctx, `DELETE FROM work_limits WHERE scope='invitation.item' AND subject=$1`, itemID); err != nil || !d.enabled {
		return err
	}
	if len(d.users) > 0 {
		if _, err := c.tx.Exec(c.ctx, `DELETE FROM work_handover_fences f WHERE f.user_id=ANY($1::uuid[])
 AND NOT EXISTS(SELECT FROM work_terms t WHERE t.user_id=f.user_id AND t.epoch=f.epoch)`, d.users); err != nil {
			return err
		}
	}
	return deskClearHistory(c, []string{itemID}, d.keys, d.preferences)
}

func deskClearHistory(c *command, items, keys []string, preferences bool) error {
	queries := []string{
		`DELETE FROM work_desk_changes x USING work_desk_occurrences d
 WHERE d.item_id=ANY($1::uuid[]) AND d.ended_at IS NOT NULL AND d.action_ref=x.action_ref`,
	}
	if preferences {
		queries = append(queries,
			`DELETE FROM work_next_notices n USING work_desk_occurrences d
 WHERE d.item_id=ANY($1::uuid[]) AND d.ended_at IS NOT NULL AND d.action_ref=n.action_ref`,
			`DELETE FROM work_next_reminders r USING work_desk_occurrences d
 WHERE d.item_id=ANY($1::uuid[]) AND d.ended_at IS NOT NULL AND d.action_ref=r.action_ref
 AND r.created_at<=clock_timestamp()-interval '24 hours'`)
	}
	queries = append(queries, `DELETE FROM work_desk_occurrences WHERE item_id=ANY($1::uuid[]) AND ended_at IS NOT NULL`)
	for _, stmt := range queries {
		if _, err := c.tx.Exec(c.ctx, stmt, items); err != nil {
			return err
		}
	}
	for _, stmt := range []string{
		`DELETE FROM work_desk_preferences WHERE source_key=ANY($1::text[])`,
		`DELETE FROM work_desk_refs WHERE source_key=ANY($1::text[])`,
		`UPDATE work_desk_pages p SET after_key=coalesce((
 SELECT max(m->>'k') FROM jsonb_array_elements(s.members) m
 WHERE m->>'s'=p.source AND m->>'k'<p.after_key AND NOT (m->>'k'=ANY($1::text[]))),
 '00000000-0000-0000-0000-000000000000')
 FROM work_desk_page_sessions s WHERE p.page_ref=s.page_ref AND p.after_key=ANY($1::text[])`,
		`UPDATE work_desk_page_sessions s SET members=(
 SELECT coalesce(jsonb_agg(CASE WHEN m->>'k'=ANY($1::text[]) THEN '{}'::jsonb ELSE m END ORDER BY pos),'[]')
 FROM jsonb_array_elements(s.members) WITH ORDINALITY el(m,pos)),
 source_fences=(SELECT coalesce(jsonb_object_agg(k,CASE WHEN f->>'after'=ANY($1::text[])
 THEN jsonb_set(f,'{after}',to_jsonb(coalesce((SELECT max(m->>'k') FROM jsonb_array_elements(s.members) m
 WHERE m->>'s'=k AND m->>'k'<f->>'after' AND NOT (m->>'k'=ANY($1::text[]))),'00000000-0000-0000-0000-000000000000')))
 ELSE f END),'{}') FROM jsonb_each(s.source_fences) entry(k,f))
 WHERE EXISTS(SELECT FROM jsonb_array_elements(s.members) m WHERE m->>'k'=ANY($1::text[]))
 OR EXISTS(SELECT FROM jsonb_each(s.source_fences) entry(k,f) WHERE f->>'after'=ANY($1::text[]))`,
	} {
		if _, err := c.tx.Exec(c.ctx, stmt, keys); err != nil {
			return err
		}
	}
	return nil
}

func deskClearOrphans(c *command, preferences, handover bool) error {
	if handover {
		if _, err := c.tx.Exec(c.ctx, `DELETE FROM work_handover_fences WHERE ctid IN (
 SELECT f.ctid FROM work_handover_fences f
 WHERE NOT EXISTS (SELECT FROM work_terms t WHERE t.user_id=f.user_id AND t.epoch=f.epoch)
 ORDER BY f.changed_at LIMIT 500 FOR UPDATE OF f SKIP LOCKED)`); err != nil {
			return err
		}
	}
	items, err := inboxIDs(c, `SELECT DISTINCT x.item_id::text FROM (
 SELECT d.item_id FROM work_desk_occurrences d WHERE d.ended_at IS NOT NULL
 AND NOT EXISTS(SELECT FROM work_items i WHERE i.id=d.item_id AND i.cleared_at IS NULL)
 ORDER BY d.ended_at LIMIT 500 FOR UPDATE OF d SKIP LOCKED) x`)
	if err != nil || len(items) == 0 {
		return err
	}
	return deskClearHistory(c, items, items, preferences)
}
