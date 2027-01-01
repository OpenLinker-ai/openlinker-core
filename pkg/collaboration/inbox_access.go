package collaboration

import (
	"errors"

	"github.com/jackc/pgx/v5"
)

func init() {
	addRead("/actions", "", inboxActions)
	addRead("/preferences/:subject", "", inboxGetPreference)
	addRead("/notices", "notices", inboxNotices)
	addRead("/notices/:notice_id", "notices", inboxNotice)
	addRead("/notices/:notice_id/target", "notices", inboxTarget)
	addAction("preference.set", "PUT", "/preferences/:subject", 200, "P", "", inboxSetPreference)
	addAction("notice.read", "POST", "/notices/:notice_id/read", 200, "N", "notices", inboxRead)
	addAction("notice.range", "POST", "/notices/read-through", 200, "N", "notices", inboxRange)
	addGuard("preference.set", inboxPreferenceGuard)
	addGuard("notice.read", inboxNoticeGuard)
	addGuard("notice.range", inboxRangeGuard)
	allowDrain("preference.set", "notice.read", "notice.range")
	onChange(func(c *command, i *item, event string) error { return inboxProject(c, i.ID, event) })
	onMode(inboxMode)
	onTick(inboxTick)
}

func (c *command) archived(itemID string) (bool, error) {
	var archived bool
	err := c.tx.QueryRow(c.ctx, `SELECT EXISTS(
        SELECT 1 FROM work_archives a JOIN work_items i ON i.id=a.item_id
        JOIN work_accounts u ON u.user_id=a.user_id AND u.epoch=a.epoch AND u.eligible
        JOIN work_terms t ON t.item_id=a.item_id AND t.user_id=a.user_id AND t.epoch=a.epoch AND t.ended_at IS NULL
        WHERE a.user_id=$1 AND a.epoch=$2 AND a.item_id=$3 AND a.archived AND i.closed_at IS NOT NULL
          AND (i.hold_until IS NULL OR i.hold_until>$4))`, c.actor, c.epoch, itemID, c.now).Scan(&archived)
	return archived, err
}

func inboxIDs(c *command, sql string, args ...any) ([]string, error) {
	rows, err := c.tx.Query(c.ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func inboxLockItems(c *command, items []string) error {
	if len(items) == 0 {
		return nil
	}
	if _, err := c.tx.Exec(c.ctx, `SELECT id FROM work_items WHERE id=ANY($1::uuid[]) ORDER BY id FOR UPDATE`, items); err != nil {
		return err
	}
	if _, err := c.tx.Exec(c.ctx, `
        SELECT a.user_id FROM work_accounts a WHERE a.user_id IN (
            SELECT user_id FROM work_terms WHERE item_id=ANY($1::uuid[]) AND ended_at IS NULL
            UNION SELECT applicant_id FROM work_offers WHERE item_id=ANY($1::uuid[]) AND closed_at IS NULL
        ) ORDER BY a.user_id FOR SHARE`, items); err != nil {
		return err
	}
	return c.resample()
}

const inboxReviewFileDeadline = `(
    SELECT min(LEAST(f.expires_at, CASE WHEN f.availability IN ('missing','revoked') THEN f.unavailable_at END))
    FROM work_delivery_files b JOIN work_files f ON f.item_id=b.item_id AND f.id=b.file_id
    WHERE b.item_id=q.item_id AND b.delivery_id=q.delivery_id)`

const inboxPendingFileDeadline = `(SELECT ` + inboxReviewFileDeadline + `
    FROM work_reviews q WHERE q.item_id=i.id AND q.status='pending')`

const inboxReviewNeedsParts = `(EXISTS (SELECT 1 FROM part_children WHERE child_id=e.item_id)
    OR EXISTS (SELECT 1 FROM part_delivery_authors WHERE item_id=e.item_id AND delivery_id=e.delivery_id))`

func inboxRefresh(c *command, code string) error {
	ids, err := inboxIDs(c, `
        SELECT i.id::text FROM work_items i
        WHERE i.closed_at IS NULL AND i.frozen_at IS NULL AND i.state<>'draft' AND ($3='' OR i.item_code=$3)
        AND (EXISTS(SELECT 1 FROM work_terms t WHERE t.item_id=i.id AND t.user_id=$1 AND t.epoch=$2 AND t.ended_at IS NULL)
            OR ($3='' AND EXISTS(SELECT 1 FROM work_offers o WHERE o.item_id=i.id AND o.applicant_id=$1
                AND o.applicant_epoch=$2 AND o.closed_at IS NULL)))
        AND (NOT EXISTS (SELECT 1 FROM work_inbox_seats s WHERE s.item_id=i.id)
            OR (i.state='review' AND `+inboxPendingFileDeadline+`<=$4)
            OR EXISTS (SELECT 1 FROM work_terms t LEFT JOIN work_accounts a ON a.user_id=t.user_id AND a.epoch=t.epoch AND a.eligible
                WHERE t.item_id=i.id AND t.ended_at IS NULL AND a.user_id IS NULL)
            OR EXISTS (SELECT 1 FROM work_offers o LEFT JOIN work_accounts a ON a.user_id=o.applicant_id AND a.epoch=o.applicant_epoch AND a.eligible
                WHERE o.item_id=i.id AND o.closed_at IS NULL AND (o.expires_at<=$4 OR o.invite_epoch<>$5 OR
                    (o.applicant_id IS NOT NULL AND a.user_id IS NULL))))
        ORDER BY i.id LIMIT $6`, c.actor, c.epoch, code, c.now, c.inviteEpoch, inboxMaxRefs+1)
	if err != nil {
		return err
	}
	if len(ids) > inboxMaxRefs {
		return fail(422, "narrow_scope")
	}
	if err = inboxLockItems(c, ids); err != nil {
		return err
	}
	for _, itemID := range ids {
		if err = inboxProject(c, itemID, "normalized"); err != nil {
			return err
		}
	}
	return nil
}

const inboxJoins = `
    JOIN work_items i ON i.id=e.item_id
    LEFT JOIN work_terms t ON t.item_id=e.item_id AND t.id=e.term_id AND t.epoch=e.epoch
        AND t.user_id=e.user_id AND t.ended_at IS NULL
    LEFT JOIN work_offers o ON e.kind IN ('accept_offer','verify_offer') AND o.item_id=e.item_id
        AND o.id=e.source_id AND o.slot=e.slot AND o.invite_epoch=@invite AND o.closed_at IS NULL AND o.expires_at>@now
        AND EXISTS (SELECT 1 FROM work_terms own WHERE own.item_id=o.item_id AND own.id=o.owner_term
            AND own.slot='O' AND own.ended_at IS NULL)
        AND o.incumbent IS NOT DISTINCT FROM (SELECT seat.id FROM work_terms seat
            JOIN work_accounts account ON account.user_id=seat.user_id AND account.epoch=seat.epoch AND account.eligible
            WHERE seat.item_id=o.item_id AND seat.slot=o.slot AND seat.ended_at IS NULL)
        AND NOT EXISTS (SELECT 1 FROM work_terms prior WHERE prior.item_id=o.item_id AND prior.user_id=o.applicant_id
            AND (prior.ended_at IS NULL OR (o.slot<>'L' AND prior.slot='L')))
`

const inboxReviewersReady = `i.reviewer_count=(SELECT count(*) FROM work_terms reviewer
    JOIN work_accounts ar ON ar.user_id=reviewer.user_id AND ar.epoch=reviewer.epoch AND ar.eligible
    WHERE reviewer.item_id=i.id AND reviewer.slot LIKE 'R%' AND reviewer.ended_at IS NULL)`

const inboxVisible = `
    e.user_id=@actor AND e.epoch=@epoch AND @mode IN ('on','drain')
    AND EXISTS (SELECT FROM work_accounts a WHERE a.user_id=@actor AND a.epoch=@epoch AND a.eligible)
    AND i.frozen_at IS NULL AND i.cleared_at IS NULL AND (i.body_until IS NULL OR i.body_until>@now)
    AND (i.hold_until IS NULL OR i.hold_until>@now) AND (e.hard_until IS NULL OR e.hard_until>@now)
    AND (e.expires_at IS NULL OR (e.available_since<=@now AND e.expires_at>@now))
    AND (i.closed_at IS NOT NULL OR t.slot='O' OR (
        SELECT true FROM work_terms own JOIN work_accounts current_owner ON current_owner.user_id=own.user_id
            AND current_owner.epoch=own.epoch AND current_owner.eligible
        WHERE own.item_id=i.id AND own.slot='O' AND own.ended_at IS NULL LIMIT 1) IS TRUE)
    AND (e.delivery_id IS NULL OR EXISTS (SELECT 1 FROM work_recipients r
        WHERE r.item_id=i.id AND r.delivery_id=e.delivery_id AND r.term_id=e.term_id))
    AND (e.kind='accept_offer' OR t.id IS NOT NULL)
    AND CASE
        WHEN e.kind='accept_offer' THEN @mode='on' AND i.state IN ('open','working') AND o.stage='verified'
            AND o.applicant_id=e.user_id AND o.applicant_epoch=e.epoch
            AND (o.slot<>'L' OR o.incumbent IS NULL OR ` + inboxReviewersReady + `)
        WHEN e.kind='verify_offer' THEN @mode='on' AND i.state IN ('open','working') AND o.stage='applied'
            AND o.owner_term=t.id AND EXISTS (SELECT 1 FROM work_accounts au WHERE au.user_id=o.applicant_id
                AND au.epoch=o.applicant_epoch AND au.eligible)
        WHEN e.kind='fill_seat' THEN @mode='on' AND t.slot='O' AND i.closed_at IS NULL AND EXISTS(
            SELECT 1 FROM work_inbox_seats s WHERE s.item_id=e.item_id AND s.slot=e.slot AND s.needs_attention)
        WHEN e.kind='review' THEN i.state='review' AND (i.reviewer_count=1 OR @consensus)
            AND EXISTS (SELECT 1 FROM work_reviews q WHERE q.item_id=e.item_id AND q.id=e.source_id AND q.status='pending'
                AND COALESCE(` + inboxReviewFileDeadline + `>@now,true)
                AND NOT EXISTS (SELECT 1 FROM review_rounds r JOIN review_votes v ON v.round_id=r.id
                    WHERE r.review_id=q.id AND v.seat_term=e.term_id))
            AND NOT EXISTS (SELECT 1 FROM work_recipients x JOIN work_terms u ON u.id=x.term_id
                LEFT JOIN work_accounts au ON au.user_id=u.user_id AND au.epoch=u.epoch AND au.eligible
                WHERE x.delivery_id=e.delivery_id AND (u.ended_at IS NOT NULL OR au.user_id IS NULL))
        WHEN e.kind IN ('answer','check_answer','follow_up') THEN i.state='working' AND EXISTS(
            SELECT 1 FROM work_blockers b JOIN work_terms l ON l.id=b.lead_term AND l.ended_at IS NULL
            JOIN work_accounts la ON la.user_id=l.user_id AND la.epoch=l.epoch AND la.eligible
            WHERE b.item_id=e.item_id AND b.id=e.source_id AND (
                (e.kind='answer' AND b.owner_term=e.term_id AND b.state='open' AND b.mode='ask_owner') OR
                (e.kind='check_answer' AND b.lead_term=e.term_id AND b.state='answered') OR
                (e.kind='follow_up' AND b.lead_term=e.term_id AND b.mode='record' AND b.state='open')))
        WHEN e.kind IN ('prepare','revise') THEN t.slot='L' AND i.closed_at IS NULL AND i.state IN ('working','review')
        WHEN e.kind='draft_expiring' THEN i.state='draft' AND t.slot='O' AND i.draft_until>@now
        WHEN e.kind='inactive' THEN i.state IN ('open','working','review')
        WHEN e.kind='accepted' THEN i.state='accepted' AND e.delivery_id=i.accepted_delivery_id
        WHEN e.kind='canceled' THEN i.state='canceled'
        WHEN e.kind IN ('assigned','submitted','changes_requested') THEN true
        ELSE false END`

func inboxArgs(c *command) pgx.NamedArgs {
	return pgx.NamedArgs{"actor": c.actor, "epoch": c.epoch, "now": c.now, "mode": c.mode, "invite": c.inviteEpoch, "consensus": c.feature("consensus") != "disabled"}
}

func inboxEntryTarget(e inboxEntry) M {
	switch e.kind {
	case "accept_offer":
		return M{"type": "offer", "offer_id": e.source}
	case "answer", "check_answer", "follow_up":
		return M{"type": "blocker", "item_id": e.item, "blocker_id": e.source}
	case "review":
		if e.roundID != "" {
			return M{"type": "round", "item_id": e.item, "round_id": e.roundID}
		}
		return M{"type": "review", "item_id": e.item, "review_id": e.source}
	case "submitted", "changes_requested", "accepted":
		return M{"type": "delivery", "item_id": e.item, "delivery_id": e.delivery}
	default:
		return M{"type": "item", "item_id": e.item}
	}
}

func inboxAllowed(c *command, e inboxEntry, child childActionScope) []string {
	allowed := []string{}
	switch e.kind {
	case "accept_offer":
		if child.canInvite() {
			allowed = []string{"offer.accept", "offer.decline"}
		}
	case "verify_offer":
		if child.canInvite() {
			allowed = []string{"offer.verify", "offer.revoke"}
		}
	case "fill_seat":
		if child.canInvite() && (!e.child || e.slot == "L") {
			allowed = append(allowed, "offer.issue")
		}
		if !child.disabled && e.canTake {
			allowed = append(allowed, "seat.take")
		}
	case "answer":
		if child.canWork() {
			allowed = []string{"blocker.answer"}
		}
	case "follow_up", "check_answer":
		if child.canWork() {
			allowed = []string{"blocker.resolve"}
		}
	case "review":
		if child.disabled || !e.canDecide {
			break
		}
		allowed = []string{"review.decide"}
		if e.round {
			allowed = []string{"round.vote"}
		}
	case "prepare", "revise":
		if !child.canWork() {
			break
		}
		if e.canPreview && c.enabled(actions["delivery.preview"]) {
			allowed = append(allowed, "delivery.preview")
		}
		if c.enabled(actions["blocker.open"]) {
			allowed = append(allowed, "blocker.open")
		}
	}
	return allowed
}

func inboxActionView(c *command, e inboxEntry, child childActionScope) M {
	var until any
	if e.snoozed(c.now) {
		until = e.snoozeEnd
	}
	return M{"action_id": e.id, "kind": e.kind, "slot": e.slot, "subject_ref": inboxEntryTarget(e),
		"available_since": e.since, "hard_until": inboxNullable(e.hard), "due_at": inboxNullable(e.due),
		"allowed_actions": inboxAllowed(c, e, child), "snoozed_until": until, "preference_version": e.version}
}

func inboxAction(c *command, ref string, lock bool) (inboxEntry, error) {
	if !isID(ref) {
		return inboxEntry{}, fail(404, "unavailable")
	}
	args := inboxArgs(c)
	args["ref"] = ref
	suffix := ""
	if lock {
		suffix = " FOR UPDATE OF e"
	}
	e, err := inboxScanEntry(c.tx.QueryRow(c.ctx, `SELECT `+inboxColumns+` FROM work_inbox_entries e `+inboxJoins+`
        WHERE e.id=@ref AND e.expires_at IS NULL AND `+inboxVisible+suffix, args))
	if errors.Is(err, pgx.ErrNoRows) {
		return e, fail(404, "unavailable")
	}
	return e, err
}

const inboxListFields = `,i.item_code,i.reviewer_count>1,
            COALESCE(CASE WHEN e.kind='review' THEN (SELECT r.id::text FROM review_rounds r WHERE r.item_id=e.item_id AND r.review_id=e.source_id) END,''),
            ch.child_id IS NOT NULL,
            e.kind='fill_seat' AND e.slot LIKE 'R%' AND i.policy='assignable' AND NOT EXISTS(
                SELECT 1 FROM work_terms x WHERE x.item_id=i.id AND x.user_id=e.user_id AND
                (x.slot='L' OR (x.slot LIKE 'R%' AND x.ended_at IS NULL))),
            e.kind='review' AND (@parts OR NOT ` + inboxReviewNeedsParts + `) AND NOT EXISTS (
                SELECT 1 FROM work_delivery_files b JOIN work_files f ON f.item_id=b.item_id AND f.id=b.file_id
                WHERE b.item_id=e.item_id AND b.delivery_id=e.delivery_id AND (NOT @files OR f.status<>'bound'
                    OR f.availability<>'available' OR f.released_at IS NOT NULL OR f.scanned_at IS NULL OR f.scan_version<>@scan)),
            e.kind IN ('prepare','revise') AND (i.reviewer_count=1 OR @consensus) AND ` + inboxReviewersReady + ``

func inboxActions(c *command) (M, error) {
	q, ok := parseInboxQuery(c.query, false)
	if !ok {
		return nil, fail(422, "invalid_filter")
	}
	if err := inboxRefresh(c, q.code); err != nil {
		return nil, err
	}
	args := inboxArgs(c)
	args["code"], args["view"], args["budget"] = q.code, q.view, inboxMaxRefs+1
	args["start"], args["until"] = inboxNullable(q.from), inboxNullable(q.until)
	args["parts"], args["files"], args["scan"] = c.feature("parts") != "disabled", c.feature("files") != "disabled", fileScanPolicy
	rows, err := c.tx.Query(c.ctx, `
        SELECT `+inboxColumns+inboxListFields+`
        FROM work_inbox_entries e `+inboxJoins+`
        LEFT JOIN part_children ch ON ch.child_id=i.id
        WHERE e.expires_at IS NULL AND (@code='' OR (i.item_code=@code AND e.kind<>'accept_offer'))
            AND (@start::timestamptz IS NULL OR e.available_since>=@start)
            AND (@until::timestamptz IS NULL OR e.available_since<@until)
            AND (@view<>'verify' OR e.kind='verify_offer') AND (@view<>'offers' OR e.kind='accept_offer')
            AND `+inboxVisible+` LIMIT @budget`, args)
	if err != nil {
		return nil, err
	}
	entries, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (inboxEntry, error) {
		var code, roundID string
		var round, child, take, decide, preview bool
		e, err := inboxScanEntry(row, &code, &round, &roundID, &child, &take, &decide, &preview)
		e.code, e.round, e.roundID = code, round, roundID
		e.child, e.canTake, e.canDecide, e.canPreview = child, take, decide, preview
		return e, err
	})
	if err != nil {
		return nil, err
	}
	if len(entries) > inboxMaxRefs {
		return nil, fail(422, "narrow_scope")
	}
	refs, counts := inboxGroupActions(entries, q, c.now)
	byID := make(map[string]inboxEntry, len(entries))
	for _, e := range entries {
		byID[e.id] = e
	}
	result, page, err := inboxPage(c, q, refs, false, 0)
	if err != nil {
		return nil, err
	}
	groups := make([]M, 0, len(page))
	for _, ids := range page {
		first := byID[ids[0]]
		var child childActionScope
		if first.child {
			i, err := c.item(first.item)
			if err != nil {
				return nil, err
			}
			child, err = c.childActions(i)
			if err != nil {
				return nil, err
			}
		}
		group := M{"group_ref": first.group(), "item_id": first.item, "item_code": first.code, "offer_id": nil}
		if first.kind == "accept_offer" {
			group["item_id"], group["item_code"], group["offer_id"] = nil, nil, first.source
		}
		actions := make([]M, 0, len(ids))
		for _, ref := range ids {
			entry := byID[ref]
			if entry.canPreview {
				busy, err := flowBlocked(c, entry.item)
				if err != nil {
					return nil, err
				}
				entry.canPreview = !busy
			}
			actions = append(actions, inboxActionView(c, entry, child))
		}
		group["actions"] = actions
		groups = append(groups, group)
	}
	result["items"] = groups
	result["unresolved_groups"], result["visible_groups"], result["visible_actions"] = counts.unresolvedGroups, counts.visibleGroups, counts.visibleActions
	result["snoozed_groups"], result["snoozed_actions"] = counts.snoozedGroups, counts.snoozedActions
	return result, nil
}
