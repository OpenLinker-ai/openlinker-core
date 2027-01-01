package collaboration

import (
	"cmp"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
)

func inboxNullable(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t.UTC()
}

func inboxTime(t *time.Time) time.Time {
	if t == nil {
		return time.Time{}
	}
	return t.UTC()
}

func inboxOptional(v string) any {
	if v == "" {
		return nil
	}
	return v
}

func inboxFactsFor(c *command, itemID string) (inboxFacts, error) {
	f := inboxFacts{item: itemID, mode: c.mode, now: c.now, seats: map[string]inboxSeat{}, vacancies: map[string]time.Time{}, noConsensus: c.feature("consensus") == "disabled"}
	var due, closed, body, fileDeadline *time.Time
	err := c.tx.QueryRow(c.ctx, `
        SELECT i.item_code,i.state,i.reviewer_count,i.due_at,i.closed_at,i.body_until,
               i.frozen_at IS NOT NULL OR i.cleared_at IS NOT NULL,COALESCE(b.id,i.id)::text,
               CASE WHEN i.state='draft' THEN COALESCE(i.draft_until-interval '720 hours',i.updated_at)
                    ELSE COALESCE(b.created_at,i.updated_at) END,
               CASE WHEN i.state='review' THEN `+inboxPendingFileDeadline+` END
        FROM work_items i LEFT JOIN LATERAL (
            SELECT id,created_at FROM work_events WHERE item_id=i.id
               AND kind NOT IN ('normalized','body_removed','expired') ORDER BY seq DESC LIMIT 1
        ) b ON true WHERE i.id=$1`, itemID).Scan(&f.code, &f.state, &f.reviewers, &due, &closed, &body, &f.frozen, &f.eventID, &f.changed, &fileDeadline)
	if err != nil {
		return f, err
	}
	f.due, f.closed, f.bodyUntil = inboxTime(due), inboxTime(closed), inboxTime(body)
	if f.frozen || body != nil && !c.now.Before(*body) {
		return f, nil
	}
	if reached(c.now, fileDeadline) {
		f.unavailableSince = fileDeadline.UTC()
	}
	rows, err := c.tx.Query(c.ctx, `
        SELECT t.id::text,t.slot,t.user_id::text,t.epoch,COALESCE(a.eligible AND a.epoch=t.epoch,false),v.effective_at,t.from_seq=i.revision
        FROM work_terms t JOIN work_items i ON i.id=t.item_id LEFT JOIN work_accounts a ON a.user_id=t.user_id
        LEFT JOIN work_invalidations v ON v.user_id=t.user_id AND v.epoch=t.epoch
        WHERE t.item_id=$1 AND t.ended_at IS NULL ORDER BY t.slot`, itemID)
	if err != nil {
		return f, err
	}
	for rows.Next() {
		var s inboxSeat
		var eligible bool
		var ended *time.Time
		if err = rows.Scan(&s.term, &s.slot, &s.user, &s.epoch, &eligible, &ended, &s.appointed); err != nil {
			rows.Close()
			return f, err
		}
		if eligible {
			f.seats[s.slot] = s
			continue
		}
		if ended == nil {
			rows.Close()
			return f, fail(503, "authority_unavailable")
		}
		if s.slot != "O" {
			f.vacancies[s.slot] = ended.UTC()
			if f.unavailableSince.IsZero() || ended.Before(f.unavailableSince) {
				f.unavailableSince = ended.UTC()
			}
		}
	}
	if err = rows.Err(); err != nil {
		return f, err
	}
	if f.state == "draft" || f.seats["O"].term == "" && f.closed.IsZero() {
		return f, nil
	}
	if f.closed.IsZero() {
		if err = f.readOffers(c); err != nil {
			return f, err
		}
		if f.seats["L"].term == "" {
			f.state = "open"
		} else if f.state == "review" && !f.unavailableSince.IsZero() {
			f.state = "working"
		}
		if f.state == "working" {
			b := &f.blocker
			err = c.tx.QueryRow(c.ctx, `SELECT id::text,owner_term::text,lead_term::text,mode,state
                FROM work_blockers WHERE item_id=$1 AND state<>'closed'`, itemID).Scan(&b.id, &b.owner, &b.lead, &b.mode, &b.state)
			if err != nil && !errors.Is(err, pgx.ErrNoRows) {
				return f, err
			}
		}
	}
	if f.state == "open" || f.state == "canceled" {
		return f, nil
	}
	q := &f.latest
	var closedReview *time.Time
	err = c.tx.QueryRow(c.ctx, `
        SELECT q.id::text,q.delivery_id::text,q.lead_term::text,q.status,q.closed_at
        FROM work_deliveries d JOIN work_reviews q ON q.item_id=d.item_id AND q.delivery_id=d.id
        WHERE d.item_id=$1 ORDER BY d.version DESC LIMIT 1`, itemID).Scan(&q.id, &q.delivery, &q.lead, &q.status, &closedReview)
	if errors.Is(err, pgx.ErrNoRows) {
		return f, nil
	}
	if err != nil {
		return f, err
	}
	q.closed = inboxTime(closedReview)
	if f.state == "working" && q.status == "pending" && !f.unavailableSince.IsZero() {
		q.status, q.closed = "void", f.unavailableSince
	}
	if q.status != "pending" {
		return f, nil
	}
	rows, err = c.tx.Query(c.ctx, `
        SELECT x.term_id::text FROM work_reviews q
        JOIN work_recipients x ON x.delivery_id=q.delivery_id AND x.item_id=q.item_id
        LEFT JOIN review_rounds r ON r.review_id=q.id AND r.item_id=q.item_id
        LEFT JOIN round_members m ON m.round_id=r.id AND m.term_id=x.term_id AND m.slot=x.slot
        LEFT JOIN review_votes v ON v.round_id=m.round_id AND v.seat_term=m.term_id
        WHERE q.id=$1 AND x.slot LIKE 'R%' AND (q.reviewer_term=x.term_id OR
            (q.review_mode='unanimous' AND m.term_id IS NOT NULL AND v.id IS NULL))`, q.id)
	if err != nil {
		return f, err
	}
	q.eligible = map[string]bool{}
	for rows.Next() {
		var term string
		if err = rows.Scan(&term); err != nil {
			rows.Close()
			return f, err
		}
		q.eligible[term] = true
	}
	return f, rows.Err()
}

func (f *inboxFacts) readOffers(c *command) error {
	rows, err := c.tx.Query(c.ctx, `
        SELECT o.id::text,o.slot,o.stage,COALESCE(o.incumbent::text,''),COALESCE(o.applicant_id::text,''),
               COALESCE(o.applicant_epoch,0),o.expires_at,o.invite_epoch,o.owner_term::text,
               o.applicant_id IS NULL OR COALESCE(a.eligible AND a.epoch=o.applicant_epoch,false),v.effective_at,
               EXISTS(SELECT 1 FROM work_terms t WHERE t.item_id=o.item_id AND t.user_id=o.applicant_id
                  AND (t.ended_at IS NULL OR (o.slot<>'L' AND t.slot='L')))
        FROM work_offers o LEFT JOIN work_accounts a ON a.user_id=o.applicant_id
        LEFT JOIN work_invalidations v ON v.user_id=o.applicant_id AND v.epoch=o.applicant_epoch
        WHERE o.item_id=$1 AND o.closed_at IS NULL ORDER BY o.slot`, f.item)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var offer inboxOffer
		var inviteEpoch int64
		var owner string
		var eligible, conflict bool
		var ended *time.Time
		if err = rows.Scan(&offer.id, &offer.slot, &offer.stage, &offer.incumbent, &offer.user, &offer.epoch, &offer.hard, &inviteEpoch, &owner, &eligible, &ended, &conflict); err != nil {
			return err
		}
		if inviteEpoch != c.inviteEpoch || owner != f.seats["O"].term || conflict {
			continue
		}
		if !eligible || !f.now.Before(offer.hard) {
			at := offer.hard
			if ended != nil && ended.Before(at) {
				at = *ended
			}
			if !at.After(f.now) && offer.incumbent == "" {
				f.vacancies[offer.slot] = at.UTC()
			}
			continue
		}
		f.offers = append(f.offers, offer)
	}
	return rows.Err()
}

func (f inboxFacts) progress(event string, actions []inboxEntry) []inboxEntry {
	if !f.live() {
		return nil
	}
	kind, delivery, source := "", "", f.eventID
	since := f.now
	switch event {
	case "delivery.submit":
		if f.latest.status == "pending" {
			kind, delivery, source = "submitted", f.latest.delivery, f.latest.id
		}
	case "review.decide", "round.vote":
		if status := f.latest.status; status == "accepted" || status == "changes_requested" {
			kind, delivery, source = status, f.latest.delivery, f.latest.id
		}
	case "offer.accept", "seat.take":
		kind = "assigned"
	case "item.cancel":
		if f.state == "canceled" {
			kind = "canceled"
		}
	}
	if kind == "" {
		return nil
	}
	if !f.closed.IsZero() {
		since = f.closed
	}
	end := since.Add(30 * 24 * time.Hour)
	if !f.bodyUntil.IsZero() && f.bodyUntil.Before(end) {
		end = f.bodyUntil
	}
	if !f.now.Before(end) {
		return nil
	}
	skip := map[string]bool{}
	for _, e := range actions {
		if kind == "submitted" && e.kind == "review" || kind == "changes_requested" && e.kind == "revise" || kind == "assigned" && e.kind == "prepare" && f.seats["L"].appointed {
			skip[e.user] = true
		}
	}
	var out []inboxEntry
	for _, slot := range append([]string{"O"}, f.slots()...) {
		s, ok := f.seats[slot]
		if !ok || skip[s.user] {
			continue
		}
		skip[s.user] = true
		e := f.entry(s, kind, source)
		e.delivery, e.since, e.end, e.due = delivery, since, end, time.Time{}
		out = append(out, e)
	}
	return out
}

func inboxProject(c *command, itemID, event string) error {
	defer c.applyAuthority()()
	f, err := inboxFactsFor(c, itemID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if f.mode == "blocked" || f.mode == "off" {
		f.mode = "drain"
	}
	if event == "mode_reopened" {
		f.vacancies = nil
	}
	actions := f.actions()
	if err = inboxSeats(c, f, actions); err != nil {
		return err
	}
	if _, err = c.tx.Exec(c.ctx, `DELETE FROM work_archives a WHERE item_id=$1 AND NOT EXISTS (
          SELECT 1 FROM work_terms t JOIN work_accounts u ON u.user_id=t.user_id AND u.eligible AND u.epoch=t.epoch
          WHERE t.item_id=a.item_id AND t.user_id=a.user_id AND t.epoch=a.epoch AND t.ended_at IS NULL)`, itemID); err != nil {
		return err
	}
	desired := slices.Concat(actions, f.timers(), f.progress(event, actions))
	old, err := inboxCurrentEntries(c, itemID)
	if err != nil {
		return err
	}
	var obsolete []string
	for _, prev := range old {
		keep := false
		if inboxEvent(prev.kind) && prev.kind != "draft_expiring" && prev.kind != "inactive" {
			keep = !f.frozen && f.seats[prev.slot].term == prev.term && f.now.Before(prev.end) && (f.bodyUntil.IsZero() || f.now.Before(f.bodyUntil))
		}
		for n, next := range desired {
			if prev.user != next.user || prev.epoch != next.epoch || prev.term != next.term || prev.slot != next.slot || prev.source != next.source || prev.kind != next.kind {
				continue
			}
			if (next.kind == "draft_expiring" || next.kind == "inactive") && !prev.since.Equal(next.since) {
				continue
			}
			desired[n].id = prev.id
			keep = true
			break
		}
		if !keep {
			obsolete = append(obsolete, prev.id)
		}
	}
	if len(obsolete) > 0 {
		deskObserveCompletion(c, itemID, event, obsolete)
		if _, err = c.tx.Exec(c.ctx, `SELECT u.user_id FROM work_inbox_users u
            WHERE (u.user_id,u.epoch) IN (SELECT e.user_id,e.epoch FROM work_inbox_entries e WHERE e.id=ANY($1::uuid[]))
            ORDER BY u.user_id,u.epoch FOR SHARE`, obsolete); err != nil {
			return err
		}
		if _, err = c.tx.Exec(c.ctx, "DELETE FROM work_inbox_entries WHERE id=ANY($1::uuid[])", obsolete); err != nil {
			return err
		}
	}
	slices.SortFunc(desired, func(a, b inboxEntry) int {
		return cmp.Or(cmp.Compare(a.user, b.user), cmp.Compare(a.kind, b.kind), cmp.Compare(a.slot, b.slot))
	})
	for _, e := range desired {
		if e.id != "" {
			continue
		}
		if event == "normalized" {
			if e.kind == "fill_seat" && f.vacancies[e.slot].IsZero() {
				var at *time.Time
				if err = c.tx.QueryRow(c.ctx, `
                    SELECT max(at) FROM (
                        SELECT ended_at AS at FROM work_terms WHERE item_id=$1 AND slot=$2 AND ended_at IS NOT NULL
                        UNION ALL
                        SELECT LEAST(o.closed_at,o.expires_at,v.effective_at) FROM work_offers o
                        LEFT JOIN work_invalidations v ON v.user_id=o.applicant_id AND v.epoch=o.applicant_epoch
                        WHERE o.item_id=$1 AND o.slot=$2 AND o.invite_epoch=$3 AND o.incumbent IS NULL
                          AND o.closed_at IS NOT NULL AND o.stage NOT IN ('accepted','mode_closed','superseded','item_closed')
                    ) causes`, itemID, e.slot, c.inviteEpoch).Scan(&at); err != nil {
					return err
				}
				if at != nil {
					e.since = at.UTC()
				}
			}
			if e.kind == "prepare" && f.latest.status == "void" && !f.latest.closed.IsZero() && f.latest.lead == e.term {
				e.since = f.latest.closed
			}
		}
		if err = inboxAdd(c, e); err != nil {
			return err
		}
	}
	return nil
}

func inboxSeats(c *command, f inboxFacts, actions []inboxEntry) error {
	if f.state == "draft" || f.frozen || !f.closed.IsZero() {
		_, err := c.tx.Exec(c.ctx, "DELETE FROM work_inbox_seats WHERE item_id=$1", f.item)
		return err
	}
	need := map[string]bool{}
	for _, e := range actions {
		if e.kind == "fill_seat" {
			need[e.slot] = true
		}
	}
	slots := f.slots()
	occupants := make([]string, len(slots))
	attention := make([]bool, len(slots))
	for n, slot := range slots {
		occupants[n] = f.seats[slot].term
		attention[n] = need[slot]
	}
	_, err := c.tx.Exec(c.ctx, `
        INSERT INTO work_inbox_seats AS s(item_id,slot,incumbent,vacancy_generation,attention_generation,needs_attention)
        SELECT $1,v.slot,NULLIF(v.occupant,'')::uuid,(v.occupant='')::int,v.attention::int,v.attention
        FROM unnest($2::text[],$3::text[],$4::boolean[]) AS v(slot,occupant,attention)
        ON CONFLICT (item_id,slot) DO UPDATE SET incumbent=EXCLUDED.incumbent,needs_attention=EXCLUDED.needs_attention,
          vacancy_generation=s.vacancy_generation+(s.incumbent IS NOT NULL AND EXCLUDED.incumbent IS NULL)::int,
          attention_generation=s.attention_generation+(NOT s.needs_attention AND EXCLUDED.needs_attention)::int
        WHERE (s.incumbent,s.needs_attention) IS DISTINCT FROM (EXCLUDED.incumbent,EXCLUDED.needs_attention)`, f.item, slots, occupants, attention)
	return err
}

const inboxCoreColumns = `e.id::text,e.item_id::text,e.user_id::text,e.epoch,e.kind,e.slot,COALESCE(e.term_id::text,''),e.source_id::text,
    COALESCE(e.delivery_id::text,''),e.available_since,e.due_at,e.hard_until,e.expires_at,e.snooze_at,e.snooze_until,e.snooze_version,e.highest_delivered`

const inboxColumns = inboxCoreColumns + `,COALESCE((to_jsonb(e)->>'preference_policy')::bigint,1),
    CASE WHEN e.snooze_until IS NOT NULL THEN (to_jsonb(e)->>'requested_until')::timestamptz END`

func inboxScanEntry(row pgx.Row, extras ...any) (inboxEntry, error) {
	var e inboxEntry
	var due, hard, end, start, until, requested *time.Time
	fields := []any{&e.id, &e.item, &e.user, &e.epoch, &e.kind, &e.slot, &e.term, &e.source, &e.delivery, &e.since, &due, &hard, &end, &start, &until, &e.version, &e.highest, &e.policy, &requested}
	err := row.Scan(append(fields, extras...)...)
	e.requested = inboxTime(requested)
	e.due, e.hard, e.end, e.snoozeStart, e.snoozeEnd = inboxTime(due), inboxTime(hard), inboxTime(end), inboxTime(start), inboxTime(until)
	e.since = e.since.UTC()
	return e, err
}

func inboxCurrentEntries(c *command, itemID string) ([]inboxEntry, error) {
	rows, err := c.tx.Query(c.ctx, `SELECT `+inboxColumns+` FROM work_inbox_entries e WHERE e.item_id=$1 ORDER BY e.id FOR UPDATE`, itemID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (inboxEntry, error) { return inboxScanEntry(row) })
}

func inboxEnsureUser(c *command, u string, epoch int64) error {
	_, err := c.tx.Exec(c.ctx, `
        INSERT INTO work_inbox_users(user_id,epoch) SELECT user_id,epoch FROM work_accounts
        WHERE user_id=$1 AND epoch=$2 AND eligible ON CONFLICT DO NOTHING`, u, epoch)
	return err
}

func inboxAdd(c *command, e inboxEntry) error {
	if err := inboxEnsureUser(c, e.user, e.epoch); err != nil {
		return err
	}
	err := c.tx.QueryRow(c.ctx, `
        INSERT INTO work_inbox_entries(item_id,user_id,epoch,kind,slot,term_id,source_id,delivery_id,available_since,due_at,hard_until,expires_at)
        SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12
        WHERE $8::uuid IS NULL OR EXISTS (SELECT 1 FROM work_recipients WHERE item_id=$1 AND delivery_id=$8 AND term_id=$6)
        RETURNING id::text`, e.item, e.user, e.epoch, e.kind, e.slot, inboxOptional(e.term), e.source, inboxOptional(e.delivery), e.since,
		inboxNullable(e.due), inboxNullable(e.hard), inboxNullable(e.end)).Scan(&e.id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	points := e.triggers()
	levels, times := make([]int64, len(points)), make([]time.Time, len(points))
	for n, p := range points {
		levels[n] = int64(p.level)
		times[n] = p.at
	}
	_, err = c.tx.Exec(c.ctx, `
        WITH recipient AS (
            SELECT * FROM work_inbox_users WHERE user_id=$2 AND epoch=$3 FOR SHARE
        )
        INSERT INTO work_outbox(entry_id,user_id,epoch,level,semantic_at,run_at,subscription_generation,platform_generation,incarnation)
        SELECT $1,u.user_id,u.epoch,v.level,v.at,v.at,u.subscription_generation,p.generation,p.incarnation
        FROM recipient u CROSS JOIN work_inbox_state p CROSS JOIN unnest($4::bigint[],$5::timestamptz[]) v(level,at)
        WHERE p.singleton AND (v.at>$6 OR (p.enabled AND u.subscribed AND v.at>=p.enabled_from AND v.at>=u.enabled_from))`,
		e.id, e.user, e.epoch, levels, times, c.now)
	return err
}
