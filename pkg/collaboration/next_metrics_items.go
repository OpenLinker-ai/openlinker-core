package collaboration

import (
	"time"

	"github.com/jackc/pgx/v5"
)

func nextMetricEvent(event string) string {
	switch event {
	case "required.take":
		return "offer.accept"
	case "required.submit":
		return "delivery.submit"
	case "required.decide":
		return "review.decide"
	case "required.vote":
		return "round.vote"
	case "required.publish":
		return "item.publish"
	}
	return event
}

func nextMetricHandling(c *command, i *item, event string) error {
	fact, ok := metricsActions[nextMetricEvent(event)]
	if !ok || c.normalizing || c.actor == "" || c.itemID != i.ID || i.cleared(c.now) {
		return nil
	}
	c.observeNextMetrics(func(s *nextMetricScope) error {
		c := s.c
		_, err := c.tx.Exec(c.ctx, `WITH matched AS (
            SELECT e.id,e.kind,f.handled_at
            FROM public.work_inbox_entries e
            JOIN public.work_accounts a ON a.user_id=e.user_id AND a.epoch=e.epoch AND a.eligible
            LEFT JOIN public.work_terms t ON t.item_id=e.item_id AND t.id=e.term_id AND t.ended_at IS NULL
                AND t.user_id=e.user_id AND t.epoch=e.epoch
            CROSS JOIN LATERAL (`+fact+`) f
            WHERE e.item_id=@item AND e.expires_at IS NULL AND e.user_id=@actor AND e.epoch=@epoch
            AND (e.kind='accept_offer' OR (t.id=@term AND (e.slot=t.slot OR
                (e.kind IN ('fill_seat','verify_offer') AND t.slot='O'))))
            AND f.handled_at>=e.available_since AND f.handled_at<=@now
            AND (e.hard_until IS NULL OR f.handled_at<e.hard_until))
        INSERT INTO public.work_next_metric_events
            (window_id,kind,source,item_alias,occurrence,generation,occurred_at,expires_at,cohort,entry,role,activity,features)
        SELECT e.window_id,'action_committed',e.source,e.item_alias,e.occurrence,e.generation,m.handled_at,e.expires_at,
            @cohort,@entry,e.role,e.activity,@features
        FROM matched m JOIN public.work_next_metric_events e
            ON e.window_id=@window AND e.item_alias=@alias AND e.kind='obligation_opened' AND e.source='items'
            AND e.occurrence=encode(sha256(convert_to(e.window_id::text||'/items/'||m.id::text,'UTF8')),'hex')
            AND e.activity=m.kind AND e.expires_at>@now AND e.occurred_at<=m.handled_at
        WHERE (SELECT count(*) FROM matched)=1 ON CONFLICT DO NOTHING`, pgx.NamedArgs{
			"item": i.ID, "actor": c.actor, "epoch": c.epoch, "term": nullableID(c.termID), "seq": i.Revision, "now": c.now,
			"offer": nullableID(str(c.metadata, "offer_id")), "newTerm": nullableID(str(c.metadata, "term_id")),
			"blocker": nullableID(str(c.metadata, "blocker_id")), "delivery": nullableID(str(c.metadata, "delivery_id")),
			"decision": nullableID(str(c.metadata, "decision_id")), "round": nullableID(str(c.target, "round_id")),
			"window": s.window, "alias": s.alias("item", i.ID), "cohort": s.cohort, "entry": s.entry, "features": s.features,
		})
		return err
	})
	return nil
}

func nextMetricChanges(c *command, i *item, event string) error {
	if i.PublishedAt == nil || i.cleared(c.now) {
		return nil
	}
	c.observeNextMetrics(func(s *nextMetricScope) error {
		c := s.c
		itemAlias := s.alias("item", i.ID)
		if !c.normalizing && c.actor != "" {
			record := func(kind, role string, at time.Time) error {
				return s.save(nextMetricFact{kind: kind, source: "items", item: i.ID, key: i.ID, generation: i.Revision,
					at: at, role: role, until: inboxTime(i.BodyUntil)})
			}
			var err error
			switch nextMetricEvent(event) {
			case "item.publish", "part.child":
				if event != "part.child" || str(c.metadata, "child_id") == i.ID {
					err = record("enrolled", "owner", *i.PublishedAt)
				}
			case "offer.accept", "seat.take", "term.end":
				err = record("responsibility_changed", "member", c.now)
			case "item.cancel":
				if i.State == "canceled" {
					err = record("canceled", "owner", c.now)
				}
			case "delivery.submit":
				if i.ID == c.itemID {
					err = record("delivered", "lead", c.now)
				}
			case "review.decide", "round.vote":
				if i.ID == c.itemID {
					var status *string
					var at *time.Time
					err = c.tx.QueryRow(c.ctx, `SELECT max(q.status),max(q.closed_at) FROM public.work_reviews q
                        LEFT JOIN public.work_decisions d ON d.review_id=q.id AND d.item_id=q.item_id
                        LEFT JOIN public.review_rounds r ON r.review_id=q.id AND r.item_id=q.item_id
                        LEFT JOIN public.round_results b ON b.round_id=r.id
                        WHERE q.item_id=$1 AND q.status IN ('accepted','changes_requested')
                        AND ((d.seq=$2 AND d.decided_at=q.closed_at AND d.outcome=q.status)
                            OR (r.id=$3 AND b.decided_at=q.closed_at AND b.verdict=q.status))`,
						i.ID, i.Revision, nullableID(str(c.target, "round_id"))).Scan(&status, &at)
					if err == nil && status != nil && at != nil {
						err = record(*status, "reviewer", *at)
					}
				}
			}
			if err != nil {
				return err
			}
		}
		_, err := c.tx.Exec(c.ctx, `WITH current_actions AS MATERIALIZED (
            SELECT e.kind,e.available_since,LEAST(e.hard_until,$5::timestamptz,e.available_since+interval '720 hours') AS expires_at,
                encode(sha256(convert_to($1::uuid::text||'/items/'||e.id::text,'UTF8')),'hex') AS occurrence
            FROM public.work_inbox_entries e
            WHERE item_id=$2 AND expires_at IS NULL AND e.available_since>=$6 AND e.available_since<=$4
        ), old AS MATERIALIZED (
            SELECT o.* FROM public.work_next_metric_events o WHERE o.window_id=$1 AND o.item_alias=$3
                AND o.source='items' AND o.kind='obligation_opened' AND o.expires_at>$4
                AND NOT EXISTS(SELECT 1 FROM public.work_next_metric_events x WHERE x.window_id=o.window_id
                    AND x.source=o.source AND x.occurrence=o.occurrence AND x.generation=o.generation
                    AND x.kind IN ('action_committed','obligation_closed'))
        )
        INSERT INTO public.work_next_metric_events
            (window_id,kind,source,item_alias,occurrence,generation,occurred_at,expires_at,cohort,entry,role,activity,features)
        SELECT $1,'obligation_opened','items',$3,a.occurrence,$7::bigint,a.available_since,a.expires_at,$8,$9,
            CASE a.kind WHEN 'fill_seat' THEN 'owner' WHEN 'verify_offer' THEN 'owner' WHEN 'answer' THEN 'owner'
              WHEN 'accept_offer' THEN 'candidate' WHEN 'review' THEN 'reviewer' ELSE 'lead' END,
            a.kind,$10::text[]
        FROM current_actions a WHERE a.expires_at>$4 AND NOT EXISTS(
            SELECT 1 FROM public.work_next_metric_events o WHERE o.window_id=$1 AND o.source='items'
                AND o.occurrence=a.occurrence AND o.kind='obligation_opened')
        UNION ALL
        SELECT o.window_id,'obligation_closed',o.source,o.item_alias,o.occurrence,o.generation,$4,o.expires_at,
            $8,$9,o.role,o.activity,$10::text[]
        FROM old o WHERE NOT EXISTS(SELECT 1 FROM current_actions a WHERE a.occurrence=o.occurrence)
        ON CONFLICT DO NOTHING`, s.window, i.ID, itemAlias, c.now, i.BodyUntil, s.from, i.Revision, s.cohort, s.entry, s.features)
		return err
	})
	return nil
}
