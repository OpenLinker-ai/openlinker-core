package workmetrics

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
)

type Group struct {
	PilotScope      string   `json:"pilot_scope"`
	PilotGeneration int      `json:"pilot_generation,omitempty"`
	Features        []string `json:"features"`
	Mode            string   `json:"mode"`
	Policy          string   `json:"policy"`
	ReviewMode      string   `json:"review_mode"`
	ReviewerCount   int      `json:"reviewer_count"`
	Summary         Summary  `json:"summary"`
}

type Report struct {
	Source       string            `json:"source"`
	Deployment   string            `json:"deployment"`
	Timezone     string            `json:"timezone"`
	From         time.Time         `json:"from"`
	Until        time.Time         `json:"until"`
	AsOf         time.Time         `json:"as_of"`
	Status       string            `json:"status"`
	Coverage     string            `json:"coverage"`
	Publications int               `json:"publications"`
	Groups       []Group           `json:"groups"`
	Risks        map[string]Signal `json:"current_risks"`
}

var errUnavailable = errors.New("report unavailable")

func readSnapshot(ctx context.Context, conn *pgx.Conn, visit func(pgx.Tx, time.Time) error) error {
	opts := pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}
	return pgx.BeginTxFunc(ctx, conn, opts, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET LOCAL search_path=pg_catalog,public;
            SET LOCAL TIME ZONE 'UTC'; SET LOCAL statement_timeout='60s'; SET LOCAL lock_timeout='3s'`); err != nil {
			return err
		}
		var at time.Time
		var ok bool
		err := tx.QueryRow(ctx, `SELECT transaction_timestamp(),ready AND verified AND NOT pg_is_in_recovery()
            AND current_setting('transaction_read_only')='on' AND current_setting('transaction_isolation')='repeatable read'
            FROM public.work_mode WHERE singleton`).Scan(&at, &ok)
		if err != nil {
			return err
		}
		if !ok {
			return errUnavailable
		}
		return visit(tx, at.UTC())
	})
}

func Read(ctx context.Context, conn *pgx.Conn, from, until time.Time) (Report, error) {
	if err := ctx.Err(); err != nil {
		return Report{}, err
	}
	if conn == nil || from.IsZero() || !from.Before(until) || !from.Equal(from.Truncate(24*time.Hour)) ||
		!until.Equal(until.Truncate(24*time.Hour)) {
		return Report{}, errUnavailable
	}
	r := Report{Source: "postgresql", Deployment: "single_database", Timezone: "UTC", From: from.UTC(), Until: until.UTC(),
		Status: "no_samples", Coverage: "retained_publications_only", Groups: []Group{}, Risks: emptyRisks()}
	err := readSnapshot(ctx, conn, func(tx pgx.Tx, at time.Time) error {
		if !from.Before(at) || until.After(at.Truncate(24*time.Hour).Add(24*time.Hour)) {
			return errUnavailable
		}
		r.AsOf = at
		if err := r.cohort(ctx, tx); err != nil {
			return err
		}
		return r.risks(ctx, tx)
	})
	if err != nil {
		return Report{}, err
	}
	return r, nil
}

func (g *Group) same(other *Group) bool {
	return g.PilotScope == other.PilotScope && g.PilotGeneration == other.PilotGeneration &&
		slices.Equal(g.Features, other.Features) && g.Mode == other.Mode && g.Policy == other.Policy &&
		g.ReviewMode == other.ReviewMode && g.ReviewerCount == other.ReviewerCount
}

func (r *Report) cohort(ctx context.Context, tx pgx.Tx) error {
	rows, err := tx.Query(ctx, cohortSQL, r.From, r.Until, r.AsOf)
	if err != nil {
		return err
	}
	defer rows.Close()
	var current *Group
	for rows.Next() {
		var g Group
		var i itemFact
		err = rows.Scan(&g.PilotScope, &g.PilotGeneration, &g.Features, &g.Mode, &g.Policy, &g.ReviewMode, &g.ReviewerCount,
			&i.Published, &i.Closure, &i.Closed, &i.Frozen, &i.Lead, &i.People, &i.OwnerReviews, &i.ChangedLead,
			&i.ChangedReviewer, &i.Removed, &i.Authors, &i.Parent, &i.AuthorUnavailable, &i.OfferIncomplete, &i.Deliveries, &i.Offers, &i.Actions)
		if err != nil {
			return err
		}
		i.ActionUnavailable = g.PilotScope == "unavailable"
		i.Self = g.Mode == "self"
		if current == nil || !current.same(&g) {
			if current != nil {
				current.Summary.finish()
			}
			g.Summary = newSummary()
			r.Groups = append(r.Groups, g)
			current = &r.Groups[len(r.Groups)-1]
		}
		current.Summary.add(i, r.AsOf)
		r.Publications++
	}
	if current != nil {
		current.Summary.finish()
		r.Status = "observed"
	}
	return rows.Err()
}

const pendingLossesSQL = `
SELECT min(effective_at) FILTER (WHERE owner_lost) AS frozen_at, min(effective_at) AS void_at
FROM (
    SELECT owner_lost,CASE WHEN fact_order>0 THEN max(stamp) OVER (PARTITION BY fact_order)
        ELSE stamp END AS effective_at
    FROM (
        SELECT t.slot='O' AS owner_lost,v.fact_order,v.effective_at AS stamp
        FROM public.work_terms t JOIN public.work_invalidations v USING(user_id,epoch)
        WHERE t.item_id=i.id AND t.ended_at IS NULL
            AND NOT EXISTS(SELECT 1 FROM public.work_accounts a WHERE a.user_id=t.user_id
                AND a.epoch=t.epoch AND a.eligible AND NOT a.erased)
        UNION ALL
        SELECT false,x.fact_order,x.stamp
        FROM public.work_reviews q
        JOIN public.work_delivery_files b ON b.item_id=q.item_id AND b.delivery_id=q.delivery_id
        JOIN public.work_files f ON f.item_id=b.item_id AND f.id=b.file_id
        CROSS JOIN LATERAL (VALUES (0::bigint,f.expires_at),
            (f.fact_order,CASE WHEN f.availability IN ('missing','revoked') AND f.unavailable_at<f.expires_at
                THEN f.unavailable_at END)) x(fact_order,stamp)
        WHERE i.state='review' AND q.item_id=i.id AND q.status='pending' AND x.stamp IS NOT NULL
            AND i.cleared_at IS NULL AND (i.body_until IS NULL OR i.body_until>observation.at)
    ) facts
    WHERE i.closed_at IS NULL AND i.frozen_at IS NULL
) losses WHERE effective_at<=observation.at`

const observedItemsSQL = `
SELECT i.id,i.owner_id,i.mode,i.policy,i.review_mode,i.reviewer_count,i.published_at,i.state,
    loss.void_at,f.frozen_at,
    CASE WHEN d.auto_close<=observation.at THEN d.auto_close ELSE i.closed_at END AS closed_at,
    CASE WHEN d.auto_close<=observation.at THEN
        CASE WHEN i.published_at IS NULL AND d.auto_close=i.draft_until AND
            (f.frozen_at IS NULL OR i.draft_until<=f.frozen_at) THEN 'abandoned' ELSE 'owner_lost' END
        ELSE i.closure END AS closure,
    i.cleared_at IS NULL AND coalesce(i.body_until,
        CASE WHEN i.published_at IS NULL THEN least(i.draft_until,d.auto_close)
            ELSE d.auto_close+interval '2160 hours' END,'infinity')>observation.at AS retained
FROM public.work_items i CROSS JOIN observation
CROSS JOIN LATERAL (` + pendingLossesSQL + `) loss
CROSS JOIN LATERAL (SELECT coalesce(i.frozen_at,loss.frozen_at) AS frozen_at) f
CROSS JOIN LATERAL (
    SELECT CASE WHEN i.closed_at IS NULL THEN
        CASE WHEN i.published_at IS NULL AND (f.frozen_at IS NULL OR i.draft_until<=f.frozen_at)
            THEN i.draft_until ELSE f.frozen_at+interval '720 hours' END
        END AS auto_close
) d
WHERE coalesce(i.hold_until,d.auto_close+interval '8760 hours','infinity')>observation.at`

const cohortSQL = `
WITH observation AS (SELECT $3::timestamptz AS at), batch AS (
    ` + observedItemsSQL + `
    AND i.published_at >= $1 AND i.published_at < $2 AND i.published_at < $3
)
SELECT coalesce(p.pilot_scope,'unavailable'),coalesce(p.pilot_generation,0),p.features,
    i.mode,i.policy,i.review_mode,i.reviewer_count,i.published_at,
    CASE WHEN i.closure IN ('accepted','canceled','governance_closed','owner_lost') THEN i.closure ELSE '' END,
    i.closed_at,i.frozen_at,t.first_lead,t.people,t.owner_reviews,t.changed_lead,
    EXISTS(SELECT 1 FROM public.work_terms r WHERE r.item_id=i.id AND r.slot LIKE 'R%' AND r.started_at<$3
        GROUP BY r.slot HAVING count(DISTINCT r.user_id)>1),
    t.removed,
    (SELECT count(DISTINCT a.author_key) FROM public.part_delivery_authors a
        JOIN public.work_deliveries d ON d.item_id=a.item_id AND d.id=a.delivery_id
        WHERE i.retained AND a.item_id=i.id AND d.created_at<$3),
    i.retained AND EXISTS(SELECT 1 FROM public.work_parts k WHERE k.item_id=i.id),
    NOT i.retained, NOT i.retained OR i.published_at<=$3::timestamptz-interval '720 hours',
    ` + deliveriesSQL + `, ` + offersSQL + `, ` + actionsSQL + `
FROM batch i
LEFT JOIN public.work_metric_publications p ON p.item_id=i.id AND i.retained
CROSS JOIN LATERAL (
    SELECT min(t.started_at) FILTER(WHERE t.slot='L') AS first_lead,
        count(DISTINCT t.user_id) AS people,
        count(*) FILTER(WHERE t.slot LIKE 'R%' AND t.user_id=i.owner_id)>0 AS owner_reviews,
        count(DISTINCT t.user_id) FILTER(WHERE t.slot='L')>1 AS changed_lead,
        count(*) FILTER(WHERE t.slot='L' AND t.reason='remove' AND t.ended_at<$3) AS removed
    FROM public.work_terms t
    WHERE t.item_id=i.id AND t.started_at<$3
) t
ORDER BY 1,2,3,4,5,6,7`

const deliveriesSQL = `
(SELECT jsonb_agg(jsonb_build_object(
    'version',d.version,'at',d.created_at,
    'closed',CASE WHEN q.status='void' THEN q.closed_at WHEN q.status='pending' THEN i.void_at
        ELSE coalesce(a.decided_at,v.decided_at) END,
    'result',CASE WHEN q.status='void' AND q.void_reason='withdrawn' THEN 'withdrawn'
        WHEN q.status='void' OR (q.status='pending' AND i.void_at IS NOT NULL) THEN 'void'
        ELSE coalesce(a.outcome,v.verdict,'') END,
    'authors',(SELECT count(DISTINCT k.author_key) FROM public.part_delivery_authors k
        WHERE i.retained AND k.item_id=d.item_id AND k.delivery_id=d.id)
    ) ORDER BY d.version)
 FROM public.work_deliveries d
 JOIN public.work_reviews q ON q.item_id=d.item_id AND q.delivery_id=d.id
 LEFT JOIN public.work_decisions a ON a.item_id=q.item_id AND a.review_id=q.id AND a.outcome=q.status
    AND a.actor_term=q.reviewer_term AND q.review_mode='single'
 LEFT JOIN public.review_rounds r ON r.item_id=q.item_id AND r.review_id=q.id AND q.review_mode='unanimous'
 LEFT JOIN public.round_results v ON v.round_id=r.id AND v.verdict=q.status
 WHERE d.item_id=i.id AND d.created_at<$3)`

const offersSQL = `
(SELECT jsonb_agg(jsonb_build_object(
    'kind',CASE WHEN o.incumbent IS NOT NULL THEN 'replacement'
        WHEN EXISTS(SELECT 1 FROM public.work_terms former WHERE former.item_id=o.item_id AND former.slot='L'
            AND former.ended_at<=o.created_at) THEN 'vacancy' ELSE 'initial' END,
    'issued',o.created_at,'accepted',successor.started_at,
    'delivered',(SELECT min(d.created_at) FROM public.work_deliveries d
        WHERE d.item_id=o.item_id AND d.lead_term=successor.id AND d.created_at>=successor.started_at
            AND (successor.ended_at IS NULL OR d.created_at<successor.ended_at) AND d.created_at<$3)
    ))
 FROM public.work_offers o
 LEFT JOIN public.work_terms prior ON prior.item_id=o.item_id AND prior.id=o.incumbent AND prior.slot='L'
    AND prior.reason='handoff' AND prior.ended_at=o.closed_at
 LEFT JOIN public.work_terms successor ON successor.item_id=o.item_id AND successor.id=o.accepted_term
    AND successor.slot='L' AND successor.started_at=prior.ended_at AND successor.from_seq=prior.to_seq
    AND successor.user_id=o.applicant_id AND successor.epoch=o.applicant_epoch AND successor.user_id<>prior.user_id
    AND o.stage='accepted'
 WHERE i.retained AND o.item_id=i.id AND o.slot='L' AND o.created_at<$3
    AND (o.incumbent IS NULL OR o.reason IN ('handoff','availability'))
    AND (o.stage='accepted' OR o.closed_at IS NULL OR o.closed_at>$3::timestamptz-interval '720 hours'))`

const actionsSQL = `
(SELECT jsonb_agg(action) FROM (
    SELECT jsonb_build_object('kind',w.kind,'samples',w.samples_us,'omitted',w.omitted) AS action
    FROM public.work_metric_waits w WHERE w.item_id=p.item_id
    UNION ALL
    SELECT jsonb_build_object('kind',e.kind,'since',e.available_since)
    FROM public.work_inbox_entries e
    JOIN public.work_accounts a ON a.user_id=e.user_id AND a.epoch=e.epoch AND a.eligible
    JOIN public.work_mode m ON m.singleton AND m.mode IN ('on','drain')
    LEFT JOIN public.work_terms seat ON seat.item_id=e.item_id AND seat.id=e.term_id AND seat.ended_at IS NULL
        AND seat.user_id=e.user_id AND seat.epoch=e.epoch
    WHERE i.retained AND e.item_id=i.id AND e.expires_at IS NULL AND e.available_since<$3
        AND (e.hard_until IS NULL OR e.hard_until>$3) AND i.closed_at IS NULL AND i.frozen_at IS NULL
        AND EXISTS(SELECT 1 FROM public.work_terms u JOIN public.work_accounts own ON own.user_id=u.user_id
            AND own.epoch=u.epoch AND own.eligible WHERE u.item_id=e.item_id AND u.slot='O' AND u.ended_at IS NULL)
        AND (e.term_id IS NULL OR seat.id IS NOT NULL)
        AND CASE
        WHEN e.kind='review' THEN i.state='review' AND i.void_at IS NULL AND seat.slot=e.slot
            AND (i.reviewer_count=1 OR m.extensions->>'consensus' IN ('on','finishing'))
            AND EXISTS(SELECT 1 FROM public.work_reviews q
                WHERE q.item_id=e.item_id AND q.id=e.source_id AND q.delivery_id=e.delivery_id AND q.status='pending'
                AND (q.reviewer_term=seat.id OR EXISTS(
                    SELECT 1 FROM public.review_rounds r JOIN public.round_members u ON u.round_id=r.id
                    WHERE r.review_id=q.id AND u.term_id=seat.id
                    AND NOT EXISTS(SELECT 1 FROM public.review_votes v WHERE v.round_id=r.id AND v.seat_term=seat.id))))
            AND NOT EXISTS(SELECT 1 FROM public.work_recipients x JOIN public.work_terms u ON u.id=x.term_id
                LEFT JOIN public.work_accounts b ON b.user_id=u.user_id AND b.epoch=u.epoch AND b.eligible
                WHERE x.delivery_id=e.delivery_id AND (u.ended_at IS NOT NULL OR b.user_id IS NULL))
        WHEN e.kind='fill_seat' THEN m.mode='on' AND i.state IN ('open','working') AND seat.slot='O'
            AND e.source_id=e.item_id AND EXISTS(SELECT 1 FROM public.work_inbox_seats s
                WHERE s.item_id=e.item_id AND s.slot=e.slot AND s.needs_attention)
        WHEN e.kind IN ('verify_offer','accept_offer') THEN m.mode='on' AND i.state IN ('open','working')
            AND EXISTS(SELECT 1 FROM public.work_offers o
                JOIN public.work_accounts b ON b.user_id=o.applicant_id AND b.epoch=o.applicant_epoch AND b.eligible
                WHERE o.item_id=e.item_id AND o.id=e.source_id AND o.slot=e.slot AND o.closed_at IS NULL
                AND o.invite_epoch=m.invite_epoch AND o.expires_at>$3 AND
                ((e.kind='verify_offer' AND o.owner_term=seat.id AND o.stage='applied') OR
                 (e.kind='accept_offer' AND o.applicant_id=e.user_id AND o.applicant_epoch=e.epoch AND o.stage='verified')))
        WHEN e.kind IN ('answer','check_answer','follow_up') THEN i.state='working' AND EXISTS(
            SELECT 1 FROM public.work_blockers b JOIN public.work_terms l ON l.id=b.lead_term AND l.ended_at IS NULL
            JOIN public.work_accounts la ON la.user_id=l.user_id AND la.epoch=l.epoch AND la.eligible
            WHERE b.item_id=e.item_id AND b.id=e.source_id AND (
                (e.kind='answer' AND b.owner_term=seat.id AND b.state='open' AND b.mode='ask_owner') OR
                (e.kind='check_answer' AND b.lead_term=seat.id AND b.state='answered') OR
                (e.kind='follow_up' AND b.lead_term=seat.id AND b.mode='record' AND b.state='open')))
        WHEN e.kind IN ('prepare','revise') THEN i.state='working' AND seat.slot='L' AND
            (e.kind='prepare' AND e.source_id=seat.id OR EXISTS(SELECT 1 FROM public.work_reviews q
                WHERE q.id=e.source_id AND q.item_id=e.item_id AND q.lead_term=seat.id AND
                ((e.kind='revise' AND e.delivery_id=q.delivery_id AND q.status='changes_requested')
                    OR (e.kind='prepare' AND q.status='void'))))
        ELSE false END
    ) entries)`
