package collaboration

import "github.com/jackc/pgx/v5"

func init() {
	beforeChange = metricsBeforeChange
}

func metricsBeforeChange(c *command, i *item, event string) error {
	if c.actor == "" || c.normalizing || c.kind != event || i.cleared(c.now) {
		return nil
	}
	publish := event == "item.publish" && str(c.metadata, "item_id") == i.ID ||
		event == "part.child" && str(c.metadata, "child_id") == i.ID
	fact, ok := metricsActions[event]
	if !publish && (!ok || i.ID != c.itemID) {
		return nil
	}
	var installed bool
	err := c.tx.QueryRow(c.ctx, `SELECT to_regclass('public.work_metric_publications') IS NOT NULL
		AND to_regclass('public.work_metric_waits') IS NOT NULL`).Scan(&installed)
	if err != nil || !installed {
		return err
	}
	if publish {
		return metricsPublication(c, i)
	}
	_, err = c.tx.Exec(c.ctx, metricsSampleStart+fact+metricsSampleEnd, pgx.NamedArgs{
		"item": i.ID, "actor": c.actor, "epoch": c.epoch, "term": nullableID(c.termID),
		"now": c.now, "seq": i.Revision,
		"offer": nullableID(str(c.metadata, "offer_id")), "newTerm": nullableID(str(c.metadata, "term_id")),
		"blocker": nullableID(str(c.metadata, "blocker_id")), "delivery": nullableID(str(c.metadata, "delivery_id")),
		"decision": nullableID(str(c.metadata, "decision_id")), "round": nullableID(str(c.target, "round_id")),
	})
	return err
}

func metricsPublication(c *command, i *item) error {
	features := []string{"items"}
	if c.cfg != nil {
		switch c.cfg.AgentSharingMode {
		case "on":
			features = append(features, "agent_sharing")
		case "drain":
			features = append(features, "agent_sharing:drain")
		}
	}
	for _, name := range []string{"sources", "p1_sources", "notices", "parts", "files", "consensus", "sessions", "interactions", "flows", "plans", "rosters"} {
		switch c.feature(name) {
		case "on":
			features = append(features, name)
		case "finishing":
			features = append(features, name+":finishing")
		}
	}
	_, err := c.tx.Exec(c.ctx, `INSERT INTO public.work_metric_publications(item_id,pilot_generation,pilot_scope,features)
		SELECT i.id,s.pilot_generation,CASE WHEN m.pilot_users IS NOT NULL THEN 'list'
			WHEN EXISTS(SELECT 1 FROM public.work_accounts WHERE NOT pilot AND NOT erased) THEN 'exceptions'
			ELSE 'all' END,$3
		FROM public.work_items i CROSS JOIN public.work_mode m JOIN public.work_inbox_state s USING(singleton)
		WHERE i.id=$1 AND i.owner_id=$2 AND i.published_at IS NOT NULL AND i.cleared_at IS NULL
		AND (i.body_until IS NULL OR i.body_until>$4) AND m.singleton AND m.verified
		ON CONFLICT (item_id) DO NOTHING`, i.ID, c.actor, features, c.now)
	return err
}

const metricsSampleStart = `
WITH matched AS (
	SELECT e.item_id,e.kind,e.available_since,f.handled_at
	FROM public.work_inbox_entries e
	JOIN public.work_metric_publications p ON p.item_id=e.item_id
	JOIN public.work_accounts a ON a.user_id=e.user_id AND a.epoch=e.epoch AND a.eligible
	LEFT JOIN public.work_terms t ON t.item_id=e.item_id AND t.id=e.term_id AND t.ended_at IS NULL
		AND t.user_id=e.user_id AND t.epoch=e.epoch
	CROSS JOIN LATERAL (
`

const metricsSampleEnd = `
	) f
	WHERE e.item_id=@item AND e.expires_at IS NULL AND e.user_id=@actor AND e.epoch=@epoch
		AND (e.kind='accept_offer' OR (t.id=@term AND (e.slot=t.slot OR
			(e.kind IN ('fill_seat','verify_offer') AND t.slot='O'))))
		AND f.handled_at>=e.available_since AND f.handled_at<=@now
		AND (e.hard_until IS NULL OR f.handled_at<e.hard_until)
)
INSERT INTO public.work_metric_waits AS w(item_id,kind,samples_us)
	SELECT item_id,kind,ARRAY[(extract(epoch FROM (handled_at-available_since))*1000000)::bigint]
	FROM matched WHERE (SELECT count(*) FROM matched)=1
ON CONFLICT (item_id,kind) DO UPDATE SET
	samples_us=CASE WHEN cardinality(w.samples_us)<128 THEN w.samples_us||excluded.samples_us ELSE w.samples_us END,
	omitted=w.omitted+(cardinality(w.samples_us)>=128)::int`

var metricsActions = map[string]string{
	"offer.issue": `SELECT o.created_at AS handled_at FROM public.work_offers o
		WHERE e.kind='fill_seat' AND e.source_id=e.item_id AND o.item_id=e.item_id AND o.id=@offer
		AND o.owner_term=e.term_id AND o.slot=e.slot AND o.stage='issued' AND o.incumbent IS NULL`,
	"seat.take": `SELECT s.started_at AS handled_at FROM public.work_terms s
		WHERE e.kind='fill_seat' AND e.source_id=e.item_id AND s.item_id=e.item_id AND s.id=@newTerm
		AND s.slot=e.slot AND s.user_id=e.user_id AND s.epoch=e.epoch AND s.from_seq=@seq`,
	"offer.verify": `SELECT v.created_at AS handled_at FROM public.work_offers o
		JOIN public.work_events v ON v.item_id=o.item_id AND v.seq=@seq AND v.kind='offer.verify' AND v.term_id=o.owner_term
		WHERE e.kind='verify_offer' AND o.item_id=e.item_id AND o.id=e.source_id AND o.id=@offer
		AND o.slot=e.slot AND o.owner_term=e.term_id AND o.stage='verified'`,
	"offer.accept":   metricsOffer + ` AND o.stage='accepted' AND o.accepted_term=@term`,
	"offer.decline":  metricsOffer + ` AND o.stage='declined'`,
	"blocker.answer": metricsBlocker + ` AND e.kind='answer' AND b.owner_term=e.term_id AND b.state='answered'`,
	"blocker.resolve": metricsBlocker + ` AND e.kind IN ('check_answer','follow_up') AND b.lead_term=e.term_id
		AND (e.kind='follow_up')=(b.mode='record') AND b.state='closed' AND b.reason='resolved'`,
	"delivery.submit": `SELECT d.created_at AS handled_at FROM public.work_deliveries d
		LEFT JOIN public.work_deliveries prev ON prev.item_id=d.item_id AND prev.version=d.version-1 AND prev.lead_term=d.lead_term
		LEFT JOIN public.work_reviews q ON q.delivery_id=prev.id
		WHERE e.kind IN ('prepare','revise') AND d.item_id=e.item_id AND d.id=@delivery AND d.lead_term=e.term_id
		AND e.source_id=coalesce(q.id,d.lead_term) AND (e.kind='revise')=coalesce(q.status='changes_requested',false)
		AND (e.kind='prepare' OR e.delivery_id=prev.id)`,
	"review.decide": `SELECT d.decided_at AS handled_at FROM public.work_decisions d
		JOIN public.work_reviews q ON q.id=d.review_id AND q.item_id=d.item_id
		WHERE e.kind='review' AND d.item_id=e.item_id AND d.id=@decision AND d.seq=@seq AND d.actor_term=e.term_id
		AND q.id=e.source_id AND q.delivery_id=e.delivery_id AND q.reviewer_term=e.term_id`,
	"round.vote": `SELECT v.created_at AS handled_at FROM public.review_votes v
		JOIN public.review_rounds r ON r.id=v.round_id
		JOIN public.work_reviews q ON q.id=r.review_id AND q.item_id=r.item_id
		WHERE e.kind='review' AND q.item_id=e.item_id AND r.id=@round AND v.seat_term=e.term_id
		AND q.id=e.source_id AND q.delivery_id=e.delivery_id AND v.created_at=@now`,
}

const metricsOffer = `SELECT o.closed_at AS handled_at FROM public.work_offers o WHERE e.kind='accept_offer'
	AND o.item_id=e.item_id AND o.id=e.source_id AND o.id=@offer AND o.slot=e.slot
	AND o.applicant_id=e.user_id AND o.applicant_epoch=e.epoch`

const metricsBlocker = `SELECT b.updated_at AS handled_at FROM public.work_blockers b
	WHERE b.item_id=e.item_id AND b.id=e.source_id AND b.id=@blocker`
