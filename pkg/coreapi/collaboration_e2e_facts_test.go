package coreapi_test

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
)

const factsQuery = `
WITH d AS (
    SELECT * FROM work_deliveries WHERE item_id=$1
), q AS (
    SELECT * FROM work_reviews WHERE item_id=$1
), a AS (
    SELECT * FROM work_decisions WHERE item_id=$1
), recipients AS (
    SELECT * FROM work_recipients WHERE item_id=$1
), terms AS (
    SELECT * FROM work_terms WHERE item_id=$1
), versions AS (
    SELECT d.version, d.id, q.status, q.void_reason, a.id AS decision,
           q.lead_term=d.lead_term AND q.review_mode='single'
           AND (SELECT count(*)=3 FROM recipients WHERE delivery_id=d.id)
           AND EXISTS(SELECT 1 FROM recipients WHERE delivery_id=d.id AND slot='O')
           AND EXISTS(SELECT 1 FROM recipients WHERE delivery_id=d.id AND slot='L' AND term_id=d.lead_term)
           AND EXISTS(SELECT 1 FROM recipients WHERE delivery_id=d.id AND slot='R1' AND term_id=q.reviewer_term)
           AND ((q.status='pending')=(q.closed_at IS NULL))
           AND ((q.status='void')=(q.void_reason IS NOT NULL))
           AND ((q.status IN ('accepted','changes_requested'))=(a.id IS NOT NULL))
           AND (a.id IS NULL OR (
               a.outcome=q.status AND a.actor_term=q.reviewer_term
               AND EXISTS(SELECT 1 FROM terms t WHERE t.id=a.actor_term
                   AND t.from_seq<=a.seq AND (t.to_seq IS NULL OR a.seq<t.to_seq))
               AND CASE WHEN q.status='accepted' THEN a.reason IS NULL AND jsonb_array_length(a.criterion_ids)=2
                        ELSE a.reason IS NOT NULL AND jsonb_array_length(a.criterion_ids)=1 END
           ))
           AND (q.status<>'pending' OR NOT EXISTS (
               SELECT 1 FROM recipients r JOIN terms t ON r.term_id=t.id
               JOIN work_accounts w ON w.user_id=t.user_id
               WHERE r.delivery_id=d.id AND (t.ended_at IS NOT NULL OR NOT w.eligible OR w.epoch<>t.epoch)
           )) AS valid
    FROM d LEFT JOIN q ON q.delivery_id=d.id LEFT JOIN a ON a.review_id=q.id
)
SELECT jsonb_build_object(
    'db_time',clock_timestamp(),'mode_epoch',m.mode_epoch,'mode',m.mode,
    'notices',m.notices_enabled,'sources',m.sources_enabled,'p1_sources',m.p1_sources_enabled,
    'state',i.state,'revision',i.revision,'next_version',i.next_version,'frozen',i.frozen_at IS NOT NULL,
    'deliveries',(SELECT count(*) FROM d),'reviews',(SELECT count(*) FROM q),
    'decisions',(SELECT count(*) FROM a),'recipients',(SELECT count(*) FROM recipients),
    'pending',(SELECT count(*) FROM q WHERE status='pending'),
    'accepted',(SELECT count(*) FROM q WHERE status='accepted'),
    'versions',ARRAY(SELECT status||COALESCE(':'||void_reason,'') FROM versions ORDER BY version),
    'active_terms',ARRAY(SELECT slot FROM terms WHERE ended_at IS NULL ORDER BY slot),
    'ended_terms',(SELECT count(*) FROM terms WHERE ended_at IS NOT NULL),
    'events',(SELECT count(*) FROM work_events WHERE item_id=i.id),
    'offers_open',(SELECT count(*) FROM work_offers WHERE item_id=i.id AND stage IN ('issued','applied','verified')),
    'questions_open',(SELECT count(*) FROM work_blockers WHERE item_id=i.id AND state IN ('open','answered')),
    'consumed',(SELECT count(*) FROM work_previews WHERE item_id=i.id AND used_at IS NOT NULL),
    'rounds',(SELECT count(*) FROM review_rounds WHERE item_id=i.id),
    'violations',(SELECT count(*) FROM versions WHERE valid IS NOT TRUE),
    'no_gaps',(SELECT count(*)=0 OR (min(version)=1 AND count(DISTINCT version)=max(version)) FROM d),
    'correct_pointer',i.accepted_delivery_id IS NOT DISTINCT FROM (SELECT id FROM versions WHERE status='accepted'),
    'one_item',(SELECT count(*)=1 FROM work_creations WHERE item_id=i.id),
    'logical_deadlines',i.closed_at IS NULL OR (
        i.body_until=i.closed_at+interval '2160 hours' AND i.hold_until=i.closed_at+interval '8760 hours'
    ),
    'same_person_conflicts',(SELECT count(*) FROM terms l JOIN terms r ON l.user_id=r.user_id
       WHERE l.slot='L' AND r.slot='R1' AND r.started_at>=l.started_at),
    'private_ticket_fields',(SELECT count(*) FROM work_operations o WHERE o.item_id=i.id AND
      (o.result ?| ARRAY['key','fragment','token','confirmation','disclosure','check_code','draft','summary','findings','reason']
       OR o.target ?| ARRAY['key','token','check_code','input','draft']))
), COALESCE((SELECT jsonb_object_agg(a.id,to_jsonb(a)) FROM a),'{}'::jsonb)
FROM work_items i CROSS JOIN work_mode m WHERE i.id=$1 AND m.singleton
`

func (s *scenario) checkFacts(state string, statuses ...string) obj {
	s.t.Helper()
	var data, decisions obj
	checkSQL(s.t, s.pools[1].QueryRow(s.t.Context(), factsQuery, s.id).Scan(&data, &decisions))
	if statuses == nil {
		statuses = []string{}
	}
	accepted, pending, decisionCount := 0, 0, 0
	for _, kind := range statuses {
		switch kind {
		case "pending":
			pending++
		case "accepted":
			accepted++
			decisionCount++
		case "changes_requested":
			decisionCount++
		default:
			if !strings.HasPrefix(kind, "void:") {
				s.t.Fatal("invalid expected request status")
			}
		}
	}
	expected := obj{
		"state": state, "next_version": len(statuses) + 1, "versions": statuses,
		"deliveries": len(statuses), "reviews": len(statuses), "recipients": 3 * len(statuses),
		"decisions": decisionCount, "accepted": accepted, "pending": pending, "rounds": 0,
		"violations": 0, "same_person_conflicts": 0, "no_gaps": true, "correct_pointer": true,
		"logical_deadlines": true, "one_item": true, "private_ticket_fields": 0,
		"mode": "on", "notices": false, "sources": false, "p1_sources": false,
	}
	if state == "accepted" || state == "canceled" || state == "review" {
		expected["offers_open"] = 0
		expected["questions_open"] = 0
	}
	s.snapshots = append(s.snapshots, obj{"expected": expected, "actual": data, "http_step": len(s.calls)})
	s.match(data, expected)
	s.equal("review iff one pending", state == "review", pending == 1)
	s.equal("accepted iff one signed", state == "accepted", accepted == 1)
	for id, original := range s.history[s.id] {
		s.equal("previous decision remains unchanged", decisions[id], original)
	}
	s.history[s.id] = decisions
	return data
}

func (s *scenario) activeCount(u person, slot string) int {
	s.t.Helper()
	var n int
	checkSQL(s.t, s.pools[1].QueryRow(s.t.Context(), `SELECT count(*) FROM work_terms
        WHERE user_id=$1 AND slot=$2 AND ended_at IS NULL`, u.id, slot).Scan(&n))
	return n
}

func (s *scenario) checkTicketState(op operation, expected string) {
	s.t.Helper()
	var status string
	var secret, consistent bool
	checkSQL(s.t, s.pools[1].QueryRow(s.t.Context(), `
        SELECT state, strpos(to_jsonb(o)::text,$3)>0,
             ((state='committed')=(result IS NOT NULL))
        FROM work_operations o WHERE op_ref=$1 AND user_id=$2 AND intent_id=$4 AND kind=$5`,
		op.ref, op.request.actor.id, op.request.key, op.intent, op.request.action).Scan(&status, &secret, &consistent))
	s.equal("ticket durable state "+op.request.alias, status, expected)
	s.equal("no clear key", secret, false)
	s.equal("ticket result", consistent, true)
	s.report["ticket_"+op.request.alias] = status
}

func (s *scenario) fixtureMutation(sql, value, kind string) {
	s.t.Helper()
	var stamp time.Time
	checkSQL(s.t, s.pools[0].QueryRow(s.t.Context(), sql, value).Scan(&stamp))
	s.snapshots = append(s.snapshots, obj{"fixture": kind, "db_time": stamp, "http_step": len(s.calls)})
}

func (s *scenario) disable(u person) {
	s.t.Helper()
	s.fixtureMutation(`UPDATE users SET disabled_at=clock_timestamp()
        WHERE id=$1 AND disabled_at IS NULL RETURNING disabled_at`, u.id, "disable_"+u.alias)
}

func (s *scenario) expireBody() {
	s.t.Helper()
	s.fixtureMutation(`UPDATE work_items SET closed_at=clock_timestamp()-interval '91 days',
        body_until=clock_timestamp()-interval '1 day',hold_until=clock_timestamp()+interval '274 days'
        WHERE id=$1 AND closed_at IS NOT NULL RETURNING clock_timestamp()`, s.id, "advance_to_day_91")
}

func (s *scenario) expireProof() {
	s.t.Helper()
	s.fixtureMutation(`UPDATE work_items SET hold_until=clock_timestamp()
        WHERE id=$1 AND body_until<=clock_timestamp() RETURNING clock_timestamp()`, s.id, "reach_proof_deadline")
}

func (s *scenario) switchMode(mode string) {
	s.t.Helper()
	cfg := s.config
	cfg.WorkItemsMode = mode
	if mode == "blocked" {
		s.t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			var current string
			checkSQL(s.t, s.pools[0].QueryRow(ctx, "SELECT mode FROM work_mode WHERE singleton").Scan(&current))
			if current == "on" {
				return
			}
			if current == "blocked" {
				cfg.WorkItemsMode = "drain"
				checkSQL(s.t, collaboration.ChangeMode(ctx, s.pools[0], &cfg))
			}
			cfg.WorkItemsMode = "on"
			checkSQL(s.t, collaboration.ChangeMode(ctx, s.pools[0], &cfg))
		})
	}
	checkSQL(s.t, collaboration.ChangeMode(s.t.Context(), s.pools[0], &cfg))
	var current string
	var epoch int64
	var stamp time.Time
	checkSQL(s.t, s.pools[1].QueryRow(s.t.Context(), "SELECT mode,mode_epoch,clock_timestamp() FROM work_mode WHERE singleton").Scan(&current, &epoch, &stamp))
	s.equal(fmt.Sprintf("mode switch %s", mode), current, mode)
	s.snapshots = append(s.snapshots, obj{"mode": current, "mode_epoch": epoch, "db_time": stamp, "http_step": len(s.calls)})
}
