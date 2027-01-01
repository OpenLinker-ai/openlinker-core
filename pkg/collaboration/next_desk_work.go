package collaboration

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

func init() { deskSource("work", deskWork) }

func deskKeys(q deskQuery, ids []string) ([]string, string) {
	if len(q.Keys) > 0 || len(ids) < q.Limit {
		return ids, ""
	}
	return ids, ids[len(ids)-1]
}

func deskAfter(q deskQuery) any {
	if q.After == "" {
		return nil
	}
	return q.After
}

func deskWork(c *command, q deskQuery) ([]deskAction, string, error) {
	keys := q.Keys
	after := ""
	if len(keys) == 0 {
		rows, err := q.firstRows(c, `SELECT z.item_id::text FROM (
 SELECT item_id FROM work_terms WHERE user_id=$1 AND epoch=$2 AND ended_at IS NULL
 UNION SELECT item_id FROM work_offers WHERE applicant_id=$1 AND applicant_epoch=$2 AND closed_at IS NULL
 ) z CROSS JOIN LATERAL (
 SELECT closed_at,cleared_at,frozen_at,body_until,hold_until FROM work_items WHERE id=z.item_id LIMIT 1
 ) i WHERE i.closed_at IS NULL
 AND i.cleared_at IS NULL AND i.frozen_at IS NULL AND (i.body_until IS NULL OR i.body_until>$4)
 AND (i.hold_until IS NULL OR i.hold_until>$4)
 AND ($3::uuid IS NULL OR z.item_id>$3)
 ORDER BY z.item_id LIMIT $5`, c.actor, c.epoch, deskAfter(q), c.now, q.Limit)
		if err != nil {
			return nil, "", err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return nil, "", err
		}
		keys, after = deskKeys(q, ids)
	}
	if len(keys) == 0 {
		return nil, after, nil
	}
	actions, err := deskEntries(c, keys, q.Purpose)
	if err != nil {
		return nil, "", err
	}
	if q.Purpose == "closeout" {
		return slices.DeleteFunc(actions, func(a deskAction) bool { return !a.effective.After(c.now) && a.Route != "checks" }), after, nil
	}
	wait, err := deskWaiting(c, keys)
	if err != nil {
		return nil, "", err
	}
	actions = append(actions, wait...)
	if q.Purpose == "handover" {
		duties, err := deskTerms(c, keys)
		if err != nil {
			return nil, "", err
		}
		actions = append(actions, duties...)
	}
	return actions, after, nil
}

func deskRole(slot string) string {
	if strings.HasPrefix(slot, "R") {
		return "R"
	}
	return slot
}

func deskInboxTarget(e inboxEntry) M {
	target := inboxEntryTarget(e)
	target["action_ref"], target["slot"] = e.id, e.slot
	if e.kind == "verify_offer" {
		target["offer_id"] = e.source
	}
	return target
}

func (r *deskRow) targetView() M {
	if r.vacantSlot != "" {
		return deskInboxTarget(inboxEntry{id: r.legacy, item: r.ItemID, slot: r.vacantSlot, kind: r.Kind})
	}
	return r.Target
}

func deskEntries(c *command, keys []string, purpose string) ([]deskAction, error) {
	args := inboxArgs(c)
	args["parts"], args["files"], args["scan"] = c.feature("parts") != "disabled", c.feature("files") != "disabled", fileScanPolicy
	args["items"], args["deployment"] = keys, c.deployment
	rows, err := c.tx.Query(c.ctx, `SELECT e.id::text,e.item_id::text,e.kind,e.slot,
 CASE WHEN e.kind='fill_seat' THEN '' ELSE e.source_id::text END,COALESCE(e.delivery_id::text,''),
 e.available_since,e.due_at,e.hard_until,e.snooze_until,e.snooze_version,e.preference_policy,e.requested_until`+inboxListFields+`,
 COALESCE(d.action_ref::text,''),COALESCE(d.revision,0),i.revision,COALESCE(o.version,0)
 FROM work_inbox_entries e `+inboxJoins+`
 LEFT JOIN part_children ch ON ch.child_id=i.id
 LEFT JOIN work_desk_occurrences d ON d.legacy_id=e.id AND d.user_id=e.user_id AND d.epoch=e.epoch
    AND d.item_id=e.item_id AND d.ended_at IS NULL AND d.deployment=@deployment
 WHERE e.expires_at IS NULL AND e.item_id=ANY(@items::uuid[]) AND `+inboxVisible, args)
	if err != nil {
		return nil, err
	}
	type entry struct {
		e                    inboxEntry
		ref                  string
		version, item, offer int64
	}
	records := make([]entry, 0, len(keys)*2+min(len(keys), 16))
	var record entry
	var due, hard, until, requested *time.Time
	e := &record.e
	_, err = pgx.ForEachRow(rows, []any{&e.id, &e.item, &e.kind, &e.slot, &e.source, &e.delivery, &e.since, &due, &hard, &until, &e.version, &e.policy, &requested,
		&e.code, &e.round, &e.roundID, &e.child, &e.canTake, &e.canDecide, &e.canPreview, &record.ref, &record.version, &record.item, &record.offer}, func() error {
		e.since = e.since.UTC()
		e.due, e.hard, e.snoozeEnd, e.requested = inboxTime(due), inboxTime(hard), inboxTime(until), inboxTime(requested)
		records = append(records, record)
		return nil
	})
	if err != nil {
		return nil, err
	}
	childKeys, deliveries := []string{}, []string{}
	for i := range records {
		r := &records[i]
		if r.ref == "" {
			return nil, fail(503, "source_unavailable")
		}
		if r.e.child {
			childKeys = append(childKeys, r.e.item)
		}
		if r.e.kind == "review" {
			deliveries = append(deliveries, r.e.delivery)
		}
	}
	scopes, err := deskChildren(c, childKeys)
	if err != nil {
		return nil, err
	}
	proof := map[string]string{}
	if len(deliveries) > 0 {
		if deskProofStatus != nil {
			proof, err = deskProofStatus(c, deliveries)
			if err != nil {
				return nil, err
			}
		} else {
			var enabled bool
			if err = c.tx.QueryRow(c.ctx, "SELECT to_regclass('public.work_delivery_attestations') IS NOT NULL").Scan(&enabled); err != nil {
				return nil, err
			}
			if enabled {
				return nil, fail(503, "source_unavailable")
			}
		}
	}
	out := make([]deskAction, 0, len(records))
	for index := range records {
		r := &records[index]
		e := r.e
		child := scopes[e.item]
		allowed := inboxAllowed(c, e, child)
		a := deskAction{Key: e.item, Occurrence: r.ref, Version: strconv.FormatInt(r.version, 10), ItemID: e.item,
			Kind: e.kind, Role: deskRole(e.slot), Lane: "mine", Route: "item", Object: e.item, Label: e.code,
			Since: e.since, Due: e.due, Hard: e.hard, Allowed: allowed, legacy: e.id, preference: e.version, policy: e.policy,
			requested: e.requested, effective: e.snoozeEnd, Condition: "J" + strconv.FormatInt(r.item, 10)}
		if e.kind == "fill_seat" && e.slot != "" {
			a.vacantSlot = e.slot
		} else {
			a.Target = deskInboxTarget(e)
		}
		if e.child && !child.canWork() && (e.kind == "prepare" || e.kind == "revise" || e.kind == "follow_up") {
			a.Kind, a.Reason = "confirm_child", "child_confirmation"
			if child.disabled {
				a.Lane = "verify"
				a.Disposition = "unknown"
			} else if child.view["state"] == "detached" {
				a.Lane = "waiting"
			} else {
				a.Allowed = deskLegal(c, "part.confirm")
			}
		}
		switch e.kind {
		case "accept_offer", "verify_offer":
			a.Role = "O"
			a.Condition = "F" + strconv.FormatInt(r.offer, 10)
			if e.kind == "accept_offer" {
				a.ItemID, a.Label, a.Route, a.Object, a.Role = "", "", "offer", e.source, deskRole(e.slot)
			}
		case "fill_seat":
			a.Role, a.Disposition = "O", "vacant"
		case "review":
			a.delivery, a.review, a.round = e.delivery, e.source, e.roundID
			if e.round {
				a.Condition = "V1"
			}
			if status, ok := proof[e.delivery]; ok {
				a.Route = "checks"
				a.Version += "." + status
				if status != "ok" {
					a.Lane, a.Reason, a.Allowed = "verify", "proof_unavailable", []string{}
				} else if e.round {
					a.Allowed = deskLegal(c, "required.vote")
				} else {
					a.Allowed = deskLegal(c, "required.decide")
				}
			}
		case "answer":
			a.Role = "O"
		}
		if len(a.Allowed) == 0 && a.Lane == "mine" {
			a.Lane, a.Reason = "verify", "source_blocked"
		}
		if purpose != "desk" && a.Lane == "verify" && a.Disposition == "" {
			a.Disposition = "unknown"
		}
		out = append(out, a)
	}
	return out, nil
}

func deskChildren(c *command, keys []string) (map[string]childActionScope, error) {
	scopes := map[string]childActionScope{}
	if len(keys) == 0 {
		return scopes, nil
	}
	for _, key := range keys {
		scopes[key] = childActionScope{disabled: true}
	}
	if c.feature("parts") == "disabled" {
		return scopes, nil
	}
	stale, err := inboxIDs(c, "SELECT l.child_id::text"+partsStaleLink+" AND l.child_id=ANY($6::uuid[])", nil, c.mode != "on", c.incarnation, c.inviteEpoch, c.now, keys)
	if err != nil {
		return nil, err
	}
	items, err := deskAudience(c, keys)
	if err != nil {
		return nil, err
	}
	rows, err := c.tx.Query(c.ctx, `SELECT ch.child_id::text,ch.state,ch.purpose,ch.purpose_ref::text,ch.generation,ch.link_revision,
 COALESCE(ch.confirmed_term::text,''),COALESCE(ch.confirmation_ref,''),COALESCE(l.coordinator_term::text,'')
 FROM part_children ch LEFT JOIN part_links l ON ch.child_id=l.child_id WHERE ch.child_id=ANY($1::uuid[])`, keys)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var child, state, purpose, purposeRef, confirmed, confirmation, coordinator string
		var generation, revision int64
		if err = rows.Scan(&child, &state, &purpose, &purposeRef, &generation, &revision, &confirmed, &confirmation, &coordinator); err != nil {
			return nil, err
		}
		i := items[child]
		if i == nil {
			continue
		}
		if state == "linked" && (coordinator == "" || slices.Contains(stale, child)) {
			state = "detached"
		}
		ref := c.digest("parts.child", M{"generation": generation, "link_revision": revision, "coordinator": coordinator,
			"purpose_ref": purposeRef, "audience": partsRecipientRef(c, i), "state": state, "purpose": purpose})
		lead := i.seat("L")
		valid := state == "linked" || state == "standalone" && lead != nil && confirmed == lead.ID && confirmation == ref
		scopes[child] = childActionScope{view: M{"state": state, "confirmed": valid}}
	}
	return scopes, rows.Err()
}

const deskAudienceSQL = `SELECT t.item_id::text,i.reviewer_count,t.id::text,t.slot,t.user_id::text,t.epoch,t.term_code,
 t.person_ref,t.term_ref::text,t.version,COALESCE(u.display_name,''),a.display_revision
 FROM work_terms t JOIN work_items i ON i.id=t.item_id
 JOIN work_accounts a ON a.user_id=t.user_id AND a.epoch=t.epoch AND a.eligible
 JOIN users u ON u.id=t.user_id WHERE t.item_id=ANY($1::uuid[]) AND t.ended_at IS NULL ORDER BY t.item_id,t.slot`

func deskAudience(c *command, keys []string) (map[string]*item, error) {
	rows, err := c.tx.Query(c.ctx, deskAudienceSQL, keys)
	if err != nil {
		return nil, err
	}
	return deskAudienceRows(rows)
}

func deskAudienceRows(rows pgx.Rows) (map[string]*item, error) {
	var err error
	defer rows.Close()
	items := map[string]*item{}
	for rows.Next() {
		var id string
		var n int64
		var t term
		if err = rows.Scan(&id, &n, &t.ID, &t.Slot, &t.UserID, &t.Epoch, &t.Code, &t.PersonRef, &t.Ref, &t.Version, &t.DisplayName, &t.DisplayVersion); err != nil {
			return nil, err
		}
		i := items[id]
		if i == nil {
			i = &item{ID: id, ReviewerCount: n}
			items[id] = i
		}
		i.Terms = append(i.Terms, t)
	}
	return items, rows.Err()
}

func deskWaiting(c *command, keys []string) ([]deskAction, error) {
	rows, err := c.tx.Query(c.ctx, `SELECT i.id::text,i.item_code,t.id::text,t.slot,i.due_at,
 b.id::text,b.created_at,b.version,d.action_ref::text,e.id::text,
 q.id::text,q.created_at
 FROM work_terms t JOIN work_items i ON i.id=t.item_id
 JOIN work_terms own ON own.item_id=i.id AND own.slot='O' AND own.ended_at IS NULL
 JOIN work_accounts a ON a.user_id=own.user_id AND a.epoch=own.epoch AND a.eligible
 LEFT JOIN work_blockers b ON b.item_id=i.id AND b.state='open' AND b.mode='ask_owner' AND b.owner_term=own.id AND b.lead_term=t.id
 LEFT JOIN work_inbox_entries e ON e.item_id=b.item_id AND e.source_id=b.id AND e.kind='answer'
   AND e.term_id=own.id AND e.user_id=own.user_id AND e.epoch=own.epoch AND own.user_id<>t.user_id
 LEFT JOIN work_desk_occurrences d ON d.legacy_id=e.id AND d.ended_at IS NULL
 LEFT JOIN work_reviews q ON q.item_id=i.id AND q.status='pending' AND (q.lead_term=t.id OR EXISTS(
    SELECT 1 FROM review_rounds r JOIN review_votes v ON v.round_id=r.id
    WHERE r.review_id=q.id AND v.seat_term=t.id))
 WHERE t.item_id=ANY($1::uuid[]) AND t.user_id=$2 AND t.epoch=$3 AND t.ended_at IS NULL AND t.slot<>'O'
 AND i.closed_at IS NULL AND i.frozen_at IS NULL AND i.cleared_at IS NULL AND (i.body_until IS NULL OR i.body_until>$4)
 AND ((i.state='working' AND b.id IS NOT NULL) OR (i.state='review' AND q.id IS NOT NULL
 AND COALESCE(`+inboxReviewFileDeadline+`>$4,true) AND NOT EXISTS(
 SELECT 1 FROM work_recipients r JOIN work_terms u ON u.id=r.term_id LEFT JOIN work_accounts au
 ON au.user_id=u.user_id AND au.epoch=u.epoch AND au.eligible WHERE r.delivery_id=q.delivery_id
 AND (u.ended_at IS NOT NULL OR au.user_id IS NULL))))`, keys, c.actor, c.epoch, c.now)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (deskAction, error) {
		var a deskAction
		var termID, slot string
		var blocker, review, recipient, legacy *string
		var due, opened, submitted *time.Time
		var version *int64
		if err := row.Scan(&a.ItemID, &a.Label, &termID, &slot, &due, &blocker, &opened, &version, &recipient, &legacy, &review, &submitted); err != nil {
			return a, err
		}
		a.Key, a.Route, a.Role, a.Object, a.Lane, a.Due = a.ItemID, "item", deskRole(slot), a.ItemID, "waiting", inboxTime(due)
		a.Target = M{"item_id": a.ItemID}
		if blocker != nil {
			a.Kind, a.Reason, a.Since, a.Occurrence, a.Version = "wait_answer", "answer_pending", inboxTime(opened), *blocker+termID, fmt.Sprint(*version)
			a.Target["blocker_id"] = *blocker
			if recipient != nil && legacy != nil {
				a.recipient = deskOpaque(c, "recipient", *blocker, *recipient)
				a.recipientKey = *legacy
			}
		} else {
			a.Kind, a.Reason, a.Since, a.Occurrence, a.Version = "wait_review", "round_pending", inboxTime(submitted), *review+termID, "1"
		}
		return a, nil
	})
}

func deskTerms(c *command, keys []string) ([]deskAction, error) {
	rows, err := c.tx.Query(c.ctx, `SELECT i.id::text,i.item_code,i.revision,t.id::text,t.version,t.slot,t.started_at,
 EXISTS(SELECT 1 FROM work_terms own JOIN work_accounts u ON u.user_id=own.user_id AND u.eligible AND u.epoch=own.epoch
    WHERE own.item_id=i.id AND own.slot='O' AND own.ended_at IS NULL)
 FROM work_terms t JOIN work_items i ON i.id=t.item_id
 WHERE t.item_id=ANY($1::uuid[]) AND t.user_id=$2 AND t.epoch=$3 AND t.ended_at IS NULL AND i.closed_at IS NULL
 AND i.cleared_at IS NULL AND i.frozen_at IS NULL AND (i.body_until IS NULL OR i.body_until>$4)`,
		keys, c.actor, c.epoch, c.now)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (deskAction, error) {
		var a deskAction
		var revision, version int64
		var slot string
		var owner bool
		if err := row.Scan(&a.ItemID, &a.Label, &revision, &a.Occurrence, &version, &slot, &a.Since, &owner); err != nil {
			return a, err
		}
		a.Key, a.Role, a.Route, a.Object, a.Lane, a.Version = a.ItemID, deskRole(slot), "item", a.ItemID, "mine", fmt.Sprintf("%d.%d", revision, version)
		a.Target = M{"item_id": a.ItemID, "term_id": a.Occurrence}
		a.Kind = map[string]string{"O": "owner", "L": "lead", "R": "reviewer"}[a.Role]
		if !owner {
			a.Disposition, a.Label, a.Reason = "specialist", "", "owner_unavailable"
		} else if a.Role == "O" {
			a.Condition = fmt.Sprint("J", revision)
			a.Reason = "owner_retained"
		} else {
			a.Condition = fmt.Sprint("T", version)
			a.Allowed = []string{"term.end"}
		}
		return a, nil
	})
}
