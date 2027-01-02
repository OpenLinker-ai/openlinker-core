package collaboration

import (
	"bytes"

	"github.com/jackc/pgx/v5"
)

func reviewWithdrawal(kind string) bool {
	return kind == "review.withdraw" || kind == "round.withdraw"
}

func reviewAnswerGuard(c *command, _ M) error {
	_, _, err := c.reviewForAction(false)
	return err
}

func (c *command) reviewForAction(lock bool) (*item, *reviewRequest, error) {
	i, err := c.myItem(str(c.target, "item_id"))
	if err != nil {
		return nil, nil, err
	}
	if i.cleared(c.now) {
		return nil, nil, fail(404, "unavailable")
	}
	q, err := c.reviewLookup(i, c.target, lock)
	if err != nil {
		return nil, nil, err
	}
	withdraw := reviewWithdrawal(c.kind)
	if c.termID != "" && c.termID != q.myTerm || withdraw && (q.mySlot != "L" || q.myTerm != q.lead) || !withdraw && !q.canDecide() {
		return nil, nil, fail(404, "unavailable")
	}
	if !withdraw {
		if err = requiredLegacyGuard(c, i, c.kind); err != nil {
			return nil, nil, err
		}
	}
	if lock || c.opRef == "" || len(c.input) != 0 {
		if obj(c.input, "base") == nil || withdraw && !exact(c.input, "base") ||
			!withdraw && (!exact(c.input, "base", "decision") || obj(c.input, "decision") == nil) {
			return nil, nil, fail(422, "invalid_review")
		}
	}
	c.bind(i.ID, q.myTerm)
	return i, q, nil
}

func reviewAnswer(c *command) (M, error) {
	i, q, err := c.reviewForAction(true)
	if err != nil {
		return nil, err
	}
	if q.status != "pending" || i.State != "review" || i.Frozen || i.ClosedAt != nil {
		return nil, fail(409, "review_closed")
	}
	if c.kind == "round.vote" {
		if err = c.match("V", q.seatVersion); err != nil {
			return nil, err
		}
		if q.seatVersion != 1 {
			return nil, fail(409, "stale_revision")
		}
	} else if err = c.match("J", i.Revision); err != nil {
		return nil, err
	}
	if !bytes.Equal(canonical(q.base()), canonical(c.input["base"])) {
		return nil, fail(409, "changed_audience")
	}
	if reviewWithdrawal(c.kind) {
		if err = c.reviewTime(i); err != nil {
			return nil, err
		}
		if err = c.voidReview(i, "withdrawn"); err != nil {
			return nil, err
		}
		result := M{"item_id": i.ID, "revision": c.revision(i), "delivery_id": q.delivery, "outcome": "void"}
		q.identify(result)
		return result, nil
	}
	decision := obj(c.input, "decision")
	outcome, err := c.checkReviewDecision(i, q, decision)
	if err != nil {
		return nil, err
	}
	if q.round != "" {
		return c.saveReviewVote(i, q, decision, outcome)
	}
	if err = c.finishReview(i, q, outcome); err != nil {
		return nil, err
	}
	decisionID := id()
	_, err = c.tx.Exec(c.ctx, `INSERT INTO work_decisions
		(id,item_id,review_id,actor_term,seq,outcome,criterion_ids,reason,decided_at,decision_ref)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`,
		decisionID, i.ID, q.id, q.myTerm, i.Revision, outcome, decision["criterion_ids"], decision["reason"], c.now, id())
	if err != nil {
		return nil, err
	}
	return M{"item_id": i.ID, "revision": c.revision(i), "delivery_id": q.delivery, "review_id": q.id, "decision_id": decisionID, "outcome": outcome}, nil
}

func (c *command) reviewTime(i *item) error {
	if err := c.resample(); err != nil {
		return err
	}
	if err := c.normalize(i); err != nil {
		return err
	}
	if c.normalized {
		return errNormalized
	}
	return nil
}

func (c *command) checkReviewDecision(i *item, q *reviewRequest, decision M) (string, error) {
	if err := c.reviewRoster(i); err != nil {
		return "", err
	}
	if q.version != i.NextVersion-1 || q.briefRef != i.BriefRef || q.lead != i.seat("L").ID ||
		(q.round != "") != (i.ReviewMode == "unanimous") || q.round == "" && q.reviewer != i.seat("R1").ID {
		return "", fail(409, "changed_audience")
	}
	body, err := c.reviewBody(i, q)
	if err != nil {
		return "", err
	}
	audience, _, err := c.reviewAudience(i, q)
	if err != nil {
		return "", err
	}
	findings := list(body, "findings")
	if !bytes.Equal(canonical(c.audience(i)), canonical(audience)) ||
		q.manifestRef != c.reviewManifest(i, q.version, audience, body) || !reviewFindingsValid(list(i.Brief, "criteria"), findings) {
		return "", fail(409, "changed_audience")
	}
	if !reviewDecisionValid(findings, decision) {
		return "", fail(422, "invalid_decision")
	}
	outcome := str(decision, "outcome")
	if q.round != "" {
		outcome, err = c.reviewRoundOutcome(i, q, findings, outcome)
		if err != nil {
			return "", err
		}
	}
	if err = c.reviewTime(i); err != nil {
		return "", err
	}
	if err = c.decisionHooks(i, q.delivery); err != nil {
		return "", err
	}
	if err = c.reviewTime(i); err != nil {
		return "", err
	}
	if c.required != nil {
		if err = c.required.check(c, i); err != nil {
			return "", err
		}
	}
	return outcome, nil
}

func (c *command) reviewRoundOutcome(i *item, q *reviewRequest, findings []any, outcome string) (string, error) {
	if q.setRef != c.reviewSetRef(i, q.round, q.delivery) {
		return "", fail(409, "changed_audience")
	}
	rows, err := c.tx.Query(c.ctx, `SELECT m.slot,m.term_id::text,m.user_id::text,m.epoch,m.seat_version,
		coalesce(v.outcome,''),v.criterion_ids,v.reason IS NULL
		FROM round_members m LEFT JOIN review_votes v ON v.round_id=m.round_id AND v.seat_term=m.term_id
		WHERE m.round_id=$1 ORDER BY m.slot FOR UPDATE OF m`, q.round)
	if err != nil {
		return "", err
	}
	members, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (reviewMember, error) {
		var seat reviewMember
		var selected []any
		var noReason bool
		if err := row.Scan(&seat.slot, &seat.term, &seat.user, &seat.epoch, &seat.version, &seat.vote, &selected, &noReason); err != nil {
			return seat, err
		}
		t := i.seat(seat.slot)
		if t == nil || t.ID != seat.term || t.UserID != seat.user || t.Epoch != seat.epoch ||
			seat.vote != "" && (!noReason || !reviewCoverage(findings, "accepted", selected)) {
			return seat, fail(409, "changed_audience")
		}
		return seat, nil
	})
	if err != nil {
		return "", err
	}
	verdict, ok := reviewVoteOutcome(members, q.myTerm, outcome)
	if !ok || int64(len(members)) != i.ReviewerCount {
		return "", fail(409, "changed_audience")
	}
	return verdict, nil
}

func (c *command) saveReviewVote(i *item, q *reviewRequest, decision M, outcome string) (M, error) {
	tag, err := c.tx.Exec(c.ctx, `UPDATE round_members SET seat_version=2
		WHERE round_id=$1 AND term_id=$2 AND user_id=$3 AND epoch=$4 AND seat_version=1`, q.round, q.myTerm, c.actor, c.epoch)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != 1 {
		return nil, fail(409, "stale_revision")
	}
	vote := id()
	_, err = c.tx.Exec(c.ctx, `INSERT INTO review_votes
		(id,round_id,seat_term,outcome,criterion_ids,reason,created_at) VALUES($1,$2,$3,$4,$5,$6,$7)`,
		vote, q.round, q.myTerm, decision["outcome"], decision["criterion_ids"], decision["reason"], c.now)
	if err != nil {
		return nil, err
	}
	result := M{"vote_id": vote, "round_id": q.round, "outcome": outcome}
	if outcome == "recorded" {
		if err = c.onItem(i, c.kind); err != nil {
			return nil, err
		}
		return result, nil
	}
	if err = c.finishReview(i, q, outcome); err != nil {
		return nil, err
	}
	resultID := id()
	_, err = c.tx.Exec(c.ctx, `INSERT INTO round_results
		(id,round_id,verdict,decisive_vote,decided_at,decision_ref) VALUES($1,$2,$3,$4,$5,$6)`,
		resultID, q.round, outcome, vote, c.now, id())
	if err != nil {
		return nil, err
	}
	result["result_id"] = resultID
	return result, nil
}

func reviewRoundEvent(c *command, i *item, event string) error {
	if event != "round.vote" || str(c.metadata, "result_id") == "" || i.ID != c.itemID {
		return nil
	}
	tag, err := c.tx.Exec(c.ctx, `UPDATE work_events e SET delivery_id=q.delivery_id
		FROM work_reviews q JOIN review_rounds r ON r.item_id=q.item_id AND r.review_id=q.id
		JOIN round_results v ON v.round_id=r.id
		WHERE e.item_id=$1 AND e.seq=$2 AND e.kind='round.vote' AND q.item_id=e.item_id
		AND v.id=$3 AND r.id=$4 AND e.delivery_id IS NULL`, i.ID, i.Revision, c.metadata["result_id"], c.metadata["round_id"])
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fail(503, "incomplete_operation")
	}
	return nil
}

func (c *command) finishReview(i *item, q *reviewRequest, outcome string) error {
	tag, err := c.tx.Exec(c.ctx, `UPDATE work_reviews SET status=$3,closed_at=$4
		WHERE item_id=$1 AND id=$2 AND status='pending'`, i.ID, q.id, outcome, c.now)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fail(409, "review_closed")
	}
	if outcome == "accepted" {
		at, body, hold := c.now, c.now.Add(90*day), c.now.Add(365*day)
		tag, err = c.tx.Exec(c.ctx, `UPDATE work_items SET state='accepted',closure='accepted',
			accepted_delivery_id=$2,closed_at=$3,body_until=$4,hold_until=$5 WHERE id=$1 AND state='review'`,
			i.ID, q.delivery, at, body, hold)
		i.State, i.Closure = "accepted", "accepted"
		i.ClosedAt, i.BodyUntil, i.HoldUntil = &at, &body, &hold
	} else {
		tag, err = c.tx.Exec(c.ctx, `UPDATE work_items SET state='working' WHERE id=$1 AND state='review'`, i.ID)
		i.State = "working"
	}
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fail(409, "review_closed")
	}
	return c.bump(i)
}
