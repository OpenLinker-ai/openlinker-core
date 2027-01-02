package collaboration

import (
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

type reviewRequest struct {
	id, delivery, status, voidReason      string
	lead, reviewer, briefRef, manifestRef string
	round, roundRef, setRef               string
	myTerm, mySlot                        string
	version, seatVersion                  int64
}

func (q *reviewRequest) identify(out M) {
	if q.round != "" {
		out["round_id"] = q.round
	} else {
		out["review_id"] = q.id
	}
}

func (q *reviewRequest) base() M {
	b := M{"delivery_id": q.delivery, "version": q.version, "brief_ref": q.briefRef, "manifest_ref": q.manifestRef, "lead_term": q.lead}
	if q.round == "" {
		b["reviewer_term"] = q.reviewer
	} else {
		b["round_ref"], b["set_ref"], b["seat_term"] = q.roundRef, q.setRef, nil
		if q.seatVersion != 0 {
			b["seat_term"] = q.myTerm
		}
	}
	return b
}

func (c *command) reviewTerms(i *item) []string {
	terms := make([]string, 0, 2)
	for _, t := range i.Terms {
		if t.UserID == c.actor && t.Epoch == c.epoch {
			terms = append(terms, t.ID)
		}
	}
	return terms
}

const reviewFrom = ` FROM work_deliveries d
	JOIN work_reviews q ON q.item_id=d.item_id AND q.delivery_id=d.id AND q.lead_term=d.lead_term
	LEFT JOIN review_rounds r ON r.item_id=q.item_id AND r.review_id=q.id
	JOIN LATERAL (
		SELECT x.term_id,x.slot FROM work_recipients x
		WHERE x.item_id=d.item_id AND x.delivery_id=d.id AND x.term_id=ANY($2::uuid[])
		ORDER BY (x.slot='O'),x.slot LIMIT 1
	) me ON true`

const reviewWhere = ` WHERE d.item_id=$1 AND ((q.review_mode='single' AND r.id IS NULL)
		OR (q.review_mode='unanimous' AND r.id IS NOT NULL))`

func (c *command) reviewPageQuery() error {
	for key, values := range c.query {
		if key != "cursor" && key != "limit" || len(values) != 1 || values[0] == "" {
			return fail(400, "invalid_query")
		}
	}
	return nil
}

func reviewList(c *command) (M, error) {
	if err := c.reviewPageQuery(); err != nil {
		return nil, err
	}
	i, err := c.myItem(str(c.target, "item_id"))
	if err != nil {
		return nil, err
	}
	if i.cleared(c.now) {
		return nil, fail(410, "body_removed")
	}
	rows, err := c.tx.Query(c.ctx, `SELECT d.id::text,d.version,d.created_at,q.id::text,q.status,coalesce(r.id::text,'')`+
		reviewFrom+reviewWhere+` ORDER BY d.version DESC`, i.ID, c.reviewTerms(i))
	if err != nil {
		return nil, err
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (M, error) {
		var q reviewRequest
		var created time.Time
		if err := row.Scan(&q.delivery, &q.version, &created, &q.id, &q.status, &q.round); err != nil {
			return nil, err
		}
		entry := M{"item_id": i.ID, "delivery_id": q.delivery, "version": q.version, "status": q.status, "created_at": created.UTC()}
		q.identify(entry)
		return entry, nil
	})
	if err != nil {
		return nil, err
	}
	return c.page(items)
}

func (c *command) reviewLookup(i *item, target M, lock bool) (*reviewRequest, error) {
	var filter string
	var lookup any
	switch {
	case isID(str(target, "review_id")):
		filter, lookup = " AND q.id=$3 AND q.review_mode='single'", target["review_id"]
	case isID(str(target, "round_id")):
		filter, lookup = " AND r.id=$3 AND q.review_mode='unanimous'", target["round_id"]
	case isID(str(target, "delivery_id")):
		filter, lookup = " AND d.id=$3", target["delivery_id"]
	default:
		return nil, fail(404, "unavailable")
	}
	if lock {
		filter += " FOR UPDATE OF d,q"
	}
	var q reviewRequest
	err := c.tx.QueryRow(c.ctx, `SELECT q.id::text,d.id::text,d.version,q.status,coalesce(q.void_reason,''),
		q.lead_term::text,coalesce(q.reviewer_term::text,''),coalesce(d.brief_ref,''),coalesce(d.manifest_ref,''),
		coalesce(r.id::text,''),coalesce(r.round_ref,''),coalesce(r.set_ref,''),
		me.term_id::text,me.slot,coalesce(s.seat_version,0)`+reviewFrom+
		` LEFT JOIN round_members s ON s.round_id=r.id AND s.slot=me.slot AND s.term_id=me.term_id
		AND s.user_id=$4 AND s.epoch=$5`+reviewWhere+filter,
		i.ID, c.reviewTerms(i), lookup, c.actor, c.epoch).Scan(&q.id, &q.delivery, &q.version, &q.status, &q.voidReason,
		&q.lead, &q.reviewer, &q.briefRef, &q.manifestRef, &q.round, &q.roundRef, &q.setRef, &q.myTerm, &q.mySlot, &q.seatVersion)
	if err != nil {
		return nil, err
	}
	return &q, nil
}

func (c *command) reviewBody(i *item, q *reviewRequest) (M, error) {
	var summary string
	var findings, files, contributions []any
	var fact M
	err := c.tx.QueryRow(c.ctx, `SELECT summary,findings,source_fact,files,contributions
		FROM work_deliveries WHERE item_id=$1 AND id=$2`, i.ID, q.delivery).
		Scan(&summary, &findings, &fact, &files, &contributions)
	if err != nil {
		return nil, err
	}
	return M{"summary": summary, "findings": findings, "source_fact": fact, "files": files, "contributions": contributions}, nil
}

func (c *command) reviewAudience(i *item, q *reviewRequest) ([]any, M, error) {
	rows, err := c.tx.Query(c.ctx, `SELECT x.slot,x.term_id::text,x.person_ref,nullif(u.display_name,'')
		FROM work_recipients x JOIN work_terms t ON t.item_id=x.item_id AND t.id=x.term_id
		LEFT JOIN work_accounts a ON a.user_id=t.user_id AND a.epoch=t.epoch AND a.eligible AND a.pilot AND NOT a.erased
		LEFT JOIN users u ON NOT $3 AND u.id=a.user_id AND u.deleted_at IS NULL
		WHERE x.item_id=$1 AND x.delivery_id=$2
		ORDER BY CASE WHEN x.slot='O' THEN 0 WHEN x.slot='L' THEN 1 ELSE 2 END,x.slot`, i.ID, q.delivery, i.Frozen)
	if err != nil {
		return nil, nil, err
	}
	names := M{}
	audience, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (any, error) {
		var slot, term, person string
		var display *string
		if err := row.Scan(&slot, &term, &person, &display); err != nil {
			return nil, err
		}
		names[person] = display
		return M{"slot": slot, "term_id": term, "person_ref": person}, nil
	})
	return audience, names, err
}

func (c *command) reviewConclusion(q *reviewRequest) (M, error) {
	stmt, ref := `SELECT actor_term::text,outcome,criterion_ids,reason,decided_at FROM work_decisions WHERE review_id=$1`, q.id
	if q.round != "" {
		stmt, ref = `SELECT v.seat_term::text,r.verdict,v.criterion_ids,v.reason,r.decided_at
			FROM round_results r JOIN review_votes v ON v.round_id=r.round_id AND v.id=r.decisive_vote AND v.outcome=r.verdict
			WHERE r.round_id=$1`, q.round
	}
	var actor, outcome string
	var ids []any
	var reason *string
	var at time.Time
	err := c.tx.QueryRow(c.ctx, stmt, ref).Scan(&actor, &outcome, &ids, &reason, &at)
	if err != nil {
		return nil, err
	}
	if outcome != q.status {
		return nil, fail(503, "unavailable")
	}
	return M{"outcome": outcome, "criterion_ids": ids, "reason": reason, "actor_term": actor, "decided_at": at.UTC()}, nil
}

func (q *reviewRequest) canDecide() bool {
	if q.round != "" {
		return q.seatVersion > 0
	}
	return q.mySlot == "R1" && q.myTerm == q.reviewer
}

func (c *command) reviewActions(i *item, q *reviewRequest, body M) ([]any, error) {
	none := []any{}
	if i.Frozen || i.State != "review" || q.status != "pending" || i.ClosedAt != nil {
		return none, nil
	}
	if q.mySlot == "L" && q.myTerm == q.lead {
		return []any{"withdraw"}, nil
	}
	if !q.canDecide() || q.round != "" && (q.seatVersion != 1 || c.feature("consensus") == "disabled") {
		return none, nil
	}
	if c.feature("parts") == "disabled" {
		if len(list(body, "contributions")) > 0 || len(list(i.Extensions, "parts")) > 0 {
			return none, nil
		}
		if q.round == "" && c.actor == i.OwnerID {
			child, err := partsIsChild(c, i.ID)
			if err != nil || child {
				return none, err
			}
		}
	}
	if files := list(body, "files"); len(files) > 0 {
		if c.feature("files") == "disabled" {
			return none, nil
		}
		bound, err := fileBound(c, i, q.delivery)
		if err != nil {
			return nil, err
		}
		if len(bound) != len(files) {
			return none, nil
		}
		for _, f := range bound {
			if f.availability(c.now) != "available" {
				return none, nil
			}
		}
	}
	findings := list(body, "findings")
	if !reviewFindingsValid(list(i.Brief, "criteria"), findings) {
		return none, nil
	}
	for _, raw := range findings {
		if str(raw.(M), "result") != "met" {
			return []any{"request_changes"}, nil
		}
	}
	return []any{"accept", "request_changes"}, nil
}

func (c *command) reviewProjection(i *item, q *reviewRequest, child M) (M, error) {
	body, err := c.reviewBody(i, q)
	if err != nil {
		return nil, err
	}
	audience, display, err := c.reviewAudience(i, q)
	if err != nil {
		return nil, err
	}
	allowed, err := c.reviewActions(i, q, body)
	if err != nil {
		return nil, err
	}
	body["item_id"], body["revision"], body["status"], body["my_term"] = i.ID, c.revision(i), q.status, q.myTerm
	body["brief"], body["policy"], body["base"] = i.Brief, i.Policy, q.base()
	body["audience"], body["display"], body["allowed_actions"] = audience, display, allowed
	q.identify(body)
	if q.round != "" {
		body["seat_version"] = nil
		if q.seatVersion > 0 {
			body["seat_version"], body["voted"] = q.seatVersion, q.seatVersion == 2
		}
	}
	if len(list(body, "contributions")) == 0 {
		delete(body, "contributions")
	}
	if len(child) != 0 {
		body["child"] = child
	}
	if q.status == "void" {
		body["void_reason"] = q.voidReason
	}
	if q.status == "accepted" || q.status == "changes_requested" {
		decision, err := c.reviewConclusion(q)
		if err != nil {
			return nil, err
		}
		body["decision"] = decision
	}
	return body, nil
}

func reviewRead(c *command) (M, error) {
	var other string
	if len(c.query) > 0 {
		if len(c.query) != 1 || str(c.target, "delivery_id") == "" || len(c.query["compare_to"]) != 1 || !isID(c.query.Get("compare_to")) {
			return nil, fail(400, "invalid_query")
		}
		other = c.query.Get("compare_to")
	}
	i, err := c.myItem(str(c.target, "item_id"))
	if err != nil {
		return nil, err
	}
	q, err := c.reviewLookup(i, c.target, false)
	if err != nil {
		return nil, err
	}
	var compared *reviewRequest
	if other != "" {
		compared, err = c.reviewLookup(i, M{"delivery_id": other}, false)
		if err != nil {
			return nil, err
		}
	}
	if i.cleared(c.now) {
		return nil, fail(410, "body_removed")
	}
	child, err := partsChildView(c, i)
	if err != nil {
		return nil, err
	}
	out, err := c.reviewProjection(i, q, child)
	if err != nil {
		return nil, err
	}
	if compared != nil {
		out["compare_to"], err = c.reviewProjection(i, compared, child)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (c *command) lastChange(i *item) (M, error) {
	lead := c.mine(i, "L")
	if lead == nil || i.Frozen || i.cleared(c.now) || i.NextVersion < 2 {
		return nil, nil
	}
	var q reviewRequest
	err := c.tx.QueryRow(c.ctx, `SELECT d.id::text,d.version,q.id::text,q.status,coalesce(r.id::text,'')`+
		reviewFrom+reviewWhere+` AND q.status='changes_requested' AND d.version=$3 AND q.lead_term=$4 AND me.term_id=$4`,
		i.ID, c.reviewTerms(i), i.NextVersion-1, lead.ID).Scan(&q.delivery, &q.version, &q.id, &q.status, &q.round)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	decision, err := c.reviewConclusion(&q)
	if err != nil {
		return nil, err
	}
	out := M{"delivery_id": q.delivery, "version": q.version, "criterion_ids": decision["criterion_ids"], "reason": decision["reason"]}
	q.identify(out)
	return out, nil
}
