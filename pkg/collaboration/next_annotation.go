package collaboration

import (
	"errors"

	"github.com/jackc/pgx/v5"
)

func init() {
	nextRead("/items/:item_id/deliveries/:delivery_id/annotations", "annotations", nextAnnotations)
	nextAction("annotation.anchor", nextAnnotationWrite, nextAnnotationGuard)
	nextAction("annotation.place", nextAnnotationWrite, nextAnnotationGuard)
}

type nextAnnotationEdition struct {
	access   *partsThreadAccess
	review   *reviewRequest
	evidence map[string]string
}

type nextAnnotationPair struct {
	source, target *nextAnnotationEdition
}

type nextAnnotationRow struct {
	comment, criterion, author                             string
	version                                                int64
	resolved                                               bool
	anchor, rule, comparison                               string
	basis, revision, start, end                            int64
	mapping, mapBasis, mapSource, mapTarget                int64
	mapRule, mapSourceDigest, mapTargetDigest, disposition string
	mapStart, mapEnd                                       int64
}

type nextAnnotationIdentity struct {
	role, term, ref string
}

func nextAnnotationDelivery(c *command, delivery string, lock bool) (*nextAnnotationEdition, error) {
	view := *c
	view.target = M{"item_id": c.target["item_id"], "delivery_id": delivery}
	access, err := partsCommentAccess(&view)
	if err != nil {
		return nil, err
	}
	q, err := c.reviewLookup(access.item, view.target, lock)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fail(404, "unavailable")
	}
	if err != nil {
		return nil, err
	}
	body, err := c.reviewBody(access.item, q)
	if err != nil {
		return nil, err
	}
	out := &nextAnnotationEdition{access: access, review: q, evidence: map[string]string{}}
	for _, entry := range list(body, "findings") {
		f, _ := entry.(M)
		k := str(f, "criterion_id")
		if _, exists := out.evidence[k]; exists || k == "" {
			return nil, fail(404, "unavailable")
		}
		out.evidence[k] = nextShareText(str(f, "evidence"))
	}
	return out, nil
}

func nextAnnotationAccess(c *command, source string, lock bool) (*nextAnnotationPair, error) {
	if c.feature("parts") == "disabled" || c.epoch <= 0 {
		return nil, fail(404, "unavailable")
	}
	if _, err := c.myItem(str(c.target, "item_id")); err != nil {
		return nil, err
	}
	target, err := nextAnnotationDelivery(c, str(c.target, "delivery_id"), lock)
	if err != nil {
		return nil, err
	}
	pair := &nextAnnotationPair{source: target, target: target}
	if source != "" {
		pair.source, err = nextAnnotationDelivery(c, source, lock)
		if err != nil {
			return nil, err
		}
		if pair.source.review.version >= target.review.version {
			return nil, fail(404, "unavailable")
		}
	}
	return pair, nil
}

func (p *nextAnnotationPair) rows(c *command, comment string) ([]nextAnnotationRow, error) {
	sql := `SELECT w.id::text,w.criterion_id,w.author_term::text,w.version,w.resolved,
		coalesce(a.id::text,''),coalesce(a.rule_version,''),coalesce(a.comparison,''),
		coalesce(a.basis_comment_rev,0),coalesce(a.source_revision,0),coalesce(a.start_cp,0),coalesce(a.end_cp,0),
		coalesce(m.mapping_revision,0),coalesce(m.basis_comment_rev,0),coalesce(m.source_revision,0),coalesce(m.target_revision,0),
		coalesce(m.rule_version,''),coalesce(m.source_comparison,''),coalesce(m.target_comparison,''),
		coalesce(m.disposition,''),coalesce(m.start_cp,0),coalesce(m.end_cp,0)
		FROM work_comments w
		LEFT JOIN work_review_anchors a ON a.comment_id=w.id AND a.item_id=w.item_id
			AND a.source_delivery_id=w.delivery_id AND a.criterion_id=w.criterion_id AND a.deployment=$4
		LEFT JOIN work_review_mappings m ON m.anchor_id=a.id AND m.target_delivery_id=$3
		WHERE w.item_id=$1 AND w.delivery_id=$2 AND ($2=$3 OR a.id IS NOT NULL)`
	args := []any{p.source.access.item.ID, p.source.review.delivery, p.target.review.delivery, c.deployment}
	if comment != "" {
		if !isID(comment) {
			return nil, fail(404, "unavailable")
		}
		sql += " AND w.id=$5 FOR UPDATE OF w"
		args = append(args, comment)
	} else {
		sql += " ORDER BY w.created_at,w.id"
	}
	rows, err := c.tx.Query(c.ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	result, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (nextAnnotationRow, error) {
		var r nextAnnotationRow
		err := row.Scan(&r.comment, &r.criterion, &r.author, &r.version, &r.resolved,
			&r.anchor, &r.rule, &r.comparison, &r.basis, &r.revision, &r.start, &r.end,
			&r.mapping, &r.mapBasis, &r.mapSource, &r.mapTarget, &r.mapRule, &r.mapSourceDigest, &r.mapTargetDigest,
			&r.disposition, &r.mapStart, &r.mapEnd)
		return r, err
	})
	if err != nil {
		return nil, err
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	if p.target.access.item.cleared(c.now) {
		return nil, fail(410, "body_removed")
	}
	return result, nil
}

func (p *nextAnnotationPair) writable(c *command) bool {
	return c.mode == "on" && c.nextMode("annotations") == "on" && c.feature("parts") == "on" && p.target.access.writable()
}

func (p *nextAnnotationPair) comparable(r nextAnnotationRow) bool {
	_, source := p.source.evidence[r.criterion]
	_, target := p.target.evidence[r.criterion]
	return source && target
}

func (e *nextAnnotationEdition) digest(c *command, criterion string) string {
	return c.digest("annotation.evidence", []any{nextShareTextRule, e.access.item.ID, e.review.delivery, e.review.version, criterion, e.evidence[criterion]})
}

func (p *nextAnnotationPair) identities(c *command, r nextAnnotationRow) []nextAnnotationIdentity {
	var identities []nextAnnotationIdentity
	add := func(role, term string) {
		t := p.target.access.recipients[term]
		if t == nil || !p.target.access.mine[term] {
			return
		}
		ref := c.digest("annotation.acting", []any{c.actor, c.epoch, c.incarnation, role, term, t.Version,
			r.comment, p.source.digest(c, r.criterion), p.target.digest(c, r.criterion)})
		identities = append(identities, nextAnnotationIdentity{role, term, ref})
	}
	if p.source.access.mine[r.author] {
		add("author", r.author)
	}
	if p.source != p.target {
		if lead := p.target.access.item.seat("L"); lead != nil && lead.ID == p.target.review.lead {
			add("lead", lead.ID)
		}
	}
	return identities
}

func nextAnnotationSpan(criterion string, start, end int64) M {
	return M{"field": "evidence", "criterion_id": criterion, "start": start, "end": end}
}

func (p *nextAnnotationPair) project(c *command, r nextAnnotationRow) M {
	acting := M{"anchor": []M{}, "place": []M{}}
	out := M{"comment_id": r.comment, "criterion_id": r.criterion, "C": sessionVersion("C", r.version),
		"source_delivery_id": p.source.review.delivery, "delivery_id": p.target.review.delivery,
		"source_revision": p.source.review.version, "target_revision": p.target.review.version,
		"anchor_id": nullableID(r.anchor), "source_selection": nil, "selection": nil, "disposition": "unanchored",
		"mapping_revision": r.mapping, "acting": acting}
	if p.writable(c) && (p.source != p.target || !r.resolved && r.anchor == "") {
		action := "anchor"
		if p.source != p.target {
			action = "place"
		}
		choices := []M{}
		for _, who := range p.identities(c, r) {
			choices = append(choices, M{"acting_ref": who.ref, "role": who.role})
		}
		acting[action] = choices
	}
	if r.anchor == "" {
		return out
	}
	out["disposition"] = "unresolved"
	source, target := p.source.digest(c, r.criterion), p.target.digest(c, r.criterion)
	valid := r.revision == p.source.review.version && r.rule == nextShareTextRule && r.comparison == source
	if valid {
		out["source_selection"] = nextAnnotationSpan(r.criterion, r.start, r.end)
	}
	if r.mapping > 0 {
		if r.mapBasis == r.version && r.mapRule == nextShareTextRule && r.mapSource == p.source.review.version && r.mapTarget == p.target.review.version && r.mapSourceDigest == source && r.mapTargetDigest == target {
			out["disposition"] = r.disposition
			if r.disposition == "placed" {
				out["selection"] = nextAnnotationSpan(r.criterion, r.mapStart, r.mapEnd)
			}
		}
		return out
	}
	if !valid || r.basis != r.version {
		return out
	}
	if p.source == p.target {
		out["disposition"], out["selection"] = "anchored", out["source_selection"]
		return out
	}
	span := partsRange{"evidence", r.criterion, r.start, r.end}
	if found, ok := nextAnnotationLocate(p.source.evidence[r.criterion], p.target.evidence[r.criterion], span); ok {
		out["disposition"] = "moved"
		out["selection"] = nextAnnotationSpan(found.criterion, found.start, found.end)
	}
	return out
}

func nextAnnotations(c *command) (M, error) {
	if sessionQuery(c, "limit", "cursor", "source_delivery_id") != nil {
		return nil, fail(400, "invalid_query")
	}
	p, err := nextAnnotationAccess(c, c.query.Get("source_delivery_id"), false)
	if err != nil {
		return nil, err
	}
	rows, err := p.rows(c, "")
	if err != nil {
		return nil, err
	}
	items := make([]M, 0, len(rows))
	for _, r := range rows {
		if p.comparable(r) {
			items = append(items, p.project(c, r))
		}
	}
	return c.page(items)
}
