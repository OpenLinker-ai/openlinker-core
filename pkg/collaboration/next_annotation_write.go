package collaboration

import (
	"errors"

	"github.com/jackc/pgx/v5"
)

type nextAnnotationChange struct {
	pair        *nextAnnotationPair
	row         nextAnnotationRow
	who         nextAnnotationIdentity
	start, end  any
	disposition string
}

func nextAnnotationGuard(c *command, result M) error {
	_, err := nextAnnotationCheck(c, result)
	return err
}

func nextAnnotationCheck(c *command, result M) (*nextAnnotationChange, error) {
	itemID := str(c.target, "item_id")
	if c.itemID != "" && c.itemID != itemID {
		return nil, fail(404, "unavailable")
	}
	if _, err := c.myItem(itemID); err != nil {
		return nil, err
	}
	var source, anchor string
	comment := str(c.target, "comment_id")
	if c.kind == "annotation.place" {
		anchor = str(c.target, "anchor_id")
		if !isID(anchor) {
			return nil, fail(404, "unavailable")
		}
		err := c.tx.QueryRow(c.ctx, `SELECT source_delivery_id::text,comment_id::text FROM work_review_anchors
			WHERE deployment=$1 AND item_id=$2 AND id=$3 FOR UPDATE`, c.deployment, itemID, anchor).Scan(&source, &comment)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fail(404, "unavailable")
		}
		if err != nil {
			return nil, err
		}
		if !isID(str(c.target, "delivery_id")) {
			return nil, fail(404, "unavailable")
		}
		if _, err = c.tx.Exec(c.ctx, `SELECT mapping_revision FROM work_review_mappings
			WHERE anchor_id=$1 AND target_delivery_id=$2 FOR UPDATE`, anchor, c.target["delivery_id"]); err != nil {
			return nil, err
		}
	}
	if !isID(comment) {
		return nil, fail(404, "unavailable")
	}
	p, err := nextAnnotationAccess(c, source, true)
	if err != nil {
		return nil, err
	}
	rows, err := p.rows(c, comment)
	if err != nil {
		return nil, err
	}
	if len(rows) != 1 || !p.comparable(rows[0]) || anchor != "" && rows[0].anchor != anchor {
		return nil, fail(404, "unavailable")
	}
	r := rows[0]
	var who nextAnnotationIdentity
	for _, identity := range p.identities(c, r) {
		if c.termID != "" && identity.term != c.termID {
			continue
		}
		if result != nil && identity.term == c.termID || result == nil && identity.ref == str(c.input, "acting_ref") {
			who = identity
			break
		}
	}
	if who.term == "" {
		return nil, fail(404, "unavailable")
	}
	c.bind(itemID, who.term)
	change := &nextAnnotationChange{pair: p, row: r, who: who}
	if result != nil {
		if anchor == "" && (r.anchor == "" || r.anchor != str(result, "anchor_id")) || anchor != "" && (num(result, "mapping_revision") < 1 || num(result, "mapping_revision") > r.mapping) {
			return nil, fail(404, "unavailable")
		}
		return change, nil
	}
	if !p.writable(c) {
		return nil, fail(409, "read_only")
	}
	if err = c.match("C", r.version); err != nil {
		return nil, err
	}
	if anchor == "" {
		if r.resolved || r.anchor != "" {
			return nil, fail(409, "stale_revision")
		}
	} else {
		if num(c.input, "mapping_revision") < 0 {
			return nil, fail(422, "invalid_revision")
		}
		if num(c.input, "mapping_revision") != r.mapping {
			return nil, fail(409, "stale_revision")
		}
		change.disposition = str(c.input, "disposition")
		switch change.disposition {
		case "removed", "unresolved":
			if c.input["selection"] != nil {
				return nil, fail(422, "invalid_ranges")
			}
			return change, nil
		case "placed":
		default:
			return nil, fail(422, "invalid_disposition")
		}
	}
	spans, err := partsParseRanges([]any{c.input["selection"]})
	if err != nil || spans[0].criterion != r.criterion || spans[0].field != "evidence" {
		return nil, fail(422, "invalid_ranges")
	}
	if _, ok := partsSlice([]partsField{{}, {r.criterion, p.target.evidence[r.criterion]}}, spans, nil); !ok {
		return nil, fail(422, "invalid_ranges")
	}
	change.start, change.end = spans[0].start, spans[0].end
	return change, nil
}

func nextAnnotationWrite(c *command) (M, error) {
	change, err := nextAnnotationCheck(c, nil)
	if err != nil {
		return nil, err
	}
	p, r, who := change.pair, change.row, change.who
	src, dst := p.source.review, p.target.review
	if c.kind == "annotation.anchor" {
		anchor := id()
		tag, err := c.tx.Exec(c.ctx, `INSERT INTO work_review_anchors
			(id,deployment,item_id,source_delivery_id,comment_id,criterion_id,source_revision,basis_comment_rev,rule_version,
			acting_term,actor_epoch,start_cp,end_cp,comparison,created_at)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15) ON CONFLICT(comment_id) DO NOTHING`,
			anchor, c.deployment, c.itemID, src.delivery, r.comment, r.criterion, src.version, r.version, nextShareTextRule,
			who.term, c.epoch, change.start, change.end, p.source.digest(c, r.criterion), c.now)
		if err != nil {
			return nil, err
		}
		if tag.RowsAffected() != 1 {
			return nil, fail(409, "stale_revision")
		}
		return M{"anchor_id": anchor}, nil
	}
	var revision int64
	args := []any{r.anchor, dst.delivery, src.version, dst.version, r.version, nextShareTextRule, p.source.digest(c, r.criterion),
		p.target.digest(c, r.criterion), who.term, c.epoch, who.role, change.disposition, change.start, change.end, c.now}
	var sql string
	if r.mapping == 0 {
		sql = `INSERT INTO work_review_mappings(anchor_id,target_delivery_id,source_revision,target_revision,basis_comment_rev,
			rule_version,source_comparison,target_comparison,acting_term,actor_epoch,acting_role,disposition,start_cp,
			end_cp,updated_at,created_at,mapping_revision,deployment,item_id,comment_id,criterion_id,source_delivery_id)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$15,1,$16,$17,$18,$19,$20)
			ON CONFLICT(anchor_id,target_delivery_id) DO NOTHING RETURNING mapping_revision`
		args = append(args, c.deployment, c.itemID, r.comment, r.criterion, src.delivery)
	} else {
		sql = `UPDATE work_review_mappings SET source_revision=$3,target_revision=$4,basis_comment_rev=$5,rule_version=$6,
			source_comparison=$7,target_comparison=$8,acting_term=$9,actor_epoch=$10,acting_role=$11,disposition=$12,
			start_cp=$13,end_cp=$14,updated_at=$15,mapping_revision=mapping_revision+1
			WHERE anchor_id=$1 AND target_delivery_id=$2 AND mapping_revision=$16 RETURNING mapping_revision`
		args = append(args, r.mapping)
	}
	err = c.tx.QueryRow(c.ctx, sql, args...).Scan(&revision)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fail(409, "stale_revision")
	}
	if err != nil {
		return nil, err
	}
	return M{"mapping_revision": revision}, nil
}
