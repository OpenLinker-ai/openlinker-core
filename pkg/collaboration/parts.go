package collaboration

import (
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

func init() {
	addRead("/items/:item_id/parts", "parts", partsRead)
	addRead("/items/:item_id/assemblies/current", "parts", partsCurrent)
	addRead("/inclusions", "parts", partsInclusions)
	addRead("/inclusions/:inclusion_id", "parts", partsInclusionRead)
	addRead("/items/:item_id/deliveries/:delivery_id/comments", "parts", partsComments)
	addAction("part.create", "POST", "/items/:item_id/parts", 201, "J", "parts", partsCreate)
	addAction("part.child", "POST", "/items/:item_id/parts/:part_id/children", 201, "J", "parts", partsCreateChild)
	addAction("part.detach", "POST", "/items/:item_id/parts/:part_id/detach", 200, "J", "parts", partsDetach)
	addAction("part.purpose", "POST", "/items/:item_id/standalone-purpose", 200, "J", "parts", partsPurpose)
	addAction("part.confirm", "POST", "/items/:item_id/confirm-standalone", 200, "J", "parts", partsConfirm)
	addAction("assembly.create", "POST", "/items/:item_id/assemblies", 201, "J", "parts", partsSave)
	addAction("assembly.edit", "PATCH", "/assemblies/:draft_id", 200, "A", "parts", partsSave)
	addAction("assembly.abandon", "POST", "/assemblies/:draft_id/abandon", 200, "A", "parts", partsAbandon)
	addAction("assembly.request", "POST", "/assemblies/:draft_id/request-consent", 200, "A", "parts", partsRequest)
	for _, choice := range []string{"agree", "decline", "revoke"} {
		addAction("inclusion."+choice, "POST", "/inclusions/:inclusion_id/"+choice, 200, "K", "parts", partsChoose)
		addGuard("inclusion."+choice, partsInclusionGuard)
	}
	addAction("comment.create", "POST", "/items/:item_id/deliveries/:delivery_id/comments", 201, "C", "parts", partsCommentWrite)
	addAction("comment.resolve", "POST", "/items/:item_id/deliveries/:delivery_id/comments/:comment_id/resolve", 200, "C", "parts", partsCommentWrite)
	addGuard("comment.create", partsCommentGuard)
	addGuard("comment.resolve", partsCommentGuard)
	for _, kind := range []string{"part.create", "part.child", "part.detach", "part.purpose", "part.confirm", "assembly.create", "assembly.edit", "assembly.abandon", "assembly.request"} {
		addGuard(kind, partsGuard)
	}
	allowFinishing("part.detach", "part.purpose", "part.confirm", "assembly.abandon", "inclusion.agree", "inclusion.decline", "inclusion.revoke", "comment.resolve")
	allowDrain("part.purpose", "part.confirm", "assembly.abandon", "inclusion.decline", "inclusion.revoke")
	onPublish(partsPublish)
	onDelivery(partsDelivery)
	onDecision(partsDecision)
	onChange(partsChange)
	onMode(partsMode)
	onTick(partsTick)
}

func partsInstalled(c *command) (bool, error) {
	var installed bool
	err := c.tx.QueryRow(c.ctx, "SELECT to_regclass('public.work_parts') IS NOT NULL").Scan(&installed)
	return installed, err
}

func partsLockIDs(c *command, itemID string) ([]string, error) {
	if ok, err := partsInstalled(c); err != nil || !ok {
		return nil, err
	}
	rows, err := c.tx.Query(c.ctx, `WITH root AS (
		SELECT coalesce((SELECT parent_id FROM part_links WHERE child_id=$1),$1::uuid) AS id
	) SELECT id::text FROM root WHERE id<>$1
	UNION ALL SELECT child_id::text FROM part_links l JOIN root ON l.parent_id=root.id WHERE l.child_id<>$1`, itemID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func partsRecipientRef(c *command, i *item) string {
	versions := M{}
	for _, t := range i.Terms {
		versions[t.ID] = t.DisplayVersion
	}
	return c.digest("parts.recipients", M{"item": i.ID, "audience": c.audience(i), "display": c.display(i), "versions": versions})
}

func partsGuard(c *command, result M) error {
	itemID := str(c.target, "item_id")
	var coordinator string
	if draft := str(c.target, "draft_id"); draft != "" {
		if !isID(draft) {
			return fail(404, "unavailable")
		}
		if err := c.tx.QueryRow(c.ctx, `SELECT item_id::text,coordinator_term::text FROM assembly_drafts WHERE id=$1`, draft).Scan(&itemID, &coordinator); err != nil {
			return err
		}
	}
	i, err := c.item(itemID)
	if err != nil {
		return err
	}
	slot := "L"
	if c.kind == "part.purpose" {
		slot = "O"
	}
	t := c.mine(i, slot)
	if t == nil || i.cleared(c.now) || i.Frozen || coordinator != "" && coordinator != t.ID || c.termID != "" && c.termID != t.ID {
		return fail(404, "unavailable")
	}
	if c.kind == "assembly.create" || c.kind == "assembly.edit" || c.kind == "assembly.request" {
		if err = requiredLegacyGuard(c, i, c.kind); err != nil {
			return err
		}
	}
	if err = partsInputShape(c, i); err != nil {
		return err
	}
	if err = partsRefreshLinks(c, i.ID); err != nil {
		return err
	}
	if partID := str(c.target, "part_id"); partID != "" {
		if !isID(partID) {
			return fail(404, "unavailable")
		}
		var exists bool
		if err := c.tx.QueryRow(c.ctx, "SELECT EXISTS(SELECT 1 FROM work_parts WHERE item_id=$1 AND id=$2)", i.ID, partID).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			return fail(404, "unavailable")
		}
	}
	if c.kind == "part.purpose" || c.kind == "part.confirm" {
		ok, err := partsIsChild(c, i.ID)
		if err != nil {
			return err
		}
		if !ok {
			return fail(404, "unavailable")
		}
	}
	if result != nil && c.kind == "part.child" {
		var exists bool
		if err := c.tx.QueryRow(c.ctx, `SELECT EXISTS (SELECT 1 FROM part_links WHERE parent_id=$1 AND part_id=$2 AND child_id=$3 AND coordinator_term=$4)`,
			i.ID, str(c.target, "part_id"), str(result, "child_id"), t.ID).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			return fail(404, "unavailable")
		}
	}
	c.bind(i.ID, t.ID)
	return nil
}

func partsParent(c *command, match bool) (*item, error) {
	i, err := c.item(c.itemID)
	if err != nil {
		return nil, err
	}
	lead := c.mine(i, "L")
	if lead == nil || lead.ID != c.termID || i.State != "working" || i.Frozen || str(c.input, "lead_term") != c.termID {
		return nil, fail(409, "role_conflict")
	}
	child, err := partsIsChild(c, i.ID)
	if err != nil {
		return nil, err
	}
	if child {
		return nil, fail(409, "child_restricted")
	}
	if match {
		if err := c.match("J", i.Revision); err != nil {
			return nil, err
		}
	}
	return i, nil
}

func partsInsert(c *command, i *item, m M, position int, required bool) (string, error) {
	ids, ok := partsStrings(list(m, "criterion_ids"))
	if !ok || !partsOrderedCriteria(partsCriteria(i.Brief), ids) || !validText(str(m, "requirement"), 1000) || position > 10 {
		return "", fail(422, "invalid_part")
	}
	key := id()
	_, err := c.tx.Exec(c.ctx, `INSERT INTO work_parts(id,item_id,position,required,criterion_ids,requirement) VALUES($1,$2,$3,$4,$5,$6)`,
		key, i.ID, position, required, ids, str(m, "requirement"))
	return key, err
}

func partsPublish(c *command, i *item) error {
	if _, present := i.Extensions["parts"]; !present {
		return nil
	}
	if c.feature("parts") != "on" || c.mode != "on" {
		return fail(409, "parts_disabled")
	}
	rows := list(i.Extensions, "parts")
	if rows == nil || len(rows) > 10 {
		return fail(422, "invalid_part")
	}
	for n, raw := range rows {
		m, _ := raw.(M)
		if !exact(m, "criterion_ids", "requirement") {
			return fail(422, "invalid_part")
		}
		if _, err := partsInsert(c, i, m, n+1, true); err != nil {
			return err
		}
	}
	return nil
}

func partsCreate(c *command) (M, error) {
	i, err := partsParent(c, true)
	if err != nil {
		return nil, err
	}
	var position int
	if err := c.tx.QueryRow(c.ctx, "SELECT count(*)+1 FROM work_parts WHERE item_id=$1", i.ID).Scan(&position); err != nil {
		return nil, err
	}
	key, err := partsInsert(c, i, c.input, position, false)
	if err != nil {
		return nil, err
	}
	if err = c.bump(i); err != nil {
		return nil, err
	}
	return M{"item_id": i.ID, "revision": c.revision(i), "part_id": key, "generation": 1}, nil
}

type partsSeat struct {
	ID                   string
	Required             bool
	Criteria             []string
	Requirement          string
	Generation           int64
	ChildID, Coordinator string
	Progress             string
}

func partsSeatRows(c *command, parentID string) ([]partsSeat, error) {
	rows, err := c.tx.Query(c.ctx, `SELECT p.id::text,p.required,p.criterion_ids,p.requirement,p.generation,
		coalesce(l.child_id::text,''),coalesce(l.coordinator_term::text,''),
		coalesce((SELECT q.status FROM work_reviews q WHERE q.item_id=l.child_id AND q.status IN ('pending','accepted') LIMIT 1),'linked')
		FROM work_parts p LEFT JOIN part_links l ON l.parent_id=p.item_id AND l.part_id=p.id AND l.generation=p.generation
		WHERE p.item_id=$1 ORDER BY p.position`, parentID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[partsSeat])
}

func partsSeats(c *command, parentID string) ([]partsSeat, error) {
	seats, err := partsSeatRows(c, parentID)
	if err != nil || c.changed[parentID] != nil {
		return seats, err
	}
	for n := range seats {
		seat := &seats[n]
		if seat.Progress != "pending" {
			continue
		}
		child, err := c.item(seat.ChildID)
		if err != nil {
			return nil, err
		}
		if child.State != "review" {
			seat.Progress = "linked"
		}
	}
	return seats, nil
}

func partsRead(c *command) (M, error) {
	if len(c.query) != 0 {
		return nil, fail(400, "invalid_query")
	}
	i, err := c.myItem(str(c.target, "item_id"))
	if err != nil {
		return nil, err
	}
	lead := c.mine(i, "L")
	if i.Frozen || lead == nil && c.mine(i, "O") == nil || i.State == "draft" {
		return nil, fail(404, "unavailable")
	}
	if i.cleared(c.now) {
		return nil, fail(410, "body_removed")
	}
	child, err := partsChildView(c, i)
	if err != nil {
		return nil, err
	}
	if err = partsRefreshLinks(c, i.ID); err != nil {
		return nil, err
	}
	seats, err := partsSeats(c, i.ID)
	if err != nil {
		return nil, err
	}
	items := make([]any, 0, len(seats))
	for _, seat := range seats {
		row := M{"part_id": seat.ID, "required": seat.Required, "criterion_ids": seat.Criteria, "requirement": seat.Requirement,
			"generation": seat.Generation, "status": "missing", "child_id": nil, "candidate": nil}
		if seat.ChildID != "" {
			row["status"] = seat.Progress
			if lead != nil && seat.Coordinator == lead.ID {
				row["child_id"] = seat.ChildID
				src, err := partsSource(c, seat.ChildID)
				if err != nil {
					return nil, err
				}
				if src != nil {
					segments, err := partsSegments(src.fields, src.ranges, nil)
					if err != nil {
						return nil, err
					}
					row["candidate"] = M{"delivery_id": src.id, "version": src.version, "status": src.status, "ranges": segments}
				}
			}
		}
		items = append(items, row)
	}
	out := M{"item_id": i.ID, "revision": c.revision(i), "lead_term": nil, "next_version": i.NextVersion, "items": items, "child": child}
	if lead != nil {
		out["lead_term"] = lead.ID
	}
	return out, nil
}

type partsCandidate struct {
	id, status, authorID, authorTerm, ref string
	version, epoch                        int64
	bodyUntil                             *time.Time
	fields                                []partsField
	ranges                                []partsRange
}

func partsCandidateRef(c *command, child, delivery, author string, epoch int64, summary string, findings, ranges []any) string {
	return c.digest("parts.source", M{"child": child, "delivery": delivery, "author": author, "epoch": epoch, "summary": summary, "findings": findings, "ranges": ranges})
}

func partsSource(c *command, childID string) (*partsCandidate, error) {
	src := &partsCandidate{}
	var summary string
	var findings, allowed []any
	err := c.tx.QueryRow(c.ctx, `SELECT d.id::text,d.version,q.status,t.user_id::text,t.id::text,t.epoch,i.body_until,
		d.summary,d.findings,a.ranges,a.text_ref
		FROM part_candidates a JOIN part_links l ON l.child_id=a.child_id AND l.generation=a.generation
		JOIN work_items i ON i.id=a.child_id AND i.frozen_at IS NULL AND i.cleared_at IS NULL
		JOIN work_deliveries d ON d.item_id=i.id AND d.id=a.delivery_id AND d.lead_term=a.author_term
		JOIN work_reviews q ON q.delivery_id=d.id AND q.status IN ('pending','accepted')
		JOIN work_terms t ON t.id=a.author_term AND t.ended_at IS NULL AND t.slot='L' AND t.epoch=a.author_epoch
		JOIN work_accounts u ON u.user_id=t.user_id AND u.epoch=t.epoch AND u.eligible AND u.pilot AND NOT u.erased
		WHERE a.child_id=$1 AND (i.body_until IS NULL OR i.body_until>$2) AND d.summary IS NOT NULL AND d.findings IS NOT NULL`, childID, c.now).
		Scan(&src.id, &src.version, &src.status, &src.authorID, &src.authorTerm, &src.epoch, &src.bodyUntil, &summary, &findings, &allowed, &src.ref)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if partsCandidateRef(c, childID, src.id, src.authorTerm, src.epoch, summary, findings, allowed) != src.ref {
		return nil, nil
	}
	src.fields = partsFields(summary, findings)
	src.ranges, err = partsParseRanges(allowed)
	if err != nil || len(src.ranges) == 0 {
		return nil, nil
	}
	if _, ok := partsSlice(src.fields, src.ranges, nil); !ok {
		return nil, nil
	}
	return src, nil
}
