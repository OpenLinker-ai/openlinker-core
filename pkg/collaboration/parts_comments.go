package collaboration

import (
	"time"

	"github.com/jackc/pgx/v5"
)

type partsThreadAccess struct {
	item       *item
	delivery   string
	recipients map[string]*term
	mine       map[string]bool
}

func partsCommentAccess(c *command) (*partsThreadAccess, error) {
	delivery := str(c.target, "delivery_id")
	if !isID(delivery) {
		return nil, fail(404, "unavailable")
	}
	i, err := c.myItem(str(c.target, "item_id"))
	if err != nil {
		return nil, err
	}
	rows, err := c.tx.Query(c.ctx, `SELECT term_id::text FROM work_recipients WHERE item_id=$1 AND delivery_id=$2`, i.ID, delivery)
	if err != nil {
		return nil, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	access := &partsThreadAccess{i, delivery, map[string]*term{}, map[string]bool{}}
	for _, key := range ids {
		if t := i.byTerm(key); t != nil {
			access.recipients[t.ID] = t
			if c.actor == t.UserID && c.epoch == t.Epoch {
				access.mine[t.ID] = true
			}
		}
	}
	if len(access.mine) == 0 {
		return nil, fail(404, "unavailable")
	}
	if i.cleared(c.now) {
		return nil, fail(410, "body_removed")
	}
	return access, nil
}

func (a *partsThreadAccess) writable() bool {
	return !a.item.Frozen && a.item.ClosedAt == nil
}

func (a *partsThreadAccess) resolves(actor, author string) bool {
	return a.mine[actor] && (actor == author || a.recipients[actor].Slot == "L")
}

func partsCommentGuard(c *command, result M) error {
	access, err := partsCommentAccess(c)
	if err != nil {
		return err
	}
	actor := str(c.input, "actor_term")
	if len(c.input) == 0 {
		actor = c.termID
	}
	if !access.mine[actor] || c.termID != "" && c.termID != actor {
		return fail(404, "unavailable")
	}
	key := str(c.target, "comment_id")
	if result != nil {
		key = str(result, "comment_id")
	}
	if key != "" {
		if !isID(key) {
			return fail(404, "unavailable")
		}
		var exists bool
		if err = c.tx.QueryRow(c.ctx, `SELECT EXISTS(SELECT 1 FROM work_comments
			WHERE item_id=$1 AND delivery_id=$2 AND id=$3)`, access.item.ID, access.delivery, key).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			return fail(404, "unavailable")
		}
	}
	c.bind(access.item.ID, actor)
	return partsCommentShape(c, access.item)
}

func partsComments(c *command) (M, error) {
	if err := c.reviewPageQuery(); err != nil {
		return nil, err
	}
	a, err := partsCommentAccess(c)
	if err != nil {
		return nil, err
	}
	rows, err := c.tx.Query(c.ctx, `SELECT w.id::text,w.criterion_id,w.reply_to::text,w.author_term::text,w.body,w.created_at,w.version,w.resolved,
		ARRAY(SELECT m.term_id::text FROM work_comment_mentions m WHERE m.comment_id=w.id ORDER BY m.term_id)
		FROM work_comments w WHERE w.item_id=$1 AND w.delivery_id=$2 ORDER BY w.created_at,w.id`, a.item.ID, a.delivery)
	if err != nil {
		return nil, err
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (M, error) {
		var key, criterion, author, text string
		var reply *string
		var at time.Time
		var version int64
		var resolved bool
		var mentions []string
		if err := row.Scan(&key, &criterion, &reply, &author, &text, &at, &version, &resolved, &mentions); err != nil {
			return nil, err
		}
		canResolve := false
		if reply == nil && !resolved && a.writable() && c.mode == "on" {
			for actor := range a.mine {
				canResolve = canResolve || a.resolves(actor, author)
			}
		}
		visible := make([]string, 0, len(mentions))
		for _, target := range mentions {
			if a.recipients[target] != nil {
				visible = append(visible, target)
			}
		}
		return M{"comment_id": key, "criterion_id": criterion, "reply_to": reply, "author_term": author,
			"text": text, "mentions": visible, "created_at": at.UTC(), "version": version, "resolved": resolved, "can_resolve": canResolve}, nil
	})
	if err != nil {
		return nil, err
	}
	return c.page(items)
}

func partsCommentWrite(c *command) (M, error) {
	a, err := partsCommentAccess(c)
	if err != nil {
		return nil, err
	}
	actor := str(c.input, "actor_term")
	if !a.mine[actor] || c.termID != actor {
		return nil, fail(404, "unavailable")
	}
	if !a.writable() {
		return nil, fail(409, "read_only")
	}
	resolve := c.kind == "comment.resolve"
	root := str(c.target, "comment_id")
	criterion := str(c.input, "criterion_id")
	var mentions []string
	if !resolve {
		root = str(c.input, "reply_to")
		mentions, _ = partsStrings(list(c.input, "mentions"))
		for _, target := range mentions {
			if a.recipients[target] == nil {
				return nil, fail(404, "unavailable")
			}
		}
	}
	var version int64
	if root != "" {
		var anchor, author string
		var resolved bool
		err = c.tx.QueryRow(c.ctx, `SELECT criterion_id,author_term::text,version,resolved FROM work_comments
			WHERE item_id=$1 AND delivery_id=$2 AND id=$3 AND reply_to IS NULL FOR UPDATE`, a.item.ID, a.delivery, root).
			Scan(&anchor, &author, &version, &resolved)
		if err != nil {
			return nil, err
		}
		if resolve && !a.resolves(actor, author) || !resolve && criterion != anchor {
			return nil, fail(404, "unavailable")
		}
		if resolved {
			return nil, fail(409, "thread_resolved")
		}
	}
	if err = c.match("C", version); err != nil {
		return nil, err
	}
	version++
	if root != "" {
		if _, err = c.tx.Exec(c.ctx, `UPDATE work_comments SET version=$2,resolved=$3 WHERE id=$1`, root, version, resolve); err != nil {
			return nil, err
		}
		if resolve {
			return M{"comment_id": root, "version": version, "resolved": true}, nil
		}
	}
	key := id()
	if _, err = c.tx.Exec(c.ctx, `INSERT INTO work_comments
		(id,item_id,delivery_id,criterion_id,reply_to,author_term,body,created_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8)`,
		key, a.item.ID, a.delivery, criterion, nullableID(root), actor, c.input["text"], c.now); err != nil {
		return nil, err
	}
	for _, target := range mentions {
		if _, err = c.tx.Exec(c.ctx, `INSERT INTO work_comment_mentions(delivery_id,comment_id,term_id) VALUES($1,$2,$3)`,
			a.delivery, key, target); err != nil {
			return nil, err
		}
	}
	return M{"comment_id": key, "version": version, "resolved": false}, nil
}
