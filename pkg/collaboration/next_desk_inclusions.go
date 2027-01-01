package collaboration

import (
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

func init() { deskSource("inclusions", deskInclusions) }

type deskInclusion struct {
	k           partsPermission
	d           partsDraft
	i           item
	since       time.Time
	coordinator bool
}

func deskInclusions(c *command, q deskQuery) ([]deskAction, string, error) {
	if c.feature("parts") == "disabled" && q.Purpose == "desk" {
		return nil, "", nil
	}
	records, err := q.firstRows(c, `SELECT k.id::text,k.draft_id::text,k.part_id::text,k.author_id::text,
 k.state,COALESCE(k.disclosure_ref,''),k.author_epoch,k.version,k.content_rev,k.expires_at,k.created_at,
 d.coordinator_term::text,d.target_version,d.version,d.content_rev,d.state,d.draft,d.content_ref,d.recipient_ref,d.created_at,d.expires_at,
 i.id::text,i.owner_id::text,i.brief_ref,i.brief,i.extensions,i.state,i.mode,i.policy,i.review_mode,i.reviewer_count,i.due_at,i.body_until,
 l.user_id=$1 AND l.epoch=$2
 FROM inclusions k JOIN assembly_drafts d ON d.id=k.draft_id AND d.item_id=k.item_id AND d.content_rev=k.content_rev
 JOIN work_items i ON i.id=d.item_id AND i.next_version=d.target_version AND i.state='working'
 JOIN work_terms l ON l.item_id=i.id AND l.id=d.coordinator_term AND l.slot='L' AND l.ended_at IS NULL
 JOIN work_accounts u ON u.user_id=l.user_id AND u.epoch=l.epoch AND u.eligible
 JOIN work_accounts a ON a.user_id=k.author_id AND a.epoch=k.author_epoch AND a.eligible
 WHERE (k.author_id=$1 AND k.author_epoch=$2 OR l.user_id=$1 AND l.epoch=$2)
 AND k.closed_at IS NULL AND k.expires_at>$3 AND (k.state='proposed' OR $4 AND k.state='agreed')
 AND d.closed_at IS NULL AND d.state='collecting' AND d.expires_at>$3
 AND i.closed_at IS NULL AND i.frozen_at IS NULL AND i.cleared_at IS NULL AND i.brief_ref IS NOT NULL
 AND (i.body_until IS NULL OR i.body_until>$3) AND (i.hold_until IS NULL OR i.hold_until>$3)
 AND ($5::uuid[] IS NULL AND ($6::uuid IS NULL OR k.id>$6) OR k.id=ANY($5)) ORDER BY k.id LIMIT $7`,
		c.actor, c.epoch, c.now, q.Purpose != "desk", q.Keys, deskAfter(q), max(q.Limit, len(q.Keys)))
	if err != nil {
		return nil, "", err
	}
	candidates, err := pgx.CollectRows(records, func(row pgx.CollectableRow) (*deskInclusion, error) {
		r := &deskInclusion{}
		k, d, i := &r.k, &r.d, &r.i
		err := row.Scan(&k.ID, &k.DraftID, &k.PartID, &k.AuthorID, &k.State, &k.Disclosure, &k.Epoch, &k.Version, &k.Revision, &k.Expires, &r.since,
			&d.lead, &d.target, &d.version, &d.rev, &d.state, &d.body, &d.content, &d.recipients, &d.created, &d.expires,
			&i.ID, &i.OwnerID, &i.BriefRef, &i.Brief, &i.Extensions, &i.State, &i.Mode, &i.Policy, &i.ReviewMode, &i.ReviewerCount, &i.DueAt, &i.BodyUntil, &r.coordinator)
		d.id = k.DraftID
		i.NextVersion = d.target
		return r, err
	})
	if err != nil || len(candidates) == 0 {
		return nil, "", err
	}
	ids, keys := []string{}, []string{}
	for _, r := range candidates {
		ids = append(ids, r.i.ID)
		keys = append(keys, r.k.ID)
	}
	_, after := deskKeys(q, keys)
	people, err := deskAudience(c, ids)
	if err != nil {
		return nil, "", err
	}
	stale, err := inboxIDs(c, "SELECT DISTINCT l.parent_id::text"+partsStaleLink+" AND l.parent_id=ANY($6::uuid[])", nil, c.storedPolicy().mode != "on", c.incarnation, c.inviteEpoch, c.now, ids)
	if err != nil {
		return nil, "", err
	}
	for _, id := range stale {
		delete(people, id)
	}
	drafts := map[string]*partsDraft{}
	out := make([]deskAction, 0, len(candidates))
	for _, r := range candidates {
		if people[r.i.ID] == nil {
			continue
		}
		r.i.Terms = people[r.i.ID].Terms
		d, checked := drafts[r.d.id]
		if !checked {
			valid, err := deskValidateDraft(c, &r.i, &r.d)
			if err != nil {
				return nil, "", err
			}
			if valid {
				d = &r.d
			}
			drafts[r.d.id] = d
		}
		if d == nil {
			continue
		}
		k := r.k
		choice := d.selection(k.PartID)
		if !k.valid(c, d, choice) {
			continue
		}
		a := deskAction{Key: k.ID, Occurrence: fmt.Sprintf("%s.%d.%d.%s", k.ID, k.Revision, k.Epoch, k.State),
			Version: fmt.Sprint(k.Version), Kind: "inclusion", Role: "author", Lane: "mine", Route: "inclusion", Object: k.ID,
			Since: r.since, Hard: k.Expires, Condition: fmt.Sprint("K", k.Version), Target: M{"inclusion_id": k.ID}}
		for _, end := range []time.Time{d.expires, d.materialEnd, partsTime(choice.source.bodyUntil)} {
			if !end.IsZero() && end.Before(a.Hard) {
				a.Hard = end
			}
		}
		if k.AuthorID == c.actor && k.Epoch == c.epoch {
			if k.State == "proposed" {
				a.Allowed = deskLegal(c, "inclusion.agree", "inclusion.decline")
				if d.requiredBinding != "" && c.nextMode(requiredFeature) != "on" {
					a.Allowed = deskLegal(c, "inclusion.decline")
				}
			} else {
				a.Kind = "inclusion_granted"
				a.Allowed = deskLegal(c, "inclusion.revoke")
			}
			if len(a.Allowed) == 0 {
				a.Disposition, a.Lane = "specialist", "verify"
			}
			out = append(out, a)
		}
		if r.coordinator && k.State == "proposed" {
			a.ItemID, a.Role, a.Kind, a.Lane, a.Reason = r.i.ID, "L", "wait_inclusion", "waiting", "permission_pending"
			a.Condition, a.Route, a.Object = fmt.Sprint("A", d.version), "item", a.ItemID
			a.Target = M{"item_id": a.ItemID, "draft_id": d.id}
			a.Allowed = nil
			out = append(out, a)
		}
	}
	return out, after, nil
}

func deskValidateDraft(c *command, i *item, d *partsDraft) (bool, error) {
	absent := func(err error) (bool, error) {
		if p := knownProblem(err); p != nil && p.status < 500 && p.status != 429 {
			return false, nil
		}
		return false, err
	}
	if err := c.reviewRoster(i); err != nil {
		return absent(err)
	}
	if i.seat("L").ID != d.lead || partsRecipientRef(c, i) != d.recipients {
		return false, nil
	}
	if err := requiredDraftBindingRead(c, i, d); err != nil {
		return absent(err)
	}
	if err := partsValidateDraft(d.body, partsCriteria(i.Brief)); err != nil {
		return absent(err)
	}
	selections, err := partsStoredSelections(c, d.id)
	if err != nil {
		return false, err
	}
	if d.choices, err = partsSelectionsFor(c, i, selections, partsSeatRows); err != nil {
		return absent(err)
	}
	material, err := partsMaterialBinding(c, i, d, "", false)
	if err != nil {
		return absent(err)
	}
	return !reached(c.now, &d.expires) && (d.materialEnd.IsZero() || d.materialEnd.After(c.now)) && partsContent(c, i, d, material) == d.content, nil
}
