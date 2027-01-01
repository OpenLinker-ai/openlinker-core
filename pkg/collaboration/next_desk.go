package collaboration

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
)

func init() {
	nextRead("/desk", "desk", deskList)
	nextRead("/desk/groups/:group_ref", "desk", deskList)
	nextRead("/desk/actions/:action_ref", "desk", deskDetail)
	nextRead("/desk/notices", "", deskNotices)
	nextRead("/handover", "handover", deskResponsibilities)
	nextRead("/closeout", "", deskCloseout)
	nextRead("/closeout/:responsibility_ref", "", deskCloseoutDetail)
	for _, kind := range []string{"desk.snooze", "desk.resume", "desk.remind", "desk.read"} {
		nextAction(kind, deskCommit, deskGuard)
	}
	nextTick(deskCleanup)
}

type deskRow struct {
	deskAction
	ref, source, group, revision, responsibility string
	canSnooze                                    bool
}

type deskRows map[string]*deskRow

func deskMaterialize(c *command, name, purpose string, actions []deskAction) ([]deskRow, error) {
	rows := make([]deskRow, 0, len(actions))
	refs := []string{}
	signatures := deskSignatures{c: c}
	var lastItem, lastGroup string
	for i := range actions {
		a := &actions[i]
		if a.Key == "" || a.Occurrence == "" || a.Version == "" || a.Kind == "" || a.Route == "" || a.Object == "" || a.Since.IsZero() || a.Lane == "" {
			return nil, fail(503, "source_unavailable")
		}
		if !a.Hard.IsZero() && !a.Hard.After(c.now) {
			continue
		}
		rows = append(rows, deskRow{deskAction: *a, source: name})
		r := &rows[len(rows)-1]
		if a.legacy != "" {
			r.ref = a.Occurrence
		} else {
			r.ref = signatures.opaque("action", name, a.Key, a.Kind, a.Role, a.Occurrence)
			if a.Kind == "prepare" || a.Kind == "revise" || a.Kind == "follow_up" {
				refs = append(refs, r.ref)
			}
			r.policy = 2
		}
		if r.ItemID != "" {
			if lastItem != r.ItemID {
				lastItem, lastGroup = r.ItemID, signatures.opaque("group", "item", r.ItemID)
			}
			r.group = lastGroup
		} else {
			r.group = signatures.opaque("group", name, r.Route, r.Object)
		}
		if purpose != "desk" {
			r.responsibility = signatures.opaque("responsibility", purpose, name, r.ref)
		}
	}
	if len(refs) > 0 {
		if err := deskPreferences(c, rows, refs); err != nil {
			return nil, err
		}
	}
	for i := range rows {
		r := &rows[i]
		r.Allowed = slices.Clone(r.Allowed)
		if r.Allowed == nil {
			r.Allowed = []string{}
		}
		if r.Target == nil && r.vacantSlot == "" {
			r.Target = M{}
		}
		if r.policy == 2 && r.Lane == "mine" {
			_, r.canSnooze = deskWake(r.Kind, r.legacy != "", c.now, c.now.Add(time.Hour), r.Due, r.Hard)
			if r.canSnooze && r.effective.After(c.now) {
				wake, ok := deskWake(r.Kind, r.legacy != "", c.now, r.requested, r.Due, r.Hard)
				if ok {
					if wake.Before(r.effective) {
						r.effective = wake
					}
					r.Lane = "later"
				}
			}
		}
		if r.Lane != "later" {
			r.requested, r.effective = time.Time{}, time.Time{}
		}
		if r.canSnooze && c.nextMode("desk") == "on" && (r.Lane == "mine" || r.Lane == "later") && purpose == "desk" {
			r.Allowed = append(r.Allowed, "desk.snooze")
		} else {
			r.canSnooze = false
		}
		if r.Lane == "later" && c.nextMode("desk") != "disabled" && purpose == "desk" {
			r.Allowed = append(r.Allowed, "desk.resume")
		}
		if r.recipient != "" && r.Lane == "waiting" && purpose == "desk" && c.nextMode("desk") == "on" {
			r.Allowed = append(r.Allowed, "desk.remind")
		} else {
			r.recipient = ""
		}
		revision, err := signatures.revision(r)
		if err != nil {
			return nil, err
		}
		r.revision = revision
	}
	return rows, nil
}

func deskPreferences(c *command, rows []deskRow, refs []string) error {
	byRef := make(map[string]*deskRow, len(rows))
	for i := range rows {
		byRef[rows[i].ref] = &rows[i]
	}
	found, err := c.tx.Query(c.ctx, `SELECT action_ref::text,version,policy,requested_until,effective_until
 FROM work_desk_preferences WHERE user_id=$1 AND epoch=$2 AND action_ref=ANY($3::uuid[])`, c.actor, c.epoch, refs)
	if err != nil {
		return err
	}
	defer found.Close()
	for found.Next() {
		var ref string
		var v, p int64
		var requested, until *time.Time
		if err = found.Scan(&ref, &v, &p, &requested, &until); err != nil {
			return err
		}
		r := byRef[ref]
		r.preference, r.policy, r.requested, r.effective = v, p, inboxTime(requested), inboxTime(until)
	}
	return found.Err()
}

func (r deskRow) view() M {
	return M{
		"action_ref": r.ref, "revision": r.revision, "source": r.source, "domain": r.source, "kind": r.Kind, "role": r.Role, "lane": r.Lane,
		"route_kind": r.Route, "object_ref": r.Object, "target": r.targetView(), "allowed_actions": r.Allowed, "allowed": r.Allowed,
		"condition": inboxOptional(r.Condition), "label": inboxOptional(r.Label), "since": r.Since.UTC(), "due_at": inboxNullable(r.Due),
		"hard_until": inboxNullable(r.Hard), "can_snooze": r.canSnooze, "requested_until": inboxNullable(r.requested),
		"effective_until": inboxNullable(r.effective), "preference_version": r.preference, "recipient_ref": inboxOptional(r.recipient),
		"reason": inboxOptional(r.Reason), "responsible_label": inboxOptional(r.Responsible),
		"next_check_at": inboxNullable(r.NextCheck), "recheck_at": inboxNullable(r.NextCheck), "verify": r.Verify,
	}
}

func (r deskRow) detail(c *command) (M, error) {
	view := r.view()
	if r.Kind == "review" && r.Route == "checks" && r.Lane == "mine" {
		if deskProofDetail == nil {
			return nil, fail(503, "source_unavailable")
		}
		data, err := deskProofDetail(c, r.ItemID, r.review, r.delivery, r.round)
		if err != nil {
			return nil, err
		}
		if data == nil {
			return nil, fail(404, "unavailable")
		}
		for _, field := range []string{"base", "proof_ref", "projection", "findings", "J", "V", "required", "review_id", "round_id", "delivery_id", "item_id", "decision_revision", "criteria", "allowed_actions", "voted"} {
			if v, ok := data[field]; ok {
				view[field] = v
			}
		}
	}
	return view, nil
}

func deskRemember(c *command, purpose string, rows []*deskRow) error {
	refs, names, keys := []string{}, []string{}, []string{}
	seen := map[string]bool{}
	for _, r := range rows {
		ref := r.ref
		if purpose != "desk" {
			ref = r.responsibility
		} else if r.legacy != "" {
			continue
		}
		if ref == "" || seen[ref] {
			continue
		}
		seen[ref] = true
		refs, names, keys = append(refs, ref), append(names, r.source), append(keys, r.Key)
	}
	if len(refs) == 0 {
		return nil
	}
	_, err := c.tx.Exec(c.ctx, `INSERT INTO work_desk_refs(action_ref,user_id,epoch,source,source_key,purpose,created_at,expires_at)
 SELECT x.ref,$1,$2,x.name,x.key,$3,$4,$4::timestamptz+interval '720 hours'
 FROM unnest($5::uuid[],$6::text[],$7::text[]) x(ref,name,key)
 ORDER BY x.ref ON CONFLICT(action_ref) DO UPDATE SET expires_at=excluded.expires_at
 WHERE work_desk_refs.expires_at<$4::timestamptz+interval '48 hours'`,
		c.actor, c.epoch, purpose, c.now, refs, names, keys)
	return err
}

func deskLocate(c *command, purpose, ref string) (string, string, error) {
	if !isID(ref) {
		return "", "", fail(404, "unavailable")
	}
	var source, key string
	err := c.tx.QueryRow(c.ctx, `SELECT source,source_key FROM work_desk_refs
 WHERE action_ref=$1 AND user_id=$2 AND epoch=$3 AND purpose=$4 AND expires_at>$5
 UNION ALL SELECT 'work',item_id::text FROM work_desk_occurrences
 WHERE $4='desk' AND action_ref=$1 AND user_id=$2 AND epoch=$3 AND ended_at IS NULL AND deployment=$6 LIMIT 1`,
		ref, c.actor, c.epoch, purpose, c.now, c.deployment).Scan(&source, &key)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", "", fail(404, "unavailable")
	}
	return source, key, err
}

func deskResolve(c *command, purpose, ref string) (deskRow, error) {
	source, key, err := deskLocate(c, purpose, ref)
	if err != nil {
		return deskRow{}, err
	}
	if deskSources[source] == nil || purpose == "desk" && !deskListed(c, source) {
		return deskRow{}, fail(404, "unavailable")
	}
	batch, err := deskScanSource(c, source, deskQuery{Purpose: purpose, Keys: []string{key}, Limit: 1})
	if err != nil {
		return deskRow{}, err
	}
	for _, r := range batch.rows {
		if (purpose == "desk" && r.ref == ref) || (purpose != "desk" && r.responsibility == ref) {
			return r, nil
		}
	}
	return deskRow{}, fail(404, "unavailable")
}

func deskDetail(c *command) (M, error) {
	if len(c.query) != 0 {
		return nil, fail(422, "invalid_filter")
	}
	r, err := deskResolve(c, "desk", str(c.target, "action_ref"))
	if err != nil {
		return nil, err
	}
	return r.detail(c)
}

type deskBatch struct {
	rows  []deskRow
	after string
}

type deskSourceScope struct {
	open, adjacent bool
}

func (s *deskSourceScope) close(c *command) error {
	if !s.open {
		return nil
	}
	s.open = false
	_, err := c.tx.Exec(c.ctx, deskRollback+"; RELEASE SAVEPOINT desk_source")
	return err
}

func deskScanSource(c *command, source string, q deskQuery) (deskBatch, error) {
	var scope deskSourceScope
	return scope.scan(c, source, q)
}

func (s *deskSourceScope) scan(c *command, source string, q deskQuery) (batch deskBatch, err error) {
	start := time.Now()
	defer deskObserve(c.ctx, source, start)
	scan := deskSources[source]
	if scan == nil {
		return deskBatch{}, fail(503, "source_unavailable")
	}
	defer func() {
		if !s.adjacent || err != nil {
			if rollbackErr := s.close(c); rollbackErr != nil {
				batch, err = deskBatch{}, errors.Join(err, rollbackErr)
			}
		}
	}()
	if s.open && q.canRestart(c, source) {
		q.restart = source
	} else {
		options := "SAVEPOINT desk_source"
		if s.open {
			options = deskRollback
		}
		options += "; " + deskLockLimit + "; " + deskQueryLimit
		for _, setting := range deskPlanSettings(c, source) {
			options += "; " + setting
		}
		s.open = true
		if _, err = c.tx.Exec(c.ctx, options); err != nil {
			return deskBatch{}, err
		}
	}
	local := *c
	local.loaded = nil
	if len(q.Keys) > 100 {
		return batch, fail(422, "narrow_scope")
	}
	q.Limit = 100
	for page := 0; page < 5; page++ {
		if page > 0 {
			remaining := 500*time.Millisecond - time.Since(start)
			if remaining < time.Millisecond {
				return batch, fail(503, "source_unavailable")
			}
			if _, err = c.tx.Exec(c.ctx, fmt.Sprintf("SET LOCAL statement_timeout='%dms'", remaining.Milliseconds())); err != nil {
				return batch, err
			}
		}
		raw, after, err := scan(&local, q)
		q.restart = ""
		if err != nil {
			return batch, err
		}
		rows, err := deskMaterialize(&local, source, q.Purpose, raw)
		if err != nil {
			return batch, err
		}
		if time.Since(start) > 500*time.Millisecond {
			return batch, fail(503, "source_unavailable")
		}
		if len(batch.rows) == 0 {
			batch.rows = rows
		} else {
			batch.rows = append(batch.rows, rows...)
		}
		batch.after = after
		if after == "" || len(q.Keys) > 0 {
			break
		}
		if after == q.After {
			return batch, fail(503, "source_unavailable")
		}
		q.After = after
	}
	return batch, nil
}

func deskCleanup(c *command) error {
	var installed, prefs, handover bool
	if err := c.tx.QueryRow(c.ctx, `SELECT to_regclass('public.work_desk_page_sessions') IS NOT NULL,
 to_regclass('public.work_next_notices') IS NOT NULL,to_regclass('public.work_handover_fences') IS NOT NULL`).Scan(&installed, &prefs, &handover); err != nil || !installed {
		return err
	}
	if err := deskClearOrphans(c, prefs, handover); err != nil {
		return err
	}
	for _, stmt := range []string{
		`DELETE FROM work_desk_page_sessions WHERE page_ref IN (SELECT page_ref FROM work_desk_page_sessions WHERE expires_at<=$1 ORDER BY expires_at LIMIT 500 FOR UPDATE SKIP LOCKED)`,
		`DELETE FROM work_desk_refs WHERE action_ref IN (SELECT action_ref FROM work_desk_refs WHERE expires_at<=$1 ORDER BY expires_at LIMIT 500 FOR UPDATE SKIP LOCKED)`,
		`DELETE FROM work_desk_preferences WHERE action_ref IN (SELECT action_ref FROM work_desk_preferences WHERE updated_at<=$1::timestamptz-interval '720 hours' AND (effective_until IS NULL OR effective_until<=$1) LIMIT 500 FOR UPDATE SKIP LOCKED)`,
	} {
		if _, err := c.tx.Exec(c.ctx, stmt, c.now); err != nil {
			return err
		}
	}
	if !prefs {
		return nil
	}
	for _, stmt := range []string{
		`DELETE FROM work_next_reminders WHERE op_ref IN (SELECT op_ref FROM work_next_reminders WHERE created_at<=$1::timestamptz-interval '720 hours' ORDER BY created_at LIMIT 500 FOR UPDATE SKIP LOCKED)`,
		`DELETE FROM work_next_notices WHERE notice_ref IN (SELECT notice_ref FROM work_next_notices WHERE expires_at<=$1 ORDER BY expires_at LIMIT 500 FOR UPDATE SKIP LOCKED)`,
	} {
		if _, err := c.tx.Exec(c.ctx, stmt, c.now); err != nil {
			return err
		}
	}
	return nil
}
