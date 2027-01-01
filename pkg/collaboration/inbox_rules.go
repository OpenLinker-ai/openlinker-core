package collaboration

import (
	"cmp"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

type inboxEntry struct {
	policy                                                            int64
	requested                                                         time.Time
	id, item, code, user, kind, slot, term, source, delivery, roundID string
	epoch, version                                                    int64
	highest                                                           int
	since, due, hard, end, snoozeStart, snoozeEnd                     time.Time
	child, canTake, canDecide, canPreview, round                      bool
}

type inboxTrigger struct {
	level int
	at    time.Time
}

type inboxSeat struct {
	user, slot, term string
	epoch            int64
	appointed        bool
}

type inboxOffer struct {
	id, slot, stage, incumbent, user string
	epoch                            int64
	hard                             time.Time
}

type inboxReview struct {
	id, delivery, lead, status string
	eligible                   map[string]bool
	closed                     time.Time
}

type inboxBlocker struct {
	id, owner, lead, mode, state string
}

type inboxFacts struct {
	item, code, state, mode, eventID                       string
	seats                                                  map[string]inboxSeat
	offers                                                 []inboxOffer
	latest                                                 inboxReview
	blocker                                                inboxBlocker
	reviewers                                              int
	frozen, noConsensus                                    bool
	now, due, changed, bodyUntil, closed, unavailableSince time.Time
	vacancies                                              map[string]time.Time
}

func (e inboxEntry) deadline() time.Time {
	if !e.hard.IsZero() {
		return e.hard
	}
	return e.due
}

func inboxEvent(kind string) bool {
	switch kind {
	case "draft_expiring", "inactive", "submitted", "changes_requested", "assigned", "accepted", "canceled":
		return true
	}
	return false
}

func (e inboxEntry) triggers() []inboxTrigger {
	d := e.deadline()
	if inboxEvent(e.kind) || d.IsZero() {
		return []inboxTrigger{{0, e.since}}
	}
	if !e.hard.IsZero() && !e.since.Before(e.hard) {
		return nil
	}
	var out []inboxTrigger
	soon := d.Add(-24 * time.Hour)
	if e.since.Before(soon) {
		out = append(out, inboxTrigger{0, e.since})
	}
	if e.since.Before(d) {
		if soon.Before(e.since) {
			soon = e.since
		}
		out = append(out, inboxTrigger{1, soon})
	}
	if e.hard.IsZero() {
		if d.Before(e.since) {
			d = e.since
		}
		out = append(out, inboxTrigger{2, d})
	}
	return out
}

func (e inboxEntry) pending(now, from time.Time) (inboxTrigger, bool) {
	if (!e.hard.IsZero() && !now.Before(e.hard)) || (!e.end.IsZero() && !now.Before(e.end)) {
		return inboxTrigger{}, false
	}
	var latest inboxTrigger
	found := false
	for _, point := range e.triggers() {
		if point.level > e.highest && !point.at.After(now) && !point.at.Before(from) {
			latest, found = point, true
		}
	}
	return latest, found
}

func (e inboxEntry) snoozed(now time.Time) bool {
	if e.snoozeStart.IsZero() || now.Before(e.snoozeStart) || !now.Before(e.snoozeEnd) {
		return false
	}
	if e.policy == 2 {
		_, ok := deskWake(e.kind, true, now, e.requested, e.due, e.hard)
		return ok
	}
	if d := e.deadline(); !d.IsZero() {
		for _, threshold := range []time.Time{d.Add(-24 * time.Hour), d} {
			if threshold.After(e.snoozeStart) && !threshold.After(now) {
				return false
			}
		}
	}
	return true
}

func parseInboxInstant(raw string) (time.Time, bool) {
	if !datePattern.MatchString(raw) || strings.HasSuffix(raw, "-00:00") {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339Nano, raw)
	return t.UTC(), err == nil && t.Year() > 0
}

func (e inboxEntry) parseSnooze(now time.Time, v any) (time.Time, bool) {
	if v == nil {
		return time.Time{}, true
	}
	raw, ok := v.(string)
	if !ok || !strings.HasSuffix(raw, "Z") {
		return time.Time{}, false
	}
	t, ok := parseInboxInstant(raw)
	if !ok || !t.After(now) || t.After(now.Add(7*24*time.Hour)) {
		return time.Time{}, false
	}
	if e.policy == 2 {
		return deskWake(e.kind, true, now, t, e.due, e.hard)
	}
	if d := e.deadline(); !d.IsZero() && t.After(d) {
		return time.Time{}, false
	}
	return t, true
}

func (f inboxFacts) live() bool {
	return (f.mode == "on" || f.mode == "drain") && !f.frozen && f.seats["O"].term != "" && (f.bodyUntil.IsZero() || f.now.Before(f.bodyUntil))
}

func (f inboxFacts) entry(s inboxSeat, kind, source string) inboxEntry {
	return inboxEntry{item: f.item, code: f.code, user: s.user, term: s.term, slot: s.slot, epoch: s.epoch, kind: kind, source: source,
		highest: -1, since: f.now, due: f.due, round: f.reviewers > 1}
}

func (f inboxFacts) slots() []string {
	slots := []string{"L"}
	for n := 1; n <= f.reviewers; n++ {
		slots = append(slots, "R"+strconv.Itoa(n))
	}
	return slots
}

func (f inboxFacts) staffing() []inboxEntry {
	if f.mode != "on" {
		return nil
	}
	owner := f.seats["O"]
	reviewersReady := true
	for slot := range f.reviewers {
		if f.seats["R"+strconv.Itoa(slot+1)].term == "" {
			reviewersReady = false
		}
	}
	active := map[string]inboxOffer{}
	for _, o := range f.offers {
		if f.now.Before(o.hard) && f.seats[o.slot].term == o.incumbent {
			active[o.slot] = o
		}
	}
	var out []inboxEntry
	for _, slot := range f.slots() {
		offer, found := active[slot]
		if !found {
			if f.seats[slot].term != "" {
				continue
			}
			e := f.entry(owner, "fill_seat", f.item)
			e.slot = slot
			if at := f.vacancies[slot]; !at.IsZero() {
				e.since = at
			}
			out = append(out, e)
			continue
		}
		var e inboxEntry
		switch offer.stage {
		case "applied":
			e = f.entry(owner, "verify_offer", offer.id)
		case "verified":
			if slot == "L" && offer.incumbent != "" && !reviewersReady {
				continue
			}
			e = f.entry(inboxSeat{user: offer.user, epoch: offer.epoch}, "accept_offer", offer.id)
		default:
			continue
		}
		e.slot, e.hard = slot, offer.hard
		out = append(out, e)
	}
	return out
}

func (f inboxFacts) actions() []inboxEntry {
	if !f.live() {
		return nil
	}
	owner, lead := f.seats["O"], f.seats["L"]
	q := f.latest
	if f.state == "review" {
		if q.status != "pending" || q.lead != lead.term || lead.term == "" || f.noConsensus && f.reviewers > 1 {
			return nil
		}
		var out []inboxEntry
		for _, slot := range f.slots()[1:] {
			s := f.seats[slot]
			if s.term == "" {
				return nil
			}
			if q.eligible[s.term] {
				e := f.entry(s, "review", q.id)
				e.delivery = q.delivery
				out = append(out, e)
			}
		}
		return out
	}
	if f.state != "working" && f.state != "open" {
		return nil
	}
	out := f.staffing()
	if lead.term == "" || f.state != "working" {
		return out
	}
	b := f.blocker
	if b.lead == lead.term && b.owner == owner.term {
		switch {
		case b.state == "open" && b.mode == "ask_owner":
			return append(out, f.entry(owner, "answer", b.id))
		case b.state == "answered":
			return append(out, f.entry(lead, "check_answer", b.id))
		case b.state == "open" && b.mode == "record":
			return append(out, f.entry(lead, "follow_up", b.id))
		}
	}
	if q.lead == lead.term && q.status == "changes_requested" {
		e := f.entry(lead, "revise", q.id)
		e.delivery = q.delivery
		return append(out, e)
	}
	source := q.id
	if source == "" || q.lead != lead.term {
		source = lead.term
	}
	return append(out, f.entry(lead, "prepare", source))
}

func (f inboxFacts) timers() []inboxEntry {
	if !f.live() || f.changed.IsZero() {
		return nil
	}
	start := f.changed.Add(90 * 24 * time.Hour)
	const period = 30 * 24 * time.Hour
	kind := "inactive"
	if f.state == "draft" {
		kind = "draft_expiring"
		start = f.changed.Add(23 * 24 * time.Hour)
	} else if f.state != "working" && f.state != "open" && f.state != "review" {
		return nil
	}
	if kind == "inactive" && f.now.After(start) {
		start = start.Add(f.now.Sub(start) / period * period)
	}
	end := start.Add(period)
	if kind == "draft_expiring" {
		end = f.changed.Add(period)
	}
	if !f.now.Before(end) {
		return nil
	}
	var out []inboxEntry
	seen := map[string]bool{}
	for _, slot := range append([]string{"O"}, f.slots()...) {
		seat, ok := f.seats[slot]
		if !ok || seen[seat.user] || kind == "draft_expiring" && slot != "O" {
			continue
		}
		seen[seat.user] = true
		if slot == "L" && f.state != "working" || strings.HasPrefix(slot, "R") && (f.state != "review" || !f.latest.eligible[seat.term]) {
			continue
		}
		e := f.entry(seat, kind, cmp.Or(f.eventID, f.item))
		e.since, e.end, e.due = start, end, time.Time{}
		out = append(out, e)
	}
	return out
}

func validInboxPreference(subject string, in map[string]any) bool {
	v, ok := in["value"]
	if !ok {
		return false
	}
	_, isBool := v.(bool)
	if subject == "subscribe" {
		return len(in) == 2 && in["type"] == "subscribe" && isBool
	}
	if len(in) != 3 || !isID(subject) {
		return false
	}
	switch in["type"] {
	case "archive":
		return in["item_id"] == subject && isBool
	case "snooze":
		_, isText := v.(string)
		return in["action_ref"] == subject && (v == nil || isText)
	}
	return false
}

func validInboxRange(in map[string]any) bool {
	snapshot, _ := in["snapshot_ref"].(string)
	page, hasPage := in["page_ref"]
	if len(in) != 3 || !hasPage || !isID(snapshot) {
		return false
	}
	pageID, _ := page.(string)
	return in["scope"] == "page" && isID(pageID) || in["scope"] == "filtered" && page == nil
}

type inboxQuery struct {
	view, sort, code, kind, cursor string
	from, until                    time.Time
	limit                          int
}

func parseInboxQuery(values url.Values, notices bool) (inboxQuery, bool) {
	q := inboxQuery{view: "visible", sort: "priority", limit: 20}
	if notices {
		q.view = "all"
	}
	for key, vs := range values {
		if len(vs) != 1 || vs[0] == "" {
			return q, false
		}
		v := vs[0]
		switch key {
		case "limit":
			n, err := strconv.Atoi(v)
			if err != nil || n < 1 || n > 100 || strconv.Itoa(n) != v {
				return q, false
			}
			q.limit = n
		case "view":
			allowed := []string{"visible", "snoozed", "all", "verify", "offers"}
			if notices {
				allowed = []string{"all", "unread", "read"}
			}
			if !slices.Contains(allowed, v) {
				return q, false
			}
			q.view = v
		case "sort":
			if notices || v != "priority" && v != "oldest" {
				return q, false
			}
			q.sort = v
		case "item_code":
			if notices || len(v) > 128 || strings.TrimSpace(v) != v {
				return q, false
			}
			q.code = v
		case "kind":
			if !notices || !inboxEvent(v) && v != "ordinary" && v != "due_24h" && v != "overdue" {
				return q, false
			}
			q.kind = v
		case "from", "until":
			t, ok := parseInboxInstant(v)
			if !ok {
				return q, false
			}
			if key == "from" {
				q.from = t
			} else {
				q.until = t
			}
		case "cursor":
			if !isID(v) {
				return q, false
			}
			q.cursor = v
		default:
			return q, false
		}
	}
	return q, q.from.IsZero() || q.until.IsZero() || q.from.Before(q.until)
}

func (q inboxQuery) matches(t time.Time) bool {
	return (q.from.IsZero() || !t.Before(q.from)) && (q.until.IsZero() || t.Before(q.until))
}

func (e inboxEntry) group() string {
	if e.kind == "accept_offer" {
		return e.source
	}
	return e.item
}

func (e inboxEntry) priority() int {
	switch e.kind {
	case "fill_seat", "verify_offer", "accept_offer":
		return 0
	case "answer", "review":
		return 1
	case "revise", "check_answer", "follow_up":
		return 2
	default:
		return 3
	}
}

func inboxOrder(a, b inboxEntry, oldest bool) int {
	if oldest && !a.since.Equal(b.since) {
		return a.since.Compare(b.since)
	}
	ad, bd := a.deadline(), b.deadline()
	if ad.IsZero() != bd.IsZero() {
		if ad.IsZero() {
			return 1
		}
		return -1
	}
	return cmp.Or(ad.Compare(bd), cmp.Compare(a.priority(), b.priority()), a.since.Compare(b.since), cmp.Compare(a.id, b.id), cmp.Compare(a.group(), b.group()))
}

type inboxCounts struct {
	unresolvedGroups, visibleGroups, visibleActions, snoozedGroups, snoozedActions int
}

func inboxGroupActions(entries []inboxEntry, q inboxQuery, now time.Time) ([][]string, inboxCounts) {
	var counts inboxCounts
	all, visible, later := map[string]bool{}, map[string]bool{}, map[string]bool{}
	var selected []inboxEntry
	for _, e := range entries {
		if inboxEvent(e.kind) || !q.matches(e.since) || q.code != "" && (e.kind == "accept_offer" || e.code != q.code) ||
			q.view == "verify" && e.kind != "verify_offer" || q.view == "offers" && e.kind != "accept_offer" {
			continue
		}
		group := e.group()
		all[group] = true
		delayed := e.snoozed(now)
		if delayed {
			later[group] = true
			counts.snoozedActions++
		} else {
			visible[group] = true
			counts.visibleActions++
		}
		if q.view == "all" || (q.view == "snoozed") == delayed {
			selected = append(selected, e)
		}
	}
	counts.unresolvedGroups, counts.visibleGroups, counts.snoozedGroups = len(all), len(visible), len(later)
	slices.SortFunc(selected, func(a, b inboxEntry) int { return inboxOrder(a, b, q.sort == "oldest") })
	positions := map[string]int{}
	groups := make([][]string, 0, len(all))
	for _, e := range selected {
		key := e.group()
		idx, found := positions[key]
		if !found {
			idx = len(groups)
			positions[key] = idx
			groups = append(groups, nil)
		}
		groups[idx] = append(groups[idx], e.id)
	}
	return groups, counts
}

func inboxScan(initial [][]string, live map[string]bool, offset, limit int) ([][]string, int) {
	page := make([][]string, 0, limit)
	for offset < len(initial) && len(page) < limit {
		var current []string
		for _, ref := range initial[offset] {
			if live[ref] {
				current = append(current, ref)
			}
		}
		offset++
		if len(current) > 0 {
			page = append(page, current)
		}
	}
	return page, offset
}
