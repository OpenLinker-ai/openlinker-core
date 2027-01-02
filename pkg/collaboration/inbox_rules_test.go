package collaboration

import (
	"fmt"
	"net/url"
	"reflect"
	"slices"
	"testing"
	"time"
)

var inboxBase = time.Date(2026, 12, 27, 0, 0, 0, 123000, time.UTC)

func inboxAt(hours int) time.Time {
	return inboxBase.Add(time.Duration(hours) * time.Hour)
}

func TestInboxTriggerThresholds(t *testing.T) {
	for _, tc := range []struct {
		name string
		e    inboxEntry
		want []inboxTrigger
	}{
		{"no deadline", inboxEntry{kind: "prepare", since: inboxAt(0)}, []inboxTrigger{{0, inboxAt(0)}}},
		{"all thresholds", inboxEntry{kind: "prepare", since: inboxAt(0), due: inboxAt(48)}, []inboxTrigger{{0, inboxAt(0)}, {1, inboxAt(24)}, {2, inboxAt(48)}}},
		{"at due soon", inboxEntry{kind: "answer", since: inboxAt(24), due: inboxAt(48)}, []inboxTrigger{{1, inboxAt(24)}, {2, inboxAt(48)}}},
		{"created while due soon", inboxEntry{kind: "review", since: inboxAt(25), due: inboxAt(48)}, []inboxTrigger{{1, inboxAt(25)}, {2, inboxAt(48)}}},
		{"at deadline", inboxEntry{kind: "fill_seat", since: inboxAt(48), due: inboxAt(48)}, []inboxTrigger{{2, inboxAt(48)}}},
		{"created late", inboxEntry{kind: "revise", since: inboxAt(49), due: inboxAt(48)}, []inboxTrigger{{2, inboxAt(49)}}},
		{"business deadline ignored", inboxEntry{kind: "accept_offer", since: inboxAt(12), due: inboxAt(0), hard: inboxAt(72)}, []inboxTrigger{{0, inboxAt(12)}, {1, inboxAt(48)}}},
		{"short invitation", inboxEntry{kind: "verify_offer", since: inboxAt(12), hard: inboxAt(36)}, []inboxTrigger{{1, inboxAt(12)}}},
		{"already expired", inboxEntry{kind: "verify_offer", since: inboxAt(12), hard: inboxAt(12)}, nil},
		{"result", inboxEntry{kind: "accepted", since: inboxAt(48), due: inboxAt(24)}, []inboxTrigger{{0, inboxAt(48)}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.e.triggers(); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %v want %v", got, tc.want)
			}
		})
	}
}

func TestInboxDeliveryPermutationsAndLateTasks(t *testing.T) {
	e := inboxEntry{kind: "answer", since: inboxAt(0), due: inboxAt(48), highest: -1}
	for _, tc := range []struct{ order, want []int }{
		{[]int{0, 1, 2}, []int{0, 1, 2}},
		{[]int{0, 2, 1}, []int{0, 2}},
		{[]int{1, 0, 2}, []int{1, 2}},
		{[]int{1, 2, 0}, []int{1, 2}},
		{[]int{2, 1, 0}, []int{2}},
		{[]int{2, 0, 1}, []int{2}},
	} {
		for _, from := range []int{-1, 30, 49} {
			current := e
			var got []int
			for _, rank := range slices.Concat(tc.order, tc.order) {
				now := inboxAt(24 * rank)
				if trigger, ok := current.pending(now, inboxAt(from)); ok {
					current.highest = trigger.level
					got = append(got, trigger.level)
				}
			}
			want := tc.want
			if from == 30 {
				want = []int{2}
			}
			if from == 49 {
				want = nil
			}
			if !slices.Equal(got, want) {
				t.Errorf("order=%v from=%d got %v want %v", tc.order, from, got, want)
			}
		}
	}
	for _, tc := range []struct {
		now  time.Time
		rank int
	}{
		{inboxAt(-1), -1},
		{inboxAt(0), 0},
		{inboxAt(24).Add(-time.Microsecond), 0},
		{inboxAt(24), 1},
		{inboxAt(48).Add(-time.Microsecond), 1},
		{inboxAt(48), 2},
		{inboxAt(888), 2},
	} {
		got, ok := e.pending(tc.now, inboxAt(-1))
		if ok != (tc.rank >= 0) || ok && got.level != tc.rank {
			t.Errorf("at %s got %#v %t", tc.now, got, ok)
		}
	}
	e.hard = inboxAt(72)
	if got, ok := e.pending(inboxAt(72).Add(-time.Microsecond), inboxAt(-1)); !ok || got.level != 1 {
		t.Fatalf("candidate before hard deadline %v %t", got, ok)
	}
	if _, ok := e.pending(inboxAt(72), inboxAt(-1)); ok {
		t.Fatal("candidate survived expiry")
	}
}

func TestInboxSnoozeClock(t *testing.T) {
	e := inboxEntry{kind: "prepare", since: inboxAt(0), due: inboxAt(72), snoozeStart: inboxAt(47), snoozeEnd: inboxAt(60)}
	if !e.snoozed(inboxAt(48).Add(-time.Microsecond)) || e.snoozed(inboxAt(48)) {
		t.Fatal("threshold should wake only at equality")
	}
	e.snoozeStart = inboxAt(48)
	if !e.snoozed(inboxAt(55)) || e.snoozed(inboxAt(60)) {
		t.Fatal("already crossed threshold or expired snooze")
	}
	e.snoozeStart = inboxAt(50)
	if !e.snoozed(inboxAt(55)) {
		t.Fatal("past threshold woke new snooze")
	}
	e.hard = inboxAt(120)
	if !e.snoozed(inboxAt(55)) {
		t.Fatal("business deadline overrode hard deadline")
	}
	for _, tc := range []struct {
		value any
		ok    bool
	}{
		{nil, true}, {true, false}, {12, false}, {"", false}, {"2026-12-28", false},
		{"2026-12-30T01:00:00+08:00", false}, {"2026-12-28T11:00:00.1234567Z", false},
		{inboxAt(0).Format(time.RFC3339Nano), false},
		{inboxAt(96).Format(time.RFC3339Nano), true},
		{inboxAt(120).Format(time.RFC3339Nano), true},
		{inboxAt(120).Add(time.Microsecond).Format(time.RFC3339Nano), false},
	} {
		_, ok := e.parseSnooze(inboxAt(0), tc.value)
		if ok != tc.ok {
			t.Errorf("value %v allowed=%t", tc.value, ok)
		}
	}
	e.due, e.hard = time.Time{}, time.Time{}
	if _, ok := e.parseSnooze(inboxAt(0), inboxAt(168).Format(time.RFC3339Nano)); !ok {
		t.Error("exactly seven days refused")
	}
	if _, ok := e.parseSnooze(inboxAt(0), inboxAt(168).Add(time.Microsecond).Format(time.RFC3339Nano)); ok {
		t.Error("snooze beyond seven days")
	}
}

func TestInboxSeatAndQuestionTransitions(t *testing.T) {
	owner := inboxSeat{user: "A", epoch: 7, term: "TA", slot: "O"}
	lead := inboxSeat{user: "B", epoch: 8, term: "TB", slot: "L"}
	reviewer := inboxSeat{user: "C", epoch: 9, term: "TC", slot: "R1"}
	f := inboxFacts{item: "I", state: "open", mode: "on", reviewers: 1, seats: map[string]inboxSeat{"O": owner}, now: inboxAt(0), due: inboxAt(1)}
	check := func(want ...string) {
		t.Helper()
		var got []string
		for _, e := range f.actions() {
			got = append(got, e.user+"."+e.kind+"."+e.slot)
			if e.epoch == 0 || e.item != "I" || e.source == "" || e.since.IsZero() {
				t.Errorf("incomplete action %#v", e)
			}
			if e.kind == "accept_offer" && (e.term != "" || e.hard.IsZero()) {
				t.Errorf("candidate authority %#v", e)
			}
		}
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("got %v want %v", got, want)
		}
	}
	check("A.fill_seat.L", "A.fill_seat.R1")
	f.mode = "drain"
	check()
	f.mode = "on"
	offer := inboxOffer{id: "F", slot: "L", stage: "issued", hard: inboxAt(72)}
	f.offers = []inboxOffer{offer}
	check("A.fill_seat.R1")
	f.offers[0].stage = "applied"
	f.offers[0].user = "B"
	f.offers[0].epoch = 8
	check("A.verify_offer.L", "A.fill_seat.R1")
	f.offers[0].stage = "verified"
	f.now = inboxAt(36)
	check("B.accept_offer.L", "A.fill_seat.R1")
	f.now = inboxAt(72)
	check("A.fill_seat.L", "A.fill_seat.R1")
	f.now = inboxAt(24)
	f.seats["L"] = lead
	f.state = "working"
	f.offers[0].user = "D"
	f.offers[0].incumbent = "TB"
	check("B.prepare.L", "A.fill_seat.R1")
	f.seats["R1"] = reviewer
	check("B.prepare.L", "D.accept_offer.L")
	f.offers = nil
	f.latest = inboxReview{id: "Q1", delivery: "D1", lead: "TB", status: "changes_requested"}
	check("B.revise.L")
	f.blocker = inboxBlocker{id: "B1", mode: "ask_owner", state: "open", lead: "TB", owner: "TA"}
	check("A.answer.O")
	f.blocker.state = "answered"
	check("B.check_answer.L")
	f.blocker.mode = "record"
	f.blocker.state = "open"
	check("B.follow_up.L")
	f.blocker.state = "closed"
	check("B.revise.L")
	f.latest = inboxReview{id: "Q2", delivery: "D2", lead: "TB", status: "void"}
	check("B.prepare.L")
	f.latest.status = "changes_requested"
	f.latest.lead = "old"
	check("B.prepare.L")
	f.state = "review"
	f.reviewers = 2
	f.seats["R2"] = inboxSeat{user: "D", epoch: 1, term: "TD", slot: "R2"}
	f.latest = inboxReview{id: "Q3", delivery: "D3", lead: "TB", status: "pending", eligible: map[string]bool{"TC": true, "TD": true}}
	check("C.review.R1", "D.review.R2")
	f.latest.eligible["TD"] = false
	check("C.review.R1")
	f.mode = "drain"
	check("C.review.R1")
	f.frozen = true
	check()
	f.frozen = false
	f.state = "canceled"
	check()
	f.state = "accepted"
	check()
	f.state = "working"
	f.mode = "blocked"
	check()
}

func TestInboxGroupsSnoozeAndSort(t *testing.T) {
	now := inboxAt(1)
	first := inboxEntry{id: "A", item: "I", kind: "verify_offer", since: inboxAt(0), hard: inboxAt(90), due: inboxAt(-1)}
	second := inboxEntry{id: "B", item: "I", kind: "answer", since: inboxAt(0), due: inboxAt(90)}
	delay := func(e *inboxEntry) { e.snoozeStart = now; e.snoozeEnd = inboxAt(20) }
	for _, tc := range []struct {
		count int
		want  inboxCounts
	}{
		{0, inboxCounts{1, 1, 2, 0, 0}}, {1, inboxCounts{1, 1, 1, 1, 1}}, {2, inboxCounts{1, 0, 0, 1, 2}},
	} {
		if tc.count == 1 {
			delay(&first)
		}
		if tc.count == 2 {
			delay(&second)
		}
		for _, view := range []string{"visible", "snoozed", "all"} {
			groups, counts := inboxGroupActions([]inboxEntry{second, first}, inboxQuery{view: view}, now)
			if counts != tc.want {
				t.Errorf("%s/%d got counts %v, want %v", view, tc.count, counts, tc.want)
			}
			count := 2
			if view == "visible" {
				count -= tc.count
			}
			if view == "snoozed" {
				count = tc.count
			}
			if count == 0 && len(groups) != 0 || count > 0 && (len(groups) != 1 || len(groups[0]) != count) {
				t.Fatalf("wrong groups %v", groups)
			}
			if count == 2 && groups[0][0] != "A" {
				t.Fatal("verification must precede answering on tie")
			}
		}
	}
	entries := []inboxEntry{
		{id: "P", item: "P", kind: "prepare", since: inboxAt(-20)},
		{id: "D", item: "D", kind: "fill_seat", since: inboxAt(-1), due: inboxAt(-1)},
		{id: "A", item: "I", kind: "accept_offer", source: "F1", since: inboxAt(-2), hard: inboxAt(2), due: inboxAt(-2)},
		{id: "B", item: "I", kind: "accept_offer", source: "F2", since: inboxAt(-3), hard: inboxAt(4)},
		{id: "C", item: "I", kind: "review", since: inboxAt(-4), due: inboxAt(3)},
	}
	for sort, want := range map[string][][]string{"priority": {{"D"}, {"A"}, {"C"}, {"B"}, {"P"}}, "oldest": {{"P"}, {"C"}, {"B"}, {"A"}, {"D"}}} {
		got, c := inboxGroupActions(entries, inboxQuery{view: "visible", sort: sort}, now)
		if c.visibleGroups != 5 || !reflect.DeepEqual(got, want) {
			t.Errorf("sort=%s got %v counts %+v want %v", sort, got, c, want)
		}
	}
}

func TestInboxPaginationPreservesOriginalMembers(t *testing.T) {
	var initial [][]string
	live := make(map[string]bool)
	for n := 1; n <= 21; n++ {
		key := fmt.Sprint(n)
		live[key] = true
		initial = append(initial, []string{key})
	}
	page, next := inboxScan(initial, live, 0, 20)
	if len(page) != 20 || next != 20 {
		t.Fatal(page, next)
	}
	delete(live, "1")
	for n := 22; n < 122; n++ {
		live[fmt.Sprint(n)] = true
		p, end := inboxScan(initial, live, next, 20)
		if !reflect.DeepEqual(p, [][]string{{"21"}}) || end != 21 {
			t.Fatalf("mutation %d got %v offset %d", n, p, end)
		}
	}
	delete(live, "21")
	p, end := inboxScan(initial, live, next, 20)
	if len(p) != 0 || end != 21 {
		t.Fatal("reintroduced lost member")
	}
	p, end = inboxScan([][]string{{"missing"}, {"1", "2"}, {"3"}, {"4"}}, live, 0, 2)
	if !reflect.DeepEqual(p, [][]string{{"2"}, {"3"}}) || end != 3 {
		t.Fatalf("did not fill past skipped members %v %d", p, end)
	}
}

func TestInboxQueryRejectsUnknownOrWidenedScopes(t *testing.T) {
	for _, raw := range []string{"view=all&view=visible", "view=other", "unknown=1", "limit=0", "limit=101", "limit=-1", "limit=+5", "limit=1.5", "sort=desc", "from=now", "from=2027-01-02T00:00:00Z&until=2027-01-01T00:00:00Z", "item_code=", "kind=anything"} {
		values, err := url.ParseQuery(raw)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := parseInboxQuery(values, false); ok {
			t.Errorf("accepted action query %s", raw)
		}
	}
	for _, raw := range []string{"kind=nonexistent", "sort=oldest", "view=verify", "item_code=ANY", "limit=1000", "cursor="} {
		values, _ := url.ParseQuery(raw)
		if _, ok := parseInboxQuery(values, true); ok {
			t.Errorf("accepted notification query %s", raw)
		}
	}
	for _, tc := range []struct {
		raw     string
		notices bool
	}{
		{"", false}, {"", true}, {"view=verify&sort=oldest&limit=100&from=2027-01-01T00:00:00Z", false}, {"kind=ordinary&view=unread&limit=20", true},
	} {
		values, _ := url.ParseQuery(tc.raw)
		q, ok := parseInboxQuery(values, tc.notices)
		if !ok || q.limit < 1 || q.limit > 100 {
			t.Errorf("refused %q", tc.raw)
		}
	}
}

func TestInboxCalendarEvents(t *testing.T) {
	f := inboxFacts{item: "I", state: "draft", mode: "on", seats: map[string]inboxSeat{
		"O":  {user: "A", epoch: 1, term: "TA", slot: "O"},
		"L":  {user: "B", epoch: 2, term: "TB", slot: "L"},
		"R1": {user: "A", epoch: 1, term: "TR", slot: "R1"},
	}, changed: inboxAt(0), now: inboxAt(0)}
	events := f.timers()
	if len(events) != 1 || events[0].kind != "draft_expiring" || events[0].user != "A" || !events[0].since.Equal(inboxAt(23*24)) || !events[0].end.Equal(inboxAt(30*24)) {
		t.Fatal(events)
	}
	for _, day := range []int{22, 23, 29, 30, 31} {
		_, ok := events[0].pending(inboxAt(day*24), inboxAt(-1))
		if ok != (day >= 23 && day < 30) {
			t.Errorf("draft day %d=%t", day, ok)
		}
	}
	f.state = "working"
	for _, tc := range []struct{ day, start, end int }{{0, 90, 120}, {89, 90, 120}, {90, 90, 120}, {119, 90, 120}, {120, 120, 150}, {189, 180, 210}} {
		f.now = inboxAt(24 * tc.day)
		got := f.timers()
		if len(got) != 2 {
			t.Fatalf("day %d got %v", tc.day, got)
		}
		for _, e := range got {
			if e.kind != "inactive" || !e.since.Equal(inboxAt(tc.start*24)) || !e.end.Equal(inboxAt(tc.end*24)) {
				t.Fatalf("day %d got %v", tc.day, e)
			}
		}
	}
	f.frozen = true
	if len(f.timers()) != 0 {
		t.Error("frozen timers survived")
	}
	f.frozen = false
	f.state = "accepted"
	if len(f.timers()) != 0 {
		t.Error("terminal timers survived")
	}
}

func TestInboxPreferenceAndRangeBodies(t *testing.T) {
	id1, id2 := "a281808c-6a80-42db-bb1c-b0636b1d9b87", "9c482c39-67a5-4624-bab6-4dd3d26d3f72"
	for _, tc := range []struct {
		subject string
		input   map[string]any
		want    bool
	}{
		{"subscribe", map[string]any{"type": "subscribe", "value": false}, true},
		{"subscribe", map[string]any{"type": "subscribe", "value": nil}, false},
		{"subscribe", map[string]any{"type": "subscribe", "value": "false"}, false},
		{id1, map[string]any{"type": "subscribe", "value": true}, false},
		{id1, map[string]any{"type": "archive", "value": true, "item_id": id1}, true},
		{id1, map[string]any{"type": "archive", "value": true, "item_id": id2}, false},
		{id1, map[string]any{"type": "archive", "value": 1, "item_id": id1}, false},
		{id1, map[string]any{"type": "snooze", "value": nil, "action_ref": id1}, true},
		{id1, map[string]any{"type": "snooze", "value": nil, "action_ref": id2}, false},
		{id1, map[string]any{"type": "snooze", "value": nil, "action_ref": id1, "other": 0}, false},
		{id1, map[string]any{"type": "snooze", "action_ref": id1}, false},
		{id1, map[string]any{"type": "unknown", "value": true}, false},
	} {
		if validInboxPreference(tc.subject, tc.input) != tc.want {
			t.Errorf("preference %v", tc.input)
		}
	}
	for _, tc := range []struct {
		input map[string]any
		want  bool
	}{
		{map[string]any{"scope": "page", "snapshot_ref": id1, "page_ref": id2}, true},
		{map[string]any{"scope": "filtered", "snapshot_ref": id1, "page_ref": nil}, true},
		{map[string]any{"scope": "page", "snapshot_ref": id1, "page_ref": nil}, false},
		{map[string]any{"scope": "filtered", "snapshot_ref": id1, "page_ref": id2}, false},
		{map[string]any{"scope": "filtered", "snapshot_ref": id1}, false},
		{map[string]any{"scope": "filtered", "snapshot_ref": "bad", "page_ref": nil}, false},
		{map[string]any{"scope": "all", "snapshot_ref": id1, "page_ref": nil}, false},
		{map[string]any{"scope": "page", "snapshot_ref": id1, "page_ref": id2, "extra": true}, false},
	} {
		if validInboxRange(tc.input) != tc.want {
			t.Errorf("notice range %v", tc.input)
		}
	}
}
