package collaboration

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func (d *deskProbe) preparation(due time.Time) (string, string, M) {
	d.t.Helper()
	item, owner := inboxHTTPPublish(d.workFixture, M{})
	if !due.IsZero() {
		d.exec("UPDATE work_items SET due_at=$1 WHERE id=$2", due, item)
	}
	lead := inboxHTTPAppoint(d.workFixture, item, owner, "L", "b")
	row := d.action("b", "mine", "prepare")
	return item, lead, row
}

func TestNextPreferenceOldAndNewShareOneValueHTTP(t *testing.T) {
	d := newDeskProbe(t)
	now := time.Now().UTC().Truncate(time.Microsecond)
	item, lead, row := d.preparation(now.Add(25 * time.Hour))
	ref := str(row, "action_ref")
	legacy := str(obj(row, "target"), "action_ref")
	require.NotEmpty(t, legacy)
	pref := "/preferences/" + legacy
	raw := now.Add(2 * time.Hour).Format(time.RFC3339Nano)
	value := M{"until": raw}
	until := now.Add(time.Hour).Format(time.RFC3339Nano)
	d.issue("a", "desk.snooze", row, value, 404)
	d.issue("b", "desk.snooze", row, M{"until": now.Add(8 * 24 * time.Hour).Format(time.RFC3339)}, 422)
	d.issue("b", "desk.snooze", row, M{"until": "2027-01-01T01:00:00+01:00"}, 422)
	results := d.write("b", "desk.snooze", row, value)
	require.Equal(t, until, results["until"])
	require.EqualValues(t, 1, results["preference_version"])
	later := d.action("b", "later", "prepare")
	require.Equal(t, ref, later["action_ref"])
	require.NotEqual(t, row["revision"], later["revision"])
	require.Equal(t, raw, later["requested_until"])
	require.Equal(t, until, later["effective_until"])
	require.Equal(t, until, d.get("b", pref)["value"])
	require.Equal(t, until, inboxTestAction(t, d.get("b", "/actions?view=all"), "L")["snoozed_until"])
	require.Equal(t, 1, d.count("SELECT count(*) FROM work_inbox_entries WHERE id=$1 AND snooze_until=$2 AND requested_until=$3 AND snooze_version=1", legacy, until, raw))
	d.issue("b", "desk.snooze", row, value, 409)
	stale := d.issue("b", "desk.resume", later, M{})
	d.act("b", "preference.set", pref, M{"subject": legacy}, "P1", M{"type": "snooze", "value": nil, "action_ref": legacy}, 200)
	d.check("old recovered", d.post(0, "b", "desk.resume", later, M{}, stale), 409)
	again := d.action("b", "mine", "prepare")
	require.EqualValues(t, 2, again["preference_version"])
	d.act("b", "preference.set", pref, M{"subject": legacy}, "P2", M{"type": "snooze", "value": raw, "action_ref": legacy}, 200)
	fromOld := d.action("b", "later", "prepare")
	require.Equal(t, until, fromOld["effective_until"])
	require.EqualValues(t, 4, d.write("b", "desk.resume", fromOld, M{})["preference_version"])
	require.Nil(t, d.get("b", pref)["value"])
	require.NoError(t, d.h.Tick(t.Context()))
	d.act("b", "term.end", "/items/"+item+"/terms/"+lead+"/end", M{"item_id": item, "term_id": lead}, "T1", M{"actor_term": lead, "reason_code": "leave"}, 200)
	d.read("b", "/desk/actions/"+ref, 404)
	d.send("b", "GET", pref, nil, "", "", 404)
	require.Equal(t, 1, d.count("SELECT count(*) FROM work_desk_occurrences WHERE legacy_id=$1 AND ended_at IS NOT NULL", legacy))
	require.Empty(t, deskTestRows(d.read("b", "/desk?lane=later")))
}

func TestNextPreferenceChangeLaterHTTP(t *testing.T) {
	d := newDeskProbe(t)
	now := time.Now().UTC().Truncate(time.Microsecond)
	_, _, row := d.preparation(now.Add(25 * time.Hour))
	d.write("b", "desk.snooze", row, M{"until": now.Add(2 * time.Hour).Format(time.RFC3339Nano)})
	later := d.action("b", "later", "prepare")
	require.Contains(t, later["allowed_actions"], "desk.snooze")
	require.Contains(t, later["allowed_actions"], "desk.resume")
	change := M{"until": now.Add(30 * time.Minute).Format(time.RFC3339Nano)}
	result := d.write("b", "desk.snooze", later, change)
	require.EqualValues(t, 2, result["preference_version"])
	updated := d.action("b", "later", "prepare")
	require.Equal(t, row["action_ref"], updated["action_ref"])
	require.NotEqual(t, later["revision"], updated["revision"])
	require.Equal(t, result["until"], updated["effective_until"])
	require.Equal(t, change["until"], updated["requested_until"])
	d.issue("b", "desk.snooze", later, change, 409)
	require.EqualValues(t, 3, d.write("b", "desk.resume", updated, M{})["preference_version"])
}

func TestNextPreferenceCutoffAfterLockHTTP(t *testing.T) {
	d := newDeskProbe(t)
	now := time.Now().UTC().Truncate(time.Microsecond)
	item, _, row := d.preparation(now.Add(25 * time.Hour))
	input := M{"until": now.Add(2 * time.Hour).Format(time.RFC3339Nano)}
	ticket := d.issue("b", "desk.snooze", row, input)
	tx, err := d.p.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(t.Context(), "SELECT id FROM work_items WHERE id=$1 FOR UPDATE", item)
	require.NoError(t, err)
	result := make(chan deskWire, 1)
	go func() { result <- d.post(1, "b", "desk.snooze", row, input, ticket) }()
	require.Eventually(t, func() bool {
		return d.count("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND $1=ANY(pg_blocking_pids(pid))", int(tx.Conn().PgConn().PID())) > 0
	}, 2*time.Second, 5*time.Millisecond)
	_, err = tx.Exec(t.Context(), "UPDATE work_inbox_entries SET due_at=clock_timestamp()+interval '24 hours' WHERE item_id=$1 AND kind='prepare'", item)
	require.NoError(t, err)
	require.NoError(t, tx.Commit(t.Context()))
	d.check("post-lock", <-result, 409, 422)
	require.Equal(t, 0, d.count("SELECT count(*) FROM work_inbox_entries WHERE item_id=$1 AND snooze_until IS NOT NULL", item))
	require.False(t, d.action("b", "mine", "prepare")["can_snooze"].(bool))
}

func TestNextPreferenceTwoReplicasHTTP(t *testing.T) {
	for _, actor := range []string{"first", "second", "third", "fourth"} {
		t.Run(actor, testDeskPreferenceRace)
	}
}

func testDeskPreferenceRace(t *testing.T) {
	d := newDeskProbe(t)
	_, _, row := d.preparation(time.Time{})
	ref := str(row, "action_ref")
	for i := range 25 {
		input := M{}
		kind := "desk.resume"
		if i%2 == 0 {
			kind = "desk.snooze"
			input = M{"until": time.Now().UTC().Add(2 * time.Hour).Format(time.RFC3339)}
		}
		tickets := []M{d.issue("b", kind, row, input), d.issue("b", kind, row, input)}
		replies := make(chan deskWire, 2)
		start := make(chan struct{})
		for n := range 2 {
			go func() { <-start; replies <- d.post(n, "b", kind, row, input, tickets[n]) }()
		}
		close(start)
		states := []int{}
		for range 2 {
			res := <-replies
			d.check(kind, res, 200, 409)
			states = append(states, res.status)
		}
		slices.Sort(states)
		require.Equal(t, []int{200, 409}, states)
		row = d.read("b", "/desk/actions/"+ref)
		require.EqualValues(t, i+1, row["preference_version"])
		require.Equal(t, []string{"later", "mine"}[i%2], row["lane"])
	}
}

func TestNextPreferenceReminderDailyQuotaHTTP(t *testing.T) {
	d := newDeskProbe(t)
	item, owner := inboxHTTPPublish(d.workFixture, M{})
	lead := inboxHTTPAppoint(d.workFixture, item, owner, "L", "b")
	path := "/items/" + item
	for n := 1; n <= 11; n++ {
		b := d.act("b", "blocker.open", path+"/blockers", M{"item_id": item}, str(d.get("b", path), "revision"), M{"lead_term": lead, "kind": "material", "mode": "ask_owner", "text": "核对材料"}, 201)
		wait := d.action("b", "waiting", "wait_answer")
		require.Equal(t, item, obj(wait, "target")["item_id"])
		require.NotEmpty(t, wait["recipient_ref"])
		message := M{"recipient_ref": wait["recipient_ref"]}
		if n == 11 {
			ticket := d.issue("b", "desk.remind", wait, message)
			refused := d.check("eleventh reminder", d.post(1, "b", "desk.remind", wait, message, ticket), 429)
			require.Contains(t, fmt.Sprint(refused), "reminder_limit")
			require.Equal(t, 10, d.count("SELECT count(*) FROM work_next_reminders WHERE requester_id=$1", d.users["b"]))
			d.exec(`UPDATE work_next_reminders SET created_at=date_trunc('day',clock_timestamp(),'UTC')-interval '1 microsecond'
 WHERE op_ref=(SELECT op_ref FROM work_next_reminders WHERE requester_id=$1 ORDER BY created_at LIMIT 1)`, d.users["b"])
		}
		require.Equal(t, M{"recorded": true}, d.write("b", "desk.remind", wait, message))
		require.Equal(t, n, d.count("SELECT count(*) FROM work_next_reminders WHERE requester_id=$1", d.users["b"]))
		target := M{"item_id": item, "blocker_id": b["blocker_id"]}
		bp := path + "/blockers/" + str(b, "blocker_id")
		b = d.act("a", "blocker.answer", bp+"/answer", target, str(b, "revision"), M{"owner_term": owner, "lead_term": lead, "blocker_version": b["version"], "text": "按原件核对"}, 200)
		d.act("b", "blocker.resolve", bp+"/resolve", target, str(b, "revision"), M{"owner_term": owner, "lead_term": lead, "blocker_version": b["version"]}, 200)
		d.read("b", "/desk/actions/"+str(wait, "action_ref"), 404)
	}
}

func TestNextPreferenceManualAutomaticOrderAndReadHTTP(t *testing.T) {
	for _, order := range []string{"manual", "auto", "off", "race"} {
		t.Run(order, func(t *testing.T) {
			d := newDeskProbe(t)
			item, lead, _ := d.preparation(time.Time{})
			if order == "off" {
				d.act("a", "preference.set", "/preferences/subscribe", M{"subject": "subscribe"}, "P0", M{"type": "subscribe", "value": false}, 200)
			}
			path := "/items/" + item
			d.act("b", "blocker.open", path+"/blockers", M{"item_id": item}, str(d.get("b", path), "revision"), M{"lead_term": lead, "kind": "material", "mode": "ask_owner", "text": "核对材料"}, 201)
			wait := d.action("b", "waiting", "wait_answer")
			require.NotEmpty(t, wait["recipient_ref"])
			require.Contains(t, wait["allowed_actions"], "desk.remind")
			d.issue("b", "desk.remind", wait, M{"recipient_ref": uuid.NewString()}, 404, 422)
			d.issue("a", "desk.remind", wait, M{"recipient_ref": wait["recipient_ref"]}, 404)
			actor := d.action("a", "mine", "answer")
			require.False(t, actor["can_snooze"].(bool))
			original := str(obj(actor, "target"), "action_ref")
			message := M{"recipient_ref": wait["recipient_ref"]}
			if order == "auto" {
				require.NoError(t, d.h.Tick(t.Context()))
			}
			work := make(chan error, 1)
			if order == "race" {
				go func() { work <- d.h.Tick(t.Context()) }()
			}
			require.Equal(t, M{"recorded": true}, d.write("b", "desk.remind", wait, message))
			if order == "race" {
				require.NoError(t, <-work)
			}
			require.NoError(t, d.h.Tick(t.Context()))
			wait = d.action("b", "waiting", "wait_answer")
			reply := d.request(0, "b", "/operations", "", "", M{"schema": 2, "kind": "desk.remind", "intent_id": str(obj(d.read("b", "/capabilities?schema=2"), "intent_window"), "ref") + "." + uuid.NewString(), "target": M{"action_ref": wait["action_ref"]}, "condition": wait["revision"], "input": message})
			if reply.status == 201 {
				reply = d.post(1, "b", "desk.remind", wait, message, reply.data)
			}
			d.check("manual quota", reply, 409, 429)
			require.Equal(t, 1, d.count("SELECT count(*) FROM work_next_reminders WHERE requester_id=$1", d.users["b"]))
			count := d.count("SELECT count(*) FROM work_next_notices WHERE user_id=$1 AND action_ref=$2", d.users["a"], actor["action_ref"])
			if order == "off" {
				require.Zero(t, count)
				d.act("a", "preference.set", "/preferences/subscribe", M{"subject": "subscribe"}, "P1", M{"type": "subscribe", "value": true}, 200)
				require.NoError(t, d.h.Tick(t.Context()))
				require.Zero(t, d.count("SELECT count(*) FROM work_next_notices WHERE user_id=$1 AND action_ref=$2", d.users["a"], actor["action_ref"]))
				return
			}
			require.Equal(t, 1, count)
			require.Equal(t, 1, d.count(`SELECT count(*) FROM work_notices WHERE entry_id=$1 AND level=0`, original)+d.count("SELECT count(*) FROM work_next_notices WHERE action_ref=$1 AND legacy_id IS NULL", actor["action_ref"]))
			require.Equal(t, 0, d.count("SELECT count(*) FROM work_outbox WHERE entry_id=$1 AND level NOT BETWEEN 0 AND 2", original))
			if order == "manual" {
				page := d.read("a", "/desk/notices")
				require.True(t, page["complete"].(bool))
				var n M
				for _, x := range list(page, "items") {
					m := x.(M)
					if m["action_ref"] == actor["action_ref"] {
						n = m
					}
				}
				require.NotEmpty(t, n)
				require.Nil(t, n["read_at"])
				d.issue("b", "desk.read", n, M{}, 404)
				require.Equal(t, M{"recorded": true}, d.write("a", "desk.read", n, M{}))
				require.Equal(t, actor["action_ref"], d.action("a", "mine", "answer")["action_ref"])
				require.Equal(t, 1, d.count("SELECT count(*) FROM work_next_notices WHERE notice_ref=$1 AND read_at IS NOT NULL AND revision=2", n["notice_ref"]))
			}
		})
	}
}

func TestNextPreferenceClosedDeskAndNoNewWritesHTTP(t *testing.T) {
	d := newDeskProbe(t)
	_, _, row := d.preparation(time.Time{})
	input := M{"until": time.Now().UTC().Add(2 * time.Hour).Format(time.RFC3339)}
	d.write("b", "desk.snooze", row, input)
	current := d.action("b", "later", "prepare")
	ticket := d.issue("b", "desk.resume", current, M{})
	d.exec("UPDATE work_next_policies SET mode='finishing' WHERE feature='desk'")
	t.Cleanup(func() {
		_, _ = d.p.Exec(context.Background(), "UPDATE work_next_policies SET mode='on' WHERE feature='desk'")
	})
	d.check("generation", d.post(1, "b", "desk.resume", current, M{}, ticket), 403, 404, 409)
	d.issue("b", "desk.snooze", current, input, 403, 404, 409)
	page := d.read("b", "/closeout")
	var detail M
	for _, x := range list(page, "items") {
		v := x.(M)
		if v["action_ref"] == current["action_ref"] {
			path := "/closeout/" + str(v, "responsibility_ref")
			detail = d.read("b", path)
			d.read("a", path, 404)
		}
	}
	require.NotEmpty(t, detail)
	ref := str(obj(detail, "target"), "action_ref")
	rev := fmt.Sprint("P", num(detail, "preference_version"))
	d.act("b", "preference.set", "/preferences/"+ref, M{"subject": ref}, rev, M{"type": "snooze", "value": nil, "action_ref": ref}, 200)
	require.Nil(t, d.get("b", "/preferences/"+ref)["value"])
	require.Equal(t, 2, d.count("SELECT version FROM work_preference_policy WHERE singleton"))
}
