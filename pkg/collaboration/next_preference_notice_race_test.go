package collaboration

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func preferenceBlockers(t *testing.T, blocker pgx.Tx, n int) {
	t.Helper()
	require.Eventually(t, func() bool {
		var waiting int
		err := blocker.QueryRow(t.Context(), `WITH RECURSIVE blocked(pid) AS (
          SELECT pg_backend_pid()
          UNION
          SELECT a.pid FROM pg_locks a JOIN blocked x ON x.pid=ANY(pg_blocking_pids(a.pid))
          WHERE NOT a.granted
        ) SELECT count(*)-1 FROM blocked`).Scan(&waiting)
		return err == nil && waiting >= n
	}, 1500*time.Millisecond, 2*time.Millisecond)
}

func (d *deskProbe) reminderOrder(item, owner, lead, order string) string {
	t := d.t
	t.Helper()
	ctx := t.Context()
	require.NoError(t, d.h.Tick(ctx))
	path := "/items/" + item
	opened := d.act("b", "blocker.open", path+"/blockers", M{"item_id": item}, str(d.get("b", path), "revision"), M{"lead_term": lead, "kind": "material", "mode": "ask_owner", "text": "核对下一份清单"}, 201)
	waiting := d.action("b", "waiting", "wait_answer")
	recipient := d.action("a", "mine", "answer")
	input := M{"recipient_ref": waiting["recipient_ref"]}
	ticket := d.issue("b", "desk.remind", waiting, input)
	action := str(recipient, "action_ref")
	entry := str(obj(recipient, "target"), "action_ref")
	require.Equal(t, 0, d.count("SELECT count(*) FROM work_next_notices WHERE action_ref=$1", action))
	require.Equal(t, 1, d.count("SELECT count(*) FROM work_outbox WHERE entry_id=$1 AND level=0 AND completed_at IS NULL", entry))
	delivery := make(chan error, 1)
	response := make(chan deskWire, 1)
	manual := func() { response <- d.post(0, "b", "desk.remind", waiting, input, ticket) }
	automatic := func() { delivery <- d.h.Tick(ctx) }
	if order == "free" {
		first, second := make(chan struct{}), make(chan struct{}, 2)
		go func() { second <- struct{}{}; <-first; manual() }()
		go func() { second <- struct{}{}; <-first; automatic() }()
		<-second
		<-second
		close(first)
	} else {
		blocker, err := d.p.Begin(ctx)
		require.NoError(t, err)
		defer blocker.Rollback(context.Background())
		_, err = blocker.Exec(ctx, "LOCK TABLE work_next_notices IN SHARE MODE")
		require.NoError(t, err)
		first, second := manual, automatic
		if order == "auto" {
			first, second = second, first
		}
		go first()
		preferenceBlockers(t, blocker, 1)
		go second()
		preferenceBlockers(t, blocker, 2)
		require.NoError(t, blocker.Rollback(ctx))
	}
	r, err := <-response, <-delivery
	require.NoError(t, err)
	receipt := d.check("reminder", r, 200)
	require.Equal(t, "committed", receipt["state"])
	require.Equal(t, M{"recorded": true}, receipt["result"])
	require.Equal(t, 1, d.count("SELECT count(*) FROM work_next_reminders WHERE requester_id=$1 AND user_id=$2 AND action_ref=$3 AND op_ref=$4", d.users["b"], d.users["a"], action, ticket["op_ref"]))
	count := func() int {
		return d.count(`SELECT count(*) FROM work_next_notices n JOIN work_inbox_entries e ON e.id=$1
        JOIN work_inbox_users u ON u.user_id=e.user_id AND u.epoch=e.epoch
        WHERE n.action_ref=$2 AND n.stage=0 AND n.channel='inbox' AND n.user_id=e.user_id AND n.epoch=e.epoch
         AND n.subscription_generation=u.subscription_generation AND n.read_at IS NULL AND e.highest_delivered=0`, entry, action)
	}
	require.Equal(t, 1, count())
	require.Equal(t, 1, d.count("SELECT count(*) FROM work_outbox WHERE entry_id=$1 AND level=0 AND outcome='processed' AND completed_at IS NOT NULL", entry))
	require.Zero(t, d.count("SELECT count(*) FROM work_outbox WHERE entry_id=$1 AND level NOT BETWEEN 0 AND 2", entry))
	n := d.count("SELECT count(*) FROM work_notices WHERE entry_id=$1 AND level=0", entry)
	require.Equal(t, n, d.count(`SELECT count(*) FROM work_next_notices n JOIN work_notices old ON old.id=n.legacy_id
         WHERE n.action_ref=$1 AND n.stage=0 AND old.entry_id=$2 AND old.level=0`, action, entry))
	require.Equal(t, 1, n+d.count("SELECT count(*) FROM work_next_notices WHERE action_ref=$1 AND stage=0 AND channel='inbox' AND legacy_id IS NULL", action))
	winner := []string{"manual", "auto"}[n]
	if order != "free" {
		require.Equal(t, order, winner)
	}
	repeated := d.check("repeated", d.post(1, "b", "desk.remind", waiting, input, ticket), 200)
	for _, key := range []string{"intent_id", "op_ref", "kind", "state", "issued_at", "admit_until", "retain_until"} {
		require.NotEmpty(t, receipt[key])
		require.Equal(t, receipt[key], repeated[key])
	}
	require.Equal(t, receipt["result"], repeated["result"])
	require.NoError(t, d.h.Tick(ctx))
	require.Equal(t, 1, count())
	require.Equal(t, 1, d.count("SELECT count(*) FROM work_next_reminders WHERE action_ref=$1", action))
	target := M{"item_id": item, "blocker_id": opened["blocker_id"]}
	bp := path + "/blockers/" + str(opened, "blocker_id")
	reply := d.act("a", "blocker.answer", bp+"/answer", target, str(opened, "revision"), M{"owner_term": owner, "lead_term": lead, "blocker_version": opened["version"], "text": "本清单已核实"}, 200)
	d.act("b", "blocker.resolve", bp+"/resolve", target, str(reply, "revision"), M{"owner_term": owner, "lead_term": lead, "blocker_version": reply["version"]}, 200)
	d.read("a", "/desk/actions/"+action, 404)
	d.read("b", "/desk/actions/"+str(waiting, "action_ref"), 404)
	require.Equal(t, 1, d.count("SELECT count(*) FROM work_desk_occurrences WHERE action_ref=$1 AND ended_at IS NOT NULL", action))
	return winner
}

func TestNextPreferenceReminderRaceHTTP(t *testing.T) {
	deskTestDatabase(t)
	wins := map[string]int{}
	for group := range 11 {
		name := fmt.Sprintf("batch_%02d", group)
		if group == 0 {
			name = "locked"
		}
		if !t.Run(name, func(t *testing.T) {
			d := newDeskProbe(t)
			item, owner := inboxHTTPPublish(d.workFixture, M{})
			lead := inboxHTTPAppoint(d.workFixture, item, owner, "L", "b")
			if group == 0 {
				for _, order := range []string{"manual", "auto"} {
					t.Logf("first=%s", d.reminderOrder(item, owner, lead, order))
				}
				return
			}
			for range 10 {
				wins[d.reminderOrder(item, owner, lead, "free")]++
			}
			require.Equal(t, 10, d.count("SELECT count(DISTINCT action_ref) FROM work_next_reminders WHERE requester_id=$1", d.users["b"]))
		}) {
			return
		}
	}
	require.Equal(t, 100, wins["manual"]+wins["auto"])
	t.Logf("controlled=manual,auto replicas=2 free=100 manual_first=%d automatic_first=%d distinct_deliveries=102 repeated_tickets=102", wins["manual"], wins["auto"])
}
