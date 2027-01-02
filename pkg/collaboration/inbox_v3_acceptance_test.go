package collaboration

import (
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestInboxV3VacancyAfterOfferHTTP(t *testing.T) {
	for _, stage := range []string{"declined", "expired", "account_lost", "role_conflict", "revoked"} {
		t.Run(stage, func(t *testing.T) {
			f := inboxHTTPFixture(t)
			h := NewHandler(f.p, f.cfg, nil)
			item, owner := inboxHTTPPublish(f, M{})
			initial := f.get("a", "/actions")
			first := str(inboxTestAction(t, initial, "R1"), "action_id")
			other := inboxTestAction(t, initial, "L")["action_id"]
			require.NoError(t, h.Tick(t.Context()))
			for _, v := range list(f.get("a", "/notices"), "items") {
				id := str(v.(M), "notice_id")
				f.act("a", "notice.read", "/notices/"+id+"/read", M{"notice_id": id}, "N1", M{}, 200)
			}
			require.EqualValues(t, 0, f.get("a", "/notices")["notice_unread"])
			f.act("a", "preference.set", "/preferences/"+first, M{"subject": first}, "P0", M{
				"type": "snooze", "action_ref": first, "value": time.Now().UTC().Add(time.Hour).Format(time.RFC3339)}, 200)
			require.EqualValues(t, 1, f.get("a", "/actions")["snoozed_actions"])
			verified := inboxHTTPVerify(f, item, owner, "R1", "b")
			id := str(verified, "offer_id")
			f.send("a", "GET", "/preferences/"+first, nil, "", "", 404)
			switch stage {
			case "declined":
				f.act("b", "offer.decline", "/offers/"+id+"/decline", M{"offer_id": id}, "F3", M{}, 200)
			case "expired":
				_, err := f.p.Exec(t.Context(), "UPDATE work_offers SET created_at=clock_timestamp()-interval '72 hours',expires_at=clock_timestamp() WHERE id=$1", id)
				require.NoError(t, err)
			case "account_lost":
				_, err := f.p.Exec(t.Context(), "UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", f.users["b"])
				require.NoError(t, err)
			case "role_conflict":
				inboxV3TakeOtherSeat(f, item, owner)
			case "revoked":
				f.act("a", "offer.revoke", "/offers/"+id+"/revoke", M{"offer_id": id}, "F3", M{"owner_term": owner}, 200)
			}
			current := f.get("a", "/actions")
			next := inboxTestAction(t, current, "R1")
			require.Equal(t, "fill_seat", next["kind"])
			require.Contains(t, next["allowed_actions"], "offer.issue")
			require.NotEqual(t, first, next["action_id"])
			require.Equal(t, M{"type": "item", "item_id": item}, next["subject_ref"])
			require.EqualValues(t, 0, current["snoozed_actions"])
			if stage != "role_conflict" {
				require.Equal(t, other, inboxTestAction(t, current, "L")["action_id"])
			}
			for range 2 {
				require.NoError(t, h.Tick(t.Context()))
				require.Equal(t, next, inboxTestAction(t, f.get("a", "/actions"), "R1"))
				var status string
				var vacancy, generation, unread int
				require.NoError(t, f.p.QueryRow(t.Context(), `SELECT o.stage,s.vacancy_generation,s.attention_generation,
                    (SELECT count(*) FROM work_notices WHERE entry_id=$2 AND read_at IS NULL)
                    FROM work_offers o JOIN work_inbox_seats s USING(item_id,slot) WHERE o.id=$1`, id, next["action_id"]).Scan(&status, &vacancy, &generation, &unread))
				require.Equal(t, stage, status)
				require.Equal(t, []int{1, 2, 1}, []int{vacancy, generation, unread})
			}
			var notice string
			require.NoError(t, f.p.QueryRow(t.Context(), "SELECT id::text FROM work_notices WHERE entry_id=$1", next["action_id"]).Scan(&notice))
			require.Equal(t, next["subject_ref"], f.get("a", "/notices/"+notice+"/target"))
			path := "/items/" + item
			f.act("a", "offer.issue", path+"/offers", M{"item_id": item}, str(f.get("a", path), "revision"),
				M{"owner_term": owner, "slot": "R1", "incumbent": nil, "reason_code": "vacancy", "replace": nil}, 201)
			f.send("a", "GET", "/notices/"+notice+"/target", nil, "", "", 404)
		})
	}
}

func inboxV3TakeOtherSeat(f *workFixture, item, owner string) {
	f.t.Helper()
	path := "/items/" + item
	other := f.act("a", "offer.issue", path+"/offers", M{"item_id": item}, str(f.get("a", path), "revision"),
		M{"owner_term": owner, "slot": "L", "incumbent": nil, "reason_code": "vacancy", "replace": nil}, 201)
	id := str(other, "offer_id")
	f.act("b", "offer.apply", "/offers/apply", M{}, "", M{"token": other["fragment"]}, 200)
	pending := f.get("b", "/offers/"+id)
	f.act("a", "offer.verify", "/offers/"+id+"/verify", M{"offer_id": id}, "F2",
		M{"owner_term": owner, "slot": "L", "applicant_ref": pending["applicant_ref"], "check_code": pending["check_code"]}, 200)
	verified := f.get("b", "/offers/"+id)
	require.Len(f.t, list(obj(verified, "effects"), "closes_mine"), 1)
	f.act("b", "offer.accept", "/offers/"+id+"/accept", M{"offer_id": id}, "F3",
		M{"slot": "L", "brief_ref": verified["brief_ref"], "effects_ref": verified["effects_ref"]}, 200)
}

func TestInboxV3PostgresAllDeliveryOrders(t *testing.T) {
	for _, order := range []string{"012", "021", "102", "120", "201", "210"} {
		t.Run(order, func(t *testing.T) {
			f := newInboxFixture(t)
			c := f.c
			c.now = c.now.Add(-49 * time.Hour)
			start := c.now
			f.exec("UPDATE work_inbox_state SET enabled_from=$1 WHERE singleton", start)
			f.newOpen(uuid.NewString(), start.Add(48*time.Hour))
			action := str(inboxTestAction(t, f.read(inboxActions), "L"), "action_id")
			rank := -1
			for position, digit := range order {
				level := int(digit - '0')
				rank = max(rank, level)
				at := start.Add(time.Duration(rank)*24*time.Hour + time.Duration(position)*time.Microsecond)
				f.exec("UPDATE work_outbox SET run_at=$3 WHERE entry_id=$1 AND level=$2", action, level, at)
			}
			rank = -1
			count := 0
			for position, digit := range order {
				level := int(digit - '0')
				latest := max(rank, level)
				c.now = start.Add(time.Duration(latest)*24*time.Hour + time.Duration(position)*time.Microsecond)
				var selected []inboxJob
				for _, job := range f.claim(10) {
					if job.entry == action {
						selected = append(selected, job)
					}
				}
				require.Len(t, selected, 1)
				job := selected[0]
				require.Equal(t, level, f.count("SELECT level FROM work_outbox WHERE id=$1", job.id))
				require.NoError(t, inboxConsume(c, job))
				visible := f.read(inboxNotices)
				if level > rank {
					count++
					require.EqualValues(t, 1, visible["notice_unread"])
					n := list(visible, "items")[0].(M)
					require.Equal(t, []string{"ordinary", "due_24h", "overdue"}[level], n["kind"])
					c.kind, c.condition, c.target, c.input = "notice.read", "N1", M{"notice_id": n["notice_id"]}, M{}
					require.Equal(t, "processed", f.read(inboxRead)["outcome"])
				}
				rank = latest
				require.NoError(t, inboxConsume(c, job))
				require.EqualValues(t, 0, f.read(inboxNotices)["notice_unread"])
				require.Equal(t, count, f.count("SELECT count(*) FROM work_notices WHERE entry_id=$1 AND read_at IS NOT NULL", action))
				require.Equal(t, rank, f.count("SELECT highest_delivered FROM work_inbox_entries WHERE id=$1", action))
			}
			require.Equal(t, 3, f.count("SELECT count(*) FROM work_outbox WHERE entry_id=$1 AND completed_at IS NOT NULL", action))
		})
	}
}

func TestInboxV3ReadThroughWithLostAuthorityHTTP(t *testing.T) {
	f := inboxHTTPFixture(t)
	h := NewHandler(f.p, f.cfg, nil)
	terms := map[string]string{}
	add := func() {
		item, owner := inboxHTTPPublish(f, M{})
		terms[item] = inboxHTTPAppoint(f, item, owner, "L", "b")
	}
	for range 3 {
		add()
	}
	require.NoError(t, h.Tick(t.Context()))
	path := "/notices?kind=ordinary&view=unread&limit=1"
	page := f.get("b", path)
	tail := f.get("b", path+"&cursor="+str(page, "next_cursor"))
	end := f.get("b", path+"&cursor="+str(tail, "next_cursor"))
	require.Nil(t, end["next_cursor"])
	first := str(list(page, "items")[0].(M), "notice_id")
	second := str(list(tail, "items")[0].(M), "notice_id")
	lost := str(list(end, "items")[0].(M), "notice_id")
	item := str(f.get("b", "/notices/"+lost+"/target"), "item_id")
	term := terms[item]
	f.act("b", "term.end", "/items/"+item+"/terms/"+term+"/end", M{"item_id": item, "term_id": term}, "T1",
		M{"actor_term": term, "reason_code": "leave"}, 200)
	f.send("b", "GET", "/notices/"+lost+"/target", nil, "", "", 404)
	add()
	require.NoError(t, h.Tick(t.Context()))
	version := fmt.Sprintf("N%.0f", page["snapshot_version"])
	for _, mode := range []string{"page", "filtered"} {
		var ref any
		if mode == "page" {
			ref = page["page_ref"]
		}
		f.act("b", "notice.range", "/notices/read-through", M{}, version, M{"scope": mode, "snapshot_ref": page["snapshot_ref"], "page_ref": ref}, 200)
		require.NotNil(t, f.get("b", "/notices/"+first)["read_at"])
		require.Equal(t, mode == "page", f.get("b", "/notices/"+second)["read_at"] == nil)
		var marked int
		require.NoError(t, f.p.QueryRow(t.Context(), "SELECT count(*) FROM work_notices WHERE id=$1 AND read_at IS NOT NULL", lost).Scan(&marked))
		require.Zero(t, marked)
	}
	remaining := list(f.get("b", "/notices?kind=ordinary&view=unread"), "items")
	require.Len(t, remaining, 1)
	require.NotContains(t, []string{first, second, lost}, str(remaining[0].(M), "notice_id"))
}

func TestInboxV3ReopenOnceHTTP(t *testing.T) {
	f := inboxHTTPFixture(t)
	h := NewHandler(f.p, f.cfg, nil)
	item, owner := inboxHTTPPublish(f, M{})
	original := f.get("a", "/actions")
	left := inboxTestAction(t, original, "L")
	inboxHTTPVerify(f, item, owner, "R1", "b")
	for range 2 {
		require.Equal(t, left, inboxTestAction(t, f.get("a", "/actions"), "L"))
	}
	f.cfg.WorkItemsMode = "drain"
	defer func() {
		f.cfg.WorkItemsMode = "on"
		require.NoError(t, ChangeMode(t.Context(), f.p, f.cfg))
	}()
	require.NoError(t, ChangeMode(t.Context(), f.p, f.cfg))
	require.NoError(t, h.Tick(t.Context()))
	for _, who := range []string{"a", "b"} {
		drain := f.get(who, "/actions?view=all")
		require.Empty(t, drain["items"])
		require.EqualValues(t, 0, drain["unresolved_groups"])
	}
	f.cfg.WorkItemsMode = "on"
	reopened := map[string]any{}
	for range 2 {
		require.NoError(t, ChangeMode(t.Context(), f.p, f.cfg))
		require.NoError(t, h.Tick(t.Context()))
		next := f.get("a", "/actions")
		require.EqualValues(t, 2, next["visible_actions"])
		for _, slot := range []string{"L", "R1"} {
			action := inboxTestAction(t, next, slot)
			require.Equal(t, "fill_seat", action["kind"])
			require.Contains(t, action["allowed_actions"], "offer.issue")
			require.NotEqual(t, inboxTestAction(t, original, slot)["action_id"], action["action_id"])
			if prior, ok := reopened[slot]; ok {
				require.Equal(t, prior, action["action_id"])
			}
			reopened[slot] = action["action_id"]
		}
		var count int
		require.NoError(t, f.p.QueryRow(t.Context(), `SELECT count(*) FROM work_inbox_seats WHERE item_id=$1 AND needs_attention AND vacancy_generation=1 AND attention_generation=2`, item).Scan(&count))
		require.Equal(t, 2, count)
		require.EqualValues(t, 2, f.get("a", "/notices")["notice_unread"])
	}
}

func TestInboxV3SnoozeOneOfTwoHTTP(t *testing.T) {
	f := inboxHTTPFixture(t)
	item, owner := inboxHTTPPublish(f, M{})
	path := "/items/" + item
	lead := inboxHTTPAppoint(f, item, owner, "L", "b")
	offer := f.act("a", "offer.issue", path+"/offers", M{"item_id": item}, str(f.get("a", path), "revision"),
		M{"owner_term": owner, "slot": "R1", "incumbent": nil, "reason_code": "vacancy", "replace": nil}, 201)
	f.act("c", "offer.apply", "/offers/apply", M{}, "", M{"token": offer["fragment"]}, 200)
	f.act("b", "blocker.open", path+"/blockers", M{"item_id": item}, str(f.get("b", path), "revision"),
		M{"lead_term": lead, "kind": "material", "mode": "ask_owner", "text": "请核对材料。"}, 201)
	h := NewHandler(f.p, f.cfg, nil)
	require.NoError(t, h.Tick(t.Context()))
	assigned := f.get("a", "/notices?kind=assigned&view=unread")
	require.EqualValues(t, 3, assigned["notice_unread"])
	require.Len(t, assigned["items"], 1)
	assignment := str(list(assigned, "items")[0].(M), "notice_id")
	f.act("a", "notice.read", "/notices/"+assignment+"/read", M{"notice_id": assignment}, "N1", M{}, 200)
	check := func(visible, snoozed, unread int) M {
		t.Helper()
		all := f.get("a", "/actions?view=all")
		require.EqualValues(t, 1, all["unresolved_groups"])
		require.EqualValues(t, min(visible, 1), all["visible_groups"])
		require.EqualValues(t, visible, all["visible_actions"])
		require.EqualValues(t, min(snoozed, 1), all["snoozed_groups"])
		require.EqualValues(t, snoozed, all["snoozed_actions"])
		require.Len(t, list(f.get("a", "/actions?view=snoozed"), "items"), min(snoozed, 1))
		require.Len(t, list(f.get("a", "/actions"), "items"), min(visible, 1))
		require.EqualValues(t, unread, f.get("a", "/notices")["notice_unread"])
		return all
	}
	initial := check(2, 0, 2)
	verify, answer := inboxTestAction(t, initial, "R1"), inboxTestAction(t, initial, "O")
	require.Equal(t, "verify_offer", verify["kind"])
	require.Equal(t, "answer", answer["kind"])
	set := func(action M, version string, value any) {
		t.Helper()
		id := str(action, "action_id")
		f.act("a", "preference.set", "/preferences/"+id, M{"subject": id}, version, M{"type": "snooze", "action_ref": id, "value": value}, 200)
	}
	until := time.Now().UTC().Add(time.Hour).Format(time.RFC3339)
	set(verify, "P0", until)
	check(1, 1, 2)
	for _, row := range list(f.get("a", "/notices?view=unread"), "items") {
		id := str(row.(M), "notice_id")
		f.act("a", "notice.read", "/notices/"+id+"/read", M{"notice_id": id}, "N1", M{}, 200)
	}
	set(answer, "P0", until)
	check(0, 2, 0)
	set(answer, "P1", nil)
	check(1, 1, 0)
	require.Equal(t, answer["action_id"], inboxTestAction(t, f.get("a", "/actions"), "O")["action_id"])
	require.Equal(t, verify["action_id"], inboxTestAction(t, f.get("a", "/actions?view=snoozed"), "R1")["action_id"])
}

func TestInboxV3PostgresSnapshotOldestAndReplacement(t *testing.T) {
	f := newInboxFixture(t)
	c := f.c
	lead := workTestUser(t, c.tx)
	assign := func(item string) {
		t.Helper()
		f.exec("UPDATE work_items SET state='working',revision=revision+1 WHERE id=$1", item)
		f.exec(`INSERT INTO work_terms(item_id,slot,user_id,epoch,term_code,person_ref,from_seq,started_at)
            SELECT id,'L',$2,1,$3,$4,revision,$5 FROM work_items WHERE id=$1`, item, lead, uuid.NewString(), uuid.NewString(), c.now)
		require.NoError(t, inboxProject(c, item, "offer.accept"))
	}
	end := func(item string) {
		t.Helper()
		f.exec("UPDATE work_items SET state='open',revision=revision+1 WHERE id=$1", item)
		f.exec(`UPDATE work_terms t SET version=2,ended_at=$2,to_seq=i.revision,reason='leave'
            FROM work_items i WHERE t.item_id=i.id AND i.id=$1 AND t.slot='L' AND t.ended_at IS NULL`, item, c.now)
		require.NoError(t, inboxProject(c, item, "term.end"))
	}
	last := f.newOpen(uuid.NewString(), nil)
	assign(last)
	for i := 1; i <= 20; i++ {
		c.now = c.now.Add(time.Second)
		assign(f.newOpen(uuid.NewString(), c.now.Add(time.Duration(i)*time.Hour)))
	}
	c.actor = lead
	head := f.read(inboxActions)
	require.EqualValues(t, 21, head["visible_groups"])
	require.Len(t, head["items"], 20)
	first := str(list(head, "items")[0].(M), "item_id")
	require.NotEqual(t, last, first)
	c.query.Set("cursor", str(head, "next_cursor"))
	for range 3 {
		c.now = c.now.Add(time.Second)
		end(first)
		assign(first)
		tail := f.read(inboxActions)
		require.Equal(t, true, tail["refresh_available"])
		require.Equal(t, head["as_of"], tail["as_of"])
		require.Len(t, tail["items"], 1)
		require.Equal(t, last, list(tail, "items")[0].(M)["item_id"])
	}
	c.now = c.now.Add(5 * time.Minute)
	_, err := inboxActions(c)
	require.EqualError(t, err, "refresh_required")
	c.query.Del("cursor")
	c.query.Set("sort", "oldest")
	require.Equal(t, last, list(f.read(inboxActions), "items")[0].(M)["item_id"])
	c.query.Del("sort")
	second := f.read(inboxActions)
	c.query.Set("cursor", str(second, "next_cursor"))
	require.Len(t, f.read(inboxActions)["items"], 1)
	end(last)
	require.Empty(t, f.read(inboxActions)["items"])
	assign(last)
	require.Empty(t, f.read(inboxActions)["items"])
	c.query.Del("cursor")
	c.query.Set("limit", "100")
	live := f.read(inboxActions)
	require.Len(t, live["items"], 21)
	require.Equal(t, last, list(live, "items")[20].(M)["item_id"])
}

func TestInboxV3InvitationDeadlineHTTP(t *testing.T) {
	for _, expired := range []bool{false, true} {
		t.Run(fmt.Sprintf("expired_%t", expired), func(t *testing.T) {
			f := inboxHTTPFixture(t)
			friday := time.Date(2020, 1, 3, 12, 0, 0, 0, time.UTC)
			draft := workTestDraft()
			draft["due_at"], draft["due_zone"] = friday.Format(time.RFC3339), "UTC"
			created := f.act("a", "item.create", "/items", M{}, "", M{"create_id": nil, "draft": draft}, 201)
			item := str(created, "item_id")
			detail := f.get("a", "/items/"+item)
			owner := str(list(detail, "terms")[0].(M), "term_id")
			f.act("a", "item.publish", "/items/"+item+"/publish", M{"item_id": item}, "J1", M{
				"owner_term": owner, "mode": "request", "policy": "independent", "initial_reviewer": "pending",
				"brief_ref": detail["brief_ref"], "extensions": M{}}, 200)
			offer := inboxHTTPVerify(f, item, owner, "L", "b")
			id := str(offer, "offer_id")
			entry := inboxTestAction(t, f.get("b", "/actions?view=offers"), "L")
			require.Equal(t, friday.Format(time.RFC3339), entry["due_at"])
			require.Equal(t, offer["expires_at"], entry["hard_until"])
			input := M{"slot": "L", "brief_ref": offer["brief_ref"], "effects_ref": offer["effects_ref"]}
			ticket, _ := f.ticket("b", "offer.accept", M{"offer_id": id}, "F3", input)
			func() {
				tx, err := f.p.Begin(t.Context())
				require.NoError(t, err)
				defer tx.Rollback(t.Context())
				c := &command{ctx: t.Context(), tx: tx, cfg: f.cfg, kind: "offer.accept", actor: f.users["b"], epoch: 1, mode: "on", input: input}
				require.NoError(t, tx.QueryRow(t.Context(), "SELECT invite_epoch FROM work_mode WHERE singleton").Scan(&c.inviteEpoch))
				i, o, err := c.getOffer(id)
				require.NoError(t, err)
				require.True(t, i.DueAt.Equal(friday))
				o.CreatedAt, o.ExpiresAt = friday, friday.Add(72*time.Hour)
				c.now = friday.Add(24 * time.Hour)
				require.NoError(t, c.checkOffer(i, o))
				c.now = o.ExpiresAt.Add(-time.Microsecond)
				require.NoError(t, c.checkOffer(i, o))
				c.now = o.ExpiresAt
				require.EqualError(t, c.checkOffer(i, o), "offer_expired")
			}()
			if expired {
				_, err := f.p.Exec(t.Context(), "UPDATE work_offers SET created_at=clock_timestamp()-interval '72 hours',expires_at=clock_timestamp() WHERE id=$1", id)
				require.NoError(t, err)
				refused := f.send("b", "POST", "/offers/"+id+"/accept", input, str(ticket, "key"), "F3", 410)
				require.Equal(t, "offer_expired", obj(obj(refused, "error"), "details")["reason"])
				require.Empty(t, f.get("b", "/actions?view=offers")["items"])
				return
			}
			accepted := f.send("b", "POST", "/offers/"+id+"/accept", input, str(ticket, "key"), "F3", 200)
			require.NotEmpty(t, obj(accepted, "result")["term_id"])
			require.Equal(t, "prepare", inboxTestAction(t, f.get("b", "/actions"), "L")["kind"])
		})
	}
}
