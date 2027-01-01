package collaboration

import (
	"bytes"
	"context"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func (f *plansFixture) replica() *workFixture {
	f.t.Helper()
	p := plansDB(f.t)
	client := &workFixture{t: f.t, p: p, api: echo.New(), cfg: f.cfg, users: map[string]string{"a": f.owner, "b": f.other, "c": f.third}, tokens: map[string]string{}}
	for n, uid := range client.users {
		var v int64
		require.NoError(f.t, p.QueryRow(f.ctx, "select token_version from users where id=$1", uid).Scan(&v))
		token, err := auth.GenerateTokenWithVersion(uid, f.cfg.JWTSecret, time.Hour, v)
		require.NoError(f.t, err)
		client.tokens[n] = token
	}
	NewHandler(p, f.cfg, f.runtime).Register(client.api.Group("/api/v1"), auth.JWTMiddlewareWithUserStatus(f.cfg.JWTSecret, auth.NewDBUserStatusChecker(p)))
	return client
}

func TestPlansHTTPIsolationAndTicketReplay(t *testing.T) {
	f := plansSetup(t)
	a, b := f.replica(), f.replica()
	input := f.draft("only the owner")
	ticket, _ := a.ticket("a", "plan.create", M{}, "", input)
	first := a.send("a", "POST", "/plans", input, str(ticket, "key"), "", 201)
	again := b.send("a", "POST", "/plans", input, str(ticket, "key"), "", 200)
	require.Equal(t, first["result"], again["result"])
	require.Equal(t, true, again["replayed"])
	pid := str(obj(first, "result"), "plan_id")
	path := "/plans/" + pid
	require.NotEmpty(t, pid)
	for _, endpoint := range []string{"", "/periods", "/bindings", "/events"} {
		a.send("b", "GET", path+endpoint, nil, "", "", 404)
	}
	require.Empty(t, list(b.get("b", "/plans?view=mine"), "items"))
	require.Equal(t, input["name"], b.get("a", path)["name"])
	periods := list(a.get("a", path+"/periods"), "items")
	require.NotEmpty(t, periods)
	current := periods[0].(M)
	key := str(current, "period_key")
	manual := M{"manual_id": uuid.NewString(), "seen_count": 0, "reason": "Confirm again"}
	target := M{"plan_id": pid, "period_key": key}
	dot, _ := a.ticket("a", "plan.manual", target, str(current, "revision"), manual)
	route := path + "/periods/" + key + "/manual"
	response := b.send("a", "POST", route, manual, str(dot, "key"), str(current, "revision"), 201)
	require.Equal(t, manual["manual_id"], obj(response, "result")["manual_id"])
	response = a.send("a", "POST", route, manual, str(dot, "key"), str(current, "revision"), 200)
	require.Equal(t, true, response["replayed"])
	require.Equal(t, "1", f.value("select count(*)::text from work_items where owner_id=$1", f.owner))
	row := list(b.get("a", path+"/periods"), "items")[0].(M)
	itemID := str(list(row, "manuals")[0].(M), "item_id")
	require.NotEmpty(t, itemID)
	require.Equal(t, "draft", a.get("a", "/items/"+itemID)["state"])
	b.send("b", "GET", "/items/"+itemID, nil, "", "", 404)
	a.act("a", "item.cancel", "/items/"+itemID+"/cancel", M{"item_id": itemID}, "J1", M{"owner_term": f.value("select id::text from work_terms where item_id=$1 and slot='O'", itemID), "reason_code": "abandon"}, 200)
	updated := list(b.get("a", path+"/periods"), "items")[0].(M)
	require.Nil(t, list(updated, "manuals")[0].(M)["item_id"])
	require.Equal(t, float64(1), updated["manual_count"])
	data := M{"name": "changed", "rule": obj(input, "rule")}
	edit, _ := b.ticket("a", "plan.edit", M{"plan_id": pid}, "A1", data)
	a.send("a", "PATCH", path, data, str(edit, "key"), "A1", 200)
	b.act("a", "plan.disable", path+"/disable", M{"plan_id": pid}, "A2", M{}, 200)
	b.act("a", "plan.delete", path+"/delete", M{"plan_id": pid}, "A3", M{}, 200)
	a.send("a", "GET", path, nil, "", "", 404)
	require.Empty(t, list(a.get("a", "/plans"), "items"))
	require.NotContains(t, fmt.Sprint(a.get("a", "/operations?recent=1")), "only the owner")
}

func TestPlansHTTPReplacementRemainsReadOnlyWithPeriodHistory(t *testing.T) {
	f := plansSetup(t)
	a, b := f.replica(), f.replica()
	pid := f.create(f.draft("Original"))
	f.process(f.schedule(pid))
	path := "/plans/" + pid
	target := M{"plan_id": pid}
	find := func(owner *workFixture, id string) M {
		t.Helper()
		for _, raw := range list(owner.get("a", "/plans?view=mine"), "items") {
			row := raw.(M)
			if str(row, "plan_id") == id {
				require.Equal(t, owner.get("a", "/plans/"+id), row)
				return row
			}
		}
		t.Fatalf("missing plan %s", id)
		return nil
	}
	current := find(a, pid)
	require.Equal(t, false, current["replaced"])
	require.Contains(t, current, "successor_id")
	require.Nil(t, current["successor_id"])
	item := str(list(b.get("a", path+"/periods"), "items")[0].(M), "item_id")
	require.NotEmpty(t, item)
	pause := a.act("a", "plan.disable", path+"/disable", target, "A1", M{}, 200)
	paused := find(b, pid)
	require.Equal(t, false, paused["enabled"])
	require.Equal(t, false, paused["replaced"])
	resumed := b.act("a", "plan.enable", path+"/enable", target, str(pause, "revision"), M{}, 200)
	source := f.sender()
	bound := b.act("a", "plan.bind", path+"/bindings", target, str(resumed, "revision"),
		M{"connection_id": source.connection, "object_ref": "repo55"}, 201)
	replacement := f.draft("Weekly")
	replacement["calendar"] = "week"
	receipt := a.act("a", "plan.replace", path+"/replace", target, str(bound, "revision"), replacement, 201)
	nextID := str(receipt, "successor_id")
	require.NotEmpty(t, nextID)
	next := find(b, nextID)
	require.True(t, next["enabled"].(bool))
	require.Equal(t, false, next["replaced"])
	require.Nil(t, next["successor_id"])
	require.Empty(t, list(b.get("a", "/plans/"+nextID+"/bindings"), "items"))
	verifyHistory := func(successor any) {
		t.Helper()
		row := find(b, pid)
		require.Equal(t, true, row["replaced"])
		require.Equal(t, false, row["enabled"])
		require.Nil(t, row["next_at"])
		require.Contains(t, row, "successor_id")
		require.Equal(t, successor, row["successor_id"])
		require.Empty(t, list(b.get("a", path+"/bindings"), "items"))
		first := list(b.get("a", path+"/periods"), "items")[0].(M)
		require.Equal(t, item, first["item_id"])
		require.Equal(t, float64(0), first["manual_remaining"])
		later := f.list(f.owner, target, func(c *command) (M, error) {
			c.now = c.now.AddDate(0, 0, 24)
			c.query.Set("limit", "100")
			return planPeriods(c)
		})
		require.Len(t, later, 1)
		require.Equal(t, f.key, later[0]["period_key"])
		require.Equal(t, item, later[0]["item_id"])
		b.act("a", "plan.enable", path+"/enable", target, str(row, "revision"), M{}, 409)
		b.send("b", "GET", path, nil, "", "", 404)
	}
	verifyHistory(nextID)
	a.act("a", "plan.delete", "/plans/"+nextID+"/delete", M{"plan_id": nextID}, str(next, "revision"), M{}, 200)
	verifyHistory(nil)
	b.send("a", "GET", "/plans/"+nextID, nil, "", "", 404)
	a.act("a", "plan.delete", path+"/delete", target, str(receipt, "revision"), M{}, 200)
	require.Empty(t, list(b.get("a", "/plans?view=mine"), "items"))
	require.Equal(t, "draft", b.get("a", "/items/"+item)["state"])
}

func TestPlansHTTPConnectionChoicesExcludeAllBindingsBeforePaging(t *testing.T) {
	f := plansSetup(t)
	client := f.replica()
	pid := f.create(f.draft("Bound"))
	other := f.create(f.draft("Unbound"))
	source := f.sender(pid)
	f.exec(`INSERT INTO work_plan_objects(connection_id,object_ref,label)
		SELECT $1,'repo'||n,'Object '||n FROM generate_series(1,22) n`, source.connection)
	f.exec(`INSERT INTO work_plan_bindings(plan_id,connection_id,object_ref)
		SELECT $1,$2,'repo'||n FROM generate_series(1,20) n`, pid, source.connection)
	require.NotEmpty(t, client.get("a", "/plans/"+pid+"/bindings")["next_cursor"])
	require.Len(t, list(client.get("a", "/plan-connections?limit=100"), "items"), 23)
	path := "/plan-connections?plan_id=" + pid
	first := client.get("a", path+"&limit=1")
	require.Len(t, list(first, "items"), 1)
	require.Equal(t, "repo21", list(first, "items")[0].(M)["object_ref"])
	cursor := str(first, "next_cursor")
	require.NotEmpty(t, cursor)
	last := client.get("a", path+"&limit=1&cursor="+cursor)
	require.Len(t, list(last, "items"), 1)
	require.Equal(t, "repo22", list(last, "items")[0].(M)["object_ref"])
	require.Nil(t, last["next_cursor"])
	otherPath := "/plan-connections?plan_id=" + other
	client.send("a", "GET", otherPath+"&limit=1&cursor="+cursor, nil, "", "", 404)
	require.Len(t, list(client.get("a", otherPath+"&limit=100"), "items"), 23)
	client.send("b", "GET", path, nil, "", "", 404)
	client.send("a", "GET", "/plan-connections?plan_id=", nil, "", "", 422)
	agent := f.create(f.personal(f.agent(f.owner, "private")))
	client.send("a", "GET", "/plan-connections?plan_id="+agent, nil, "", "", 404)
	next := f.draft("New")
	next["calendar"] = "week"
	receipt := client.act("a", "plan.replace", "/plans/"+pid+"/replace", M{"plan_id": pid}, "A2", next, 201)
	client.send("a", "GET", path, nil, "", "", 404)
	require.Len(t, list(client.get("a", "/plan-connections?plan_id="+str(receipt, "successor_id")+"&limit=100"), "items"), 23)
}

func TestPlansHTTPRosterTransferAndModes(t *testing.T) {
	f := plansSetup(t)
	a, b := f.replica(), f.replica()
	r := a.act("a", "roster.create", "/rosters", M{}, "", M{"name": "Roster"}, 201)
	rid := str(r, "roster_id")
	path := "/rosters/" + rid
	account := f.value("select applicant_ref from work_accounts where user_id=$1", f.other)
	target := M{"roster_id": rid}
	invite := a.act("a", "roster.invite", path+"/invitations", target, "R1", M{"account_ref": account}, 201)
	member := str(invite, "membership_id")
	require.NotEmpty(t, member)
	m := path + "/members/" + member
	mt := M{"roster_id": rid, "membership_id": member}
	b.send("b", "GET", path+"/members", nil, "", "", 404)
	b.act("b", "roster.accept", m+"/accept", mt, "R2", M{}, 200)
	require.Len(t, list(a.get("b", path+"/members"), "items"), 2)
	a.act("a", "roster.transfer", m+"/transfer", mt, "R3", M{}, 200)
	require.Equal(t, "insufficient", b.get("b", path+"/stats")["status"])
	b.send("a", "GET", path+"/stats", nil, "", "", 404)
	b.send("c", "GET", path+"/members", nil, "", "", 404)
	require.Empty(t, list(b.get("c", "/my/transition"), "items"))
	original := str(r, "membership_id")
	f.cfg.WorkExtensions = "plans:finishing,rosters:finishing"
	require.NoError(t, ChangeMode(f.ctx, f.db, f.cfg))
	available := fmt.Sprint(a.get("a", "/capabilities")["allowed_actions"])
	require.False(t, strings.Contains(available, "plan.create") || strings.Contains(available, "roster.invite"))
	b.act("a", "roster.leave", path+"/members/"+original+"/leave", M{"roster_id": rid, "membership_id": original}, "R4", M{}, 200)
	require.Empty(t, list(a.get("a", "/rosters?view=mine"), "items"))
	require.NotEmpty(t, list(a.get("a", "/my/transition"), "items"))
	b.send("a", "GET", path+"/members", nil, "", "", 404)
	a.act("b", "roster.close", path+"/close", target, "R5", M{}, 200)
}

func TestPlansHTTPSourceReadRevocationAndReceipts(t *testing.T) {
	f := plansSetup(t)
	client := f.replica()
	s := f.sender()
	pid := f.create(f.draft("scheduled"))
	other := f.create(f.draft("other"))
	page := client.get("a", "/plans?view=mine&limit=1")
	plans := list(page, "items")
	require.Len(t, plans, 1)
	cursor := str(page, "next_cursor")
	require.NotEmpty(t, cursor)
	rest := list(client.get("a", "/plans?view=mine&limit=1&cursor="+cursor), "items")
	require.Len(t, rest, 1)
	require.ElementsMatch(t, []string{pid, other}, []string{str(plans[0].(M), "plan_id"), str(rest[0].(M), "plan_id")})
	client.send("b", "GET", "/plans?view=mine&limit=1&cursor="+cursor, nil, "", "", 404)
	connections := list(client.get("a", "/plan-connections"), "items")
	require.Len(t, connections, 1)
	require.True(t, exact(connections[0].(M), "connection_id", "object_ref", "label"))
	require.Empty(t, list(client.get("b", "/plan-connections"), "items"))
	path := "/plans/" + pid
	in := M{"connection_id": s.connection, "object_ref": "repo55"}
	target := M{"plan_id": pid}
	ticket, _ := client.ticket("a", "plan.bind", target, "A1", in)
	response := client.send("a", "POST", path+"/bindings", in, str(ticket, "key"), "A1", 201)
	lookup := "/operations/" + str(ticket, "op_ref")
	require.Equal(t, "committed", client.get("a", lookup)["state"])
	bid := str(obj(response, "result"), "binding_id")
	bindings := list(client.get("a", path+"/bindings"), "items")
	require.Len(t, bindings, 1)
	require.Equal(t, bid, str(bindings[0].(M), "binding_id"))
	require.True(t, exact(bindings[0].(M), "connection_id", "object_ref", "label", "binding_id"))
	evt := s.event(1)
	ref, e := s.send(evt)
	require.NoError(t, e)
	f.process(s.job(pid, ref))
	records := list(client.get("a", path+"/events"), "items")
	require.Len(t, records, 1)
	require.True(t, exact(records[0].(M), "event_ref", "status", "period_key", "received_at"))
	require.Equal(t, "committed", str(records[0].(M), "status"))
	require.NotContains(t, fmt.Sprint(records), evt.DeliveryID)
	require.Empty(t, list(client.get("a", "/plans/"+other+"/events"), "items"))
	f.exec("update work_plan_objects set revoked_at=clock_timestamp() where connection_id=$1", s.connection)
	for _, p := range []string{"/plan-connections", path + "/bindings", path + "/events"} {
		require.Empty(t, list(client.get("a", p), "items"))
	}
	client.send("a", "GET", lookup, nil, "", "", 404)
	client.send("a", "POST", path+"/bindings", in, str(ticket, "key"), "A1", 404)
	_, e = s.send(s.event(2))
	require.Error(t, e)
}

func TestPlansHTTPSourceLookupDeniedToPrivateAgent(t *testing.T) {
	f := plansSetup(t)
	s := f.sender()
	agent := f.agent(f.owner, "private")
	pid := f.create(f.personal(agent))
	_, e := f.run(f.owner, "plan.bind", "A1", M{"plan_id": pid}, M{"connection_id": s.connection, "object_ref": "repo55"}, planWrite)
	require.Error(t, e)
	require.Equal(t, "0", f.value("select count(*)::text from work_plan_bindings where plan_id=$1", pid))
	_, e = s.send(s.event(1))
	require.NoError(t, e)
	require.Equal(t, "0", f.value("select count(*)::text from work_plan_jobs where plan_id=$1", pid))
	require.Equal(t, "0", f.value("select count(*)::text from runs where agent_id=$1", agent))
}

func TestPlansHTTPDirectoryExitDoesNotRevokeSession(t *testing.T) {
	f := plansSetup(t)
	if f.value(`select (to_regclass('public.work_sessions') is not null)::text`) != "true" {
		t.Skip("requires the sessions extension")
	}
	f.cfg.WorkExtensions = "plans:on,rosters:on,sessions:on,flows:on,interactions:on"
	f.exec(`update work_mode set extensions=extensions||'{"sessions":"on","flows":"on","interactions":"on"}' where singleton`)
	a := f.replica()
	agent := f.agent(f.owner, "private")
	saved := a.act("a", "session.create", "/sessions", M{}, "", M{"agent_id": agent, "title": "Do not disclose"}, 201)
	sid := str(saved, "session_id")
	session := "/sessions/" + sid
	invite := a.act("a", "session.invite", session+"/invitations", M{"session_id": sid}, str(saved, "revision"), M{"role": "observer", "share_history": true}, 201)
	member := str(invite, "member_id")
	a.act("b", "session.apply", "/session-invitations/apply", M{}, "", M{"token": invite["fragment"]}, 200)
	application := list(a.get("b", "/session-invitations"), "items")[0].(M)
	a.act("a", "session.confirm", session+"/members/"+member+"/confirm", M{"session_id": sid, "member_id": member}, "G2", M{"applicant_ref": application["applicant_ref"], "check_code": application["check_code"], "share_history": true}, 200)
	rid, _ := f.makeRoster()
	m := f.invite(f.owner, rid, f.other)
	f.roster(f.other, "roster.accept", rid, m)
	g := f.invite(f.owner, rid, f.third)
	f.roster(f.third, "roster.accept", rid, g)
	f.roster(f.owner, "roster.transfer", rid, g)
	f.roster(f.other, "roster.leave", rid, m)
	require.True(t, f.hasTransition(f.other, "roster", "ended"))
	require.True(t, f.hasTransition(f.other, "session_member", "valid"))
	require.True(t, f.hasTransition(f.owner, "session", "valid"))
	require.Equal(t, sid, a.get("b", session)["session_id"])
	a.send("c", "GET", session, nil, "", "", 404)
	foreign := fmt.Sprint(a.get("c", "/my/transition"))
	for _, secret := range []string{sid, member, agent, "Do not disclose", f.owner, f.other, str(application, "check_code")} {
		require.NotContains(t, foreign, secret)
	}
	f.exec("update users set disabled_at=clock_timestamp() where id=$1", f.other)
	require.True(t, f.hasTransition(f.owner, "session_member", "ended"))
	require.True(t, f.hasTransition(f.owner, "session", "valid"))
	require.False(t, f.hasTransition(f.third, "session_member", "ended"))
}

func TestPlansHTTPEventPaginationAfterSourceRevocation(t *testing.T) {
	f := plansSetup(t)
	a := f.replica()
	pid := f.create(f.draft("same period"))
	first, second := f.sender(pid), f.sender()
	f.ok(f.owner, "plan.bind", "A2", M{"plan_id": pid}, M{"connection_id": second.connection, "object_ref": "repo55"}, planWrite)
	older, e := first.send(first.event(1))
	require.NoError(t, e)
	oldJob := first.job(pid, older)
	f.process(oldJob)
	recent, e := second.send(second.event(1))
	require.NoError(t, e)
	newJob := second.job(pid, recent)
	f.process(newJob)
	path := "/plans/" + pid + "/events?limit=1"
	page := a.get("a", path)
	rows := list(page, "items")
	require.Len(t, rows, 1)
	require.Equal(t, newJob, str(rows[0].(M), "event_ref"))
	next := str(page, "next_cursor")
	require.NotEmpty(t, next)
	f.exec("update work_plan_connections set revoked_at=clock_timestamp() where id=$1", second.connection)
	rows = list(a.get("a", path+"&cursor="+next), "items")
	require.Len(t, rows, 1)
	require.Equal(t, oldJob, str(rows[0].(M), "event_ref"))
	require.True(t, exact(rows[0].(M), "event_ref", "status", "period_key", "received_at"))
}

func TestPlansHTTPManualPendingOverdueAndMissedStaySeparate(t *testing.T) {
	f := plansSetup(t)
	a, b := f.replica(), f.replica()
	pid := f.create(f.personal(f.agent(f.owner, "private")))
	base := "/plans/" + pid
	path := base + "/periods"
	mid := uuid.NewString()
	target := M{"plan_id": pid, "period_key": f.key}
	current := list(a.get("a", path), "items")[0].(M)
	a.act("a", "plan.manual", path+"/"+f.key+"/manual", target, str(current, "revision"),
		M{"manual_id": mid, "reason": "private reason", "seen_count": 0}, 201)
	check := func(status string) {
		t.Helper()
		period := list(b.get("a", path), "items")[0].(M)
		require.Equal(t, "open", period["status"])
		require.Equal(t, float64(1), period["manual_count"])
		history := list(period, "manuals")
		require.Len(t, history, 1)
		entry := history[0].(M)
		require.Equal(t, status, entry["status"])
		require.Equal(t, float64(1), entry["rule_version"])
		require.Equal(t, mid, entry["manual_id"])
		require.Nil(t, entry["run_id"])
		require.True(t, exact(entry, "manual_id", "status", "rule_version", "created_at", "run_id", "item_id"))
		b.send("b", "GET", path, nil, "", "", 404)
	}
	check("pending")
	f.exec("update work_plan_occurrences set launch_deadline=clock_timestamp() where plan_id=$1 and manual_id=$2", pid, mid)
	check("needs_check")
	a.act("a", "plan.disable", base+"/disable", M{"plan_id": pid}, "A1", M{}, 200)
	check("missed")
}

func TestPlansHTTPPersonalManualAndNormalRemainSeparate(t *testing.T) {
	f := plansSetup(t)
	a, b := f.replica(), f.replica()
	agent := f.agent(f.owner, "private")
	pid := f.create(f.personal(agent))
	base := "/plans/" + pid + "/periods"
	current := list(a.get("a", base), "items")[0].(M)
	body := M{"manual_id": uuid.NewString(), "reason": "explicit repeat", "seen_count": 0}
	target := M{"plan_id": pid, "period_key": f.key}
	ver := str(current, "revision")
	ticket, _ := a.ticket("a", "plan.manual", target, ver, body)
	key := str(ticket, "key")
	route := base + "/" + f.key + "/manual"
	saved := a.send("a", "POST", route, body, key, ver, 201)
	require.Equal(t, obj(saved, "result"), obj(b.send("a", "POST", route, body, key, ver, 200), "result"))
	h := NewHandler(f.db, f.cfg, f.runtime)
	for range 3 {
		require.NoError(t, h.Tick(f.ctx))
	}
	period := list(b.get("a", base), "items")[0].(M)
	require.Equal(t, "timer", period["source"])
	require.Equal(t, "created", period["status"])
	require.Equal(t, float64(1), period["manual_count"])
	manual := list(period, "manuals")[0].(M)
	require.Equal(t, body["manual_id"], manual["manual_id"])
	require.Equal(t, "created", manual["status"])
	require.Equal(t, float64(1), manual["rule_version"])
	require.NotEmpty(t, manual["run_id"])
	require.NotEqual(t, manual["run_id"], period["run_id"])
	require.Equal(t, "2", f.value("select count(*)::text from runs where agent_id=$1 and user_id=$2", agent, f.owner))
	require.Equal(t, "0", f.value("select count(*)::text from work_items where owner_id=$1", f.owner))
	require.Equal(t, "0", f.value("select count(*)::text from work_run_origins where user_id=$1", f.owner))
	require.Equal(t, true, b.send("a", "POST", route, body, key, ver, 200)["replayed"])
	b.send("b", "GET", base, nil, "", "", 404)
}

func TestPlansHTTPRosterReceiptBoundToContinuousTerm(t *testing.T) {
	f := plansSetup(t)
	a := f.replica()
	rid, manager := f.makeRoster()
	first := f.invite(f.owner, rid, f.other)
	second := f.invite(f.owner, rid, f.third)
	f.roster(f.other, "roster.accept", rid, first)
	f.roster(f.third, "roster.accept", rid, second)
	exited := f.roster(f.other, "roster.leave", rid, first)
	ref := str(exited, "event_ref")
	path := "/rosters/" + rid + "/events/" + ref
	for _, actor := range []string{"a", "b"} {
		row := a.get(actor, path)
		require.True(t, exact(row, "event_ref", "status", "kind", "at"))
		require.Equal(t, "leave", row["kind"])
		require.Equal(t, "ended", row["status"])
		require.Equal(t, ref, row["event_ref"])
	}
	a.send("a", "GET", path+"?member_id="+first, nil, "", "", 422)
	a.send("c", "GET", path, nil, "", "", 404)
	a.send("b", "GET", "/rosters/"+uuid.NewString()+"/events/"+ref, nil, "", "", 404)
	f.roster(f.owner, "roster.transfer", rid, second)
	a.send("c", "GET", path, nil, "", "", 404)
	a.send("a", "GET", path, nil, "", "", 404)
	require.Equal(t, "ended", a.get("b", path)["status"])
	next := f.roster(f.owner, "roster.leave", rid, manager)
	current := "/rosters/" + rid + "/events/" + str(next, "event_ref")
	require.Equal(t, "ended", a.get("c", current)["status"])
	a.send("b", "GET", current, nil, "", "", 404)
	f.exec("update users set disabled_at=clock_timestamp() where id=$1", f.other)
	f.exec("update users set disabled_at=null where id=$1", f.other)
	relogged := f.replica()
	relogged.send("b", "GET", path, nil, "", "", 404)
}

func TestPlansHTTPRosterReceiptsAcrossManagementTerms(t *testing.T) {
	f := plansSetup(t)
	a, b := f.replica(), f.replica()
	rid, creator := f.makeRoster()
	base := "/rosters/" + rid
	type receipt struct {
		ticket, input, result M
		path, rev             string
	}
	submit := func(kind, member string, input M, code int) receipt {
		t.Helper()
		target, path := M{"roster_id": rid}, base+"/invitations"
		if member != "" {
			target["membership_id"] = member
			path = base + "/members/" + member + "/" + kind
		}
		rev := f.rv(rid)
		ticket, _ := a.ticket("a", "roster."+kind, target, rev, input)
		saved := a.send("a", "POST", path, input, str(ticket, "key"), rev, code)
		return receipt{ticket: ticket, input: input, result: obj(saved, "result"), path: path, rev: rev}
	}
	verify := func(r receipt, allowed bool) {
		t.Helper()
		lookup := "/operations/" + str(r.ticket, "op_ref")
		recent := list(b.get("a", "/operations?op_ref="+str(r.ticket, "op_ref")), "items")
		if allowed {
			require.Len(t, recent, 1)
			require.Equal(t, r.result, obj(recent[0].(M), "result"))
			require.Equal(t, r.result, obj(b.get("a", lookup), "result"))
			replay := b.send("a", "POST", r.path, r.input, str(r.ticket, "key"), r.rev, 200)
			require.Equal(t, true, replay["replayed"])
			require.Equal(t, r.result, obj(replay, "result"))
			return
		}
		require.Empty(t, recent)
		b.send("a", "GET", lookup, nil, "", "", 404)
		b.send("a", "POST", r.path, r.input, str(r.ticket, "key"), r.rev, 404)
	}
	ref := f.value("select applicant_ref from work_accounts where user_id=$1", f.other)
	invite := submit("invite", "", M{"account_ref": ref}, 201)
	next := str(invite.result, "membership_id")
	f.roster(f.other, "roster.accept", rid, next)
	other := f.invite(f.owner, rid, f.third)
	removed := submit("remove", other, M{}, 200)
	path := base + "/events/" + str(removed.result, "event_ref")
	verify(invite, true)
	verify(removed, true)
	require.Equal(t, "ended", a.get("a", path)["status"])
	transferred := submit("transfer", next, M{}, 200)
	verify(transferred, true)
	verify(invite, false)
	verify(removed, false)
	for _, actor := range []string{"a", "b"} {
		b.send(actor, "GET", path, nil, "", "", 404)
	}
	require.Equal(t, "ended", b.get("c", path)["status"])
	f.roster(f.other, "roster.transfer", rid, creator)
	for _, old := range []receipt{invite, removed, transferred} {
		verify(old, false)
	}
	a.send("a", "GET", path, nil, "", "", 404)
	newMember := f.invite(f.owner, rid, f.third)
	fresh := submit("remove", newMember, M{}, 200)
	verify(fresh, true)
	second := submit("transfer", next, M{}, 200)
	verify(second, true)
	verify(transferred, false)
	left := submit("leave", creator, M{}, 200)
	rejoined := f.invite(f.other, rid, f.owner)
	f.roster(f.owner, "roster.accept", rid, rejoined)
	verify(left, true)
	verify(second, false)
	verify(fresh, false)
	require.Equal(t, "2", f.value("select count(*)::text from work_roster_events where roster_id=$1 and kind='remove'", rid))
}

func TestPlansHTTPTransitionRespectsOriginGates(t *testing.T) {
	f := plansSetup(t)
	var source, joint bool
	require.NoError(t, f.db.QueryRow(f.ctx, "select sources_enabled,p1_sources_enabled from work_mode where singleton").Scan(&source, &joint))
	f.exec("update work_mode set sources_enabled=true,p1_sources_enabled=true where singleton")
	t.Cleanup(func() {
		_, e := f.db.Exec(context.Background(), "update work_mode set sources_enabled=$1,p1_sources_enabled=$2 where singleton", source, joint)
		require.NoError(t, e)
	})
	f.cfg.WorkSourcesEnabled, f.cfg.WorkP1SourcesEnabled, f.cfg.AgentSharingMode = true, true, "on"
	a := f.replica()
	a.api.POST("/api/v1/runs", runtime.NewHandler(f.runtime, f.cfg).PostRunAsync, auth.JWTMiddlewareWithUserStatus(f.cfg.JWTSecret, auth.NewDBUserStatusChecker(a.p)))
	ordinary, shared := f.agent(f.owner, "private"), f.agent(f.other, "private")
	f.exec("insert into agent_owner_settings(agent_id,invitations_enabled,risks_confirmed_by,risks_confirmed_at) values ($1,true,$2,clock_timestamp())", shared, f.other)
	f.exec(`insert into collaboration_grants(resource_id,owner_id,grantee_id,role,status,short_code,applied_at,decided_at,decided_by)
		values($1,$2,$3,'caller','active','123456',clock_timestamp(),clock_timestamp(),$2)`, shared, f.other, f.owner)
	origin := func(agent string) string {
		t.Helper()
		req := httptest.NewRequest("POST", "/api/v1/runs", bytes.NewReader(canonical(M{"agent_id": agent, "input": M{"text": "sealed"}})))
		req.Header.Set("Authorization", "Bearer "+a.tokens["a"])
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", uuid.NewString())
		rec := httptest.NewRecorder()
		a.api.ServeHTTP(rec, req)
		require.Contains(t, []int{200, 201, 202}, rec.Code, rec.Body.String())
		return f.value("select source_id::text from work_run_origins where user_id=$1 and agent_id=$2", f.owner, agent)
	}
	personal, delegated := origin(ordinary), origin(shared)
	check := func(actor string, want ...string) {
		t.Helper()
		var got []string
		for _, raw := range list(a.get(actor, "/my/transition"), "items") {
			row := raw.(M)
			require.True(t, exact(row, "category", "status", "reference", "at", "responsible"))
			if row["category"] == "source" {
				got = append(got, str(row, "reference"))
			}
		}
		require.ElementsMatch(t, want, got)
	}
	check("a", personal, delegated)
	check("b")
	f.cfg.WorkP1SourcesEnabled = false
	check("a", personal)
	f.cfg.WorkP1SourcesEnabled = true
	f.cfg.AgentSharingMode = "off"
	check("a", personal)
	f.cfg.AgentSharingMode = "on"
	f.cfg.WorkSourcesEnabled = false
	check("a")
	f.cfg.WorkSourcesEnabled = true
	f.exec("update collaboration_grants set status='revoked',version=version+1,revoked_at=clock_timestamp(),revoked_by=owner_id where resource_id=$1", shared)
	check("a", personal)
	f.exec("update work_mode set mode='drain' where singleton")
	check("a")
}

func TestPlansHTTPRejectsMachineLocalZones(t *testing.T) {
	f := plansSetup(t)
	a := f.replica()
	win := str(a.get("a", "/capabilities"), "intent_window")
	for _, zone := range []string{"Local", "localtime", "/etc/localtime", "../localtime", "posix/UTC", "right/UTC"} {
		bad := f.draft("not portable")
		bad["zone"] = zone
		body := M{"intent_id": win + "." + uuid.NewString(), "schema": 1, "kind": "plan.create", "target": M{}, "condition": nil, "input": bad}
		a.send("a", "POST", "/operations", body, "", "", 422)
	}
	require.Equal(t, "0", f.value("select count(*)::text from work_plans where owner_id=$1", f.owner))
	good := f.draft("civil")
	good["zone"] = "Etc/UTC"
	a.act("a", "plan.create", "/plans", M{}, "", good, 201)
}
