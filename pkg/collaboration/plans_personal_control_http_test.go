package collaboration

import (
	"fmt"
	"net/url"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestPlansHTTPPersonalControlAfterPilotExit(t *testing.T) {
	f := plansSetup(t)
	a, b := f.replica(), f.replica()
	agent := f.agent(f.owner, "private")
	pid := f.create(f.personal(agent))
	draft := f.create(f.draft("draft only"))
	target := M{"plan_id": pid}
	root := "/plans/" + pid
	old, _ := a.ticket("a", "plan.disable", target, "A1", M{})
	f.exec("UPDATE work_accounts SET pilot=false,eligible=false WHERE user_id IN ($1,$2)", f.owner, f.other)
	caps := a.get("a", "/personal-plans/capabilities")
	require.Equal(t, []any{"plans"}, list(caps, "features"))
	require.ElementsMatch(t, []any{"plan.disable", "plan.delete"}, list(caps, "allowed_actions"))
	b.send("a", "POST", root+"/disable", M{}, str(old, "key"), "A1", 404)
	for _, p := range []string{"/capabilities", "/items", "/plans", "/my/transition", "/rosters", root, "/plans/" + draft + "/periods", "/operations/" + str(old, "op_ref")} {
		b.send("a", "GET", p, nil, "", "", 404)
	}
	for _, p := range []string{"/personal-plans", "/personal-plans/capabilities", root + "/periods"} {
		b.send("b", "GET", p, nil, "", "", 404)
	}
	require.Empty(t, list(a.get("a", "/access/terms"), "items"))
	rows := list(b.get("a", "/personal-plans"), "items")
	require.Len(t, rows, 1)
	info := rows[0].(M)
	require.True(t, exact(info, "plan_id", "name", "zone", "enabled", "revision", "next_at", "replaced"))
	require.Equal(t, f.personal(agent)["zone"], info["zone"])
	require.Equal(t, pid, info["plan_id"])
	require.Equal(t, true, info["enabled"])
	require.NotContains(t, fmt.Sprint(rows), agent)
	periods := list(b.get("a", root+"/periods"), "items")
	require.NotEmpty(t, periods)
	for _, row := range periods {
		require.Equal(t, float64(0), row.(M)["manual_remaining"])
	}
	issue := func(kind, id, revision string) M {
		return M{"schema": 1, "intent_id": str(caps, "intent_window") + "." + uuid.NewString(), "kind": kind, "target": M{"plan_id": id}, "condition": revision, "input": M{}}
	}
	for _, kind := range []string{"plan.create", "plan.enable", "plan.manual", "plan.bind", "plan.replace", "plan.edit", "roster.create", "item.create", "access.end"} {
		a.send("a", "POST", "/operations", issue(kind, pid, "A1"), "", "", 404)
	}
	a.send("a", "POST", "/operations", issue("plan.delete", draft, "A1"), "", "", 404)
	a.send("a", "POST", "/access/operations", issue("plan.disable", pid, "A1"), "", "", 404)
	intent := issue("plan.disable", pid, "A1")
	ticket := a.send("a", "POST", "/operations", intent, "", "", 201)
	ref := "/operations/" + str(ticket, "op_ref")
	require.Equal(t, "open", b.get("a", ref)["state"])
	require.Len(t, list(b.get("a", "/operations?recent=1&intent_id="+url.QueryEscape(str(intent, "intent_id"))), "items"), 1)
	b.send("b", "GET", "/operations?recent=1&intent_id="+url.QueryEscape(str(intent, "intent_id")), nil, "", "", 404)
	b.send("b", "GET", "/operations?recent=1&op_ref="+str(ticket, "op_ref"), nil, "", "", 404)
	b.send("b", "GET", ref, nil, "", "", 404)
	b.send("a", "POST", root+"/disable", M{}, str(ticket, "key"), "A2", 409)
	result := b.send("a", "POST", root+"/disable", M{}, str(ticket, "key"), "A1", 200)
	require.Equal(t, false, obj(result, "result")["enabled"])
	require.Equal(t, true, a.send("a", "POST", root+"/disable", M{}, str(ticket, "key"), "A1", 200)["replayed"])
	require.Equal(t, "committed", a.get("a", ref)["state"])
	require.Equal(t, "false", f.value("SELECT enabled::text FROM work_plans WHERE id=$1", pid))
	f.cfg.WorkExtensions = "plans:finishing,rosters:on"
	c := f.replica()
	discard := c.send("a", "POST", "/operations", issue("plan.delete", pid, "A2"), "", "", 201)
	closed := b.send("a", "POST", "/operations/"+str(discard, "op_ref")+"/settle", M{}, "", "", 200)
	require.Equal(t, "closed_unused", closed["state"])
	del := c.send("a", "POST", "/operations", issue("plan.delete", pid, "A2"), "", "", 201)
	result = c.send("a", "POST", root+"/delete", M{}, str(del, "key"), "A2", 200)
	require.Equal(t, "deleted", obj(result, "result")["outcome"])
	require.Equal(t, "committed", b.get("a", "/operations/"+str(del, "op_ref"))["state"])
	require.Empty(t, list(c.get("a", "/personal-plans"), "items"))
	require.Equal(t, "1", f.value("SELECT count(*)::text FROM work_plans WHERE id=$1 AND deleted_at IS NULL", draft))
	f.cfg.WorkExtensions = "plans:disabled,rosters:on"
	f.replica().send("a", "GET", "/personal-plans/capabilities", nil, "", "", 404)
	f.exec("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", f.owner)
	f.exec("UPDATE users SET disabled_at=NULL WHERE id=$1", f.owner)
	f.cfg.WorkExtensions = "plans:on,rosters:on"
	newUser := f.replica()
	newUser.send("a", "GET", "/operations/"+str(del, "op_ref"), nil, "", "", 404)
	newUser.send("a", "GET", "/operations?recent=1&op_ref="+str(del, "op_ref"), nil, "", "", 404)
	newUser.send("a", "GET", "/personal-plans", nil, "", "", 404)
	newUser.send("a", "GET", "/plans", nil, "", "", 404)
	f.exec("UPDATE work_accounts SET pilot=true,eligible=true WHERE user_id=$1", f.owner)
	require.Empty(t, list(newUser.get("a", "/plans"), "items"))
}

func TestPlansHTTPExitReceiptByReference(t *testing.T) {
	f := plansSetup(t)
	a, b := f.replica(), f.replica()
	rid, _ := f.makeRoster()
	first := f.invite(f.owner, rid, f.other)
	second := f.invite(f.owner, rid, f.third)
	f.roster(f.other, "roster.accept", rid, first)
	f.roster(f.third, "roster.accept", rid, second)
	ref := str(f.roster(f.other, "roster.leave", rid, first), "event_ref")
	path := "/roster-events/" + ref
	for _, actor := range []string{"a", "b"} {
		row := a.get(actor, path)
		require.True(t, exact(row, "event_ref", "status", "kind", "at"))
		require.Equal(t, ref, row["event_ref"])
		require.Equal(t, "leave", row["kind"])
		require.Equal(t, "ended", row["status"])
		require.Equal(t, row, b.get(actor, "/rosters/"+rid+"/events/"+ref))
	}
	require.Contains(t, fmt.Sprint(a.get("b", "/my/transition")), ref)
	b.send("a", "GET", path+"?member_id="+first, nil, "", "", 422)
	b.send("a", "GET", "/roster-events/"+uuid.NewString(), nil, "", "", 404)
	b.send("c", "GET", path, nil, "", "", 404)
	f.roster(f.owner, "roster.transfer", rid, second)
	for _, actor := range []string{"a", "c"} {
		b.send(actor, "GET", path, nil, "", "", 404)
	}
	require.Equal(t, "ended", a.get("b", path)["status"])
}
