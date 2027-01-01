package collaboration

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func (f *plansFixture) advanceOccurrence(pid string) string {
	f.t.Helper()
	key, e := time.Parse(time.DateOnly, f.key)
	require.NoError(f.t, e)
	previous := key.AddDate(0, 0, -1).Format(time.DateOnly)
	f.exec("insert into work_plan_periods(plan_id,period_key,starts_at,ends_at) select plan_id,$2,starts_at-interval '24 hours',ends_at-interval '24 hours' from work_plan_periods where plan_id=$1 and period_key=$3", pid, previous, f.key)
	f.exec("update work_plan_occurrences set period_key=$2 where plan_id=$1 and period_key=$3", pid, previous, f.key)
	f.exec("update work_plan_jobs set planned_at=planned_at-interval '24 hours',period_key=$2 where plan_id=$1 and source='timer'", pid, previous)
	f.exec("update work_plans set next_at=$2,next_key=$3 where id=$1", pid, f.when, f.key)
	f.ok("", "", "", nil, nil, func(c *command) (M, error) { return nil, planSchedule(c, pid) })
	return f.value("select id::text from work_plan_jobs where plan_id=$1 and processed_at is null", pid)
}

func TestPlansUnknownResultBlocksNextNormalPeriod(t *testing.T) {
	f := plansSetup(t)
	endpoint := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }))
	t.Cleanup(endpoint.Close)
	agent := f.agent(f.owner, "private")
	f.exec("update agents set connection_mode='direct_http',endpoint_url=$2 where id=$1", agent, endpoint.URL)
	pid := f.create(f.personal(agent))
	f.process(f.schedule(pid))
	require.NoError(t, DispatchPlanRuns(f.ctx, f.db, f.runtime))
	var code string
	require.Eventually(t, func() bool {
		e := f.db.QueryRow(f.ctx, "select coalesce(error_code,'') from runs where agent_id=$1 and finished_at is not null", agent).Scan(&code)
		return e == nil
	}, 10*time.Second, 50*time.Millisecond)
	require.Equal(t, "ENDPOINT_RESULT_UNKNOWN", code)
	rid := f.value("SELECT id::text FROM runs WHERE agent_id=$1", agent)
	f.ok("", "", "", nil, nil, func(c *command) (M, error) { return nil, planCleanup(c) })
	p := f.period(pid)
	require.Equal(t, "needs_check", p["status"])
	require.Equal(t, rid, p["run_id"])
	require.True(t, f.hasTransition(f.owner, "period", "needs_check"))
	f.process(f.advanceOccurrence(pid))
	require.Equal(t, "skipped_overlap", f.period(pid)["status"])
	require.Equal(t, "1", f.value("select count(*)::text from runs where agent_id=$1", agent))
	require.Equal(t, "1", f.value("select count(*)::text from work_plan_occurrences where run_id=$1 and resolved_at is null", rid))
}

func TestPlansConfirmedStopAllowsNewPeriod(t *testing.T) {
	f := plansSetup(t)
	agent := f.agent(f.owner, "private")
	pid := f.create(f.personal(agent))
	f.process(f.schedule(pid))
	require.NoError(t, DispatchPlanRuns(f.ctx, f.db, f.runtime))
	run := str(f.period(pid), "run_id")
	require.NotEmpty(t, run)
	_, e := f.runtime.CancelRun(f.ctx, uuid.MustParse(f.owner), uuid.MustParse(run))
	require.NoError(t, e)
	require.Equal(t, "stopped", f.value("select state from run_cancellations where run_id=$1", run))
	f.process(f.advanceOccurrence(pid))
	require.Equal(t, "pending", f.value("select status from work_plan_occurrences where plan_id=$1 and period_key=$2", pid, f.key))
	require.NoError(t, DispatchPlanRuns(f.ctx, f.db, f.runtime))
	require.Equal(t, "created", f.period(pid)["status"])
	require.NotEqual(t, run, f.period(pid)["run_id"])
	require.Equal(t, "2", f.value("select count(*)::text from runs where agent_id=$1", agent))
}

func TestPlansFutureSuccessorCannotStartEarly(t *testing.T) {
	f := plansSetup(t)
	old := f.create(f.draft("previous"))
	next := f.draft("successor")
	next["calendar"] = "week"
	obj(next, "rule")["local_time"] = "00:00"
	created := f.ok(f.owner, "plan.replace", "A1", M{"plan_id": old}, next, planWrite)
	pid := str(created, "successor_id")
	target := M{"plan_id": pid}
	var boundary time.Time
	require.NoError(t, f.db.QueryRow(f.ctx, "select active_from from work_plans where id=$1", pid).Scan(&boundary))
	require.True(t, boundary.After(f.when))
	f.ok(f.owner, "plan.edit", "A1", target, M{"name": "before activation", "rule": obj(next, "rule")}, planWrite)
	f.ok(f.owner, "plan.disable", "A2", target, M{}, planWrite)
	f.ok(f.owner, "plan.enable", "A3", target, M{}, planWrite)
	view := f.ok(f.owner, "", "", target, nil, planRead)
	require.True(t, view["effective_from"].(time.Time).Equal(boundary))
	require.True(t, view["next_at"].(*time.Time).Equal(boundary))
	require.Equal(t, "0", f.value("select count(*)::text from work_plan_jobs where plan_id=$1", pid))
	require.Empty(t, f.list(f.owner, target, planPeriods))
	cur, _ := planCalendar{Unit: "week", Zone: f.zone, Day: 1, Clock: "00:00"}.period(f.when)
	_, e := f.run(f.owner, "plan.manual", "K4", M{"plan_id": pid, "period_key": cur.Key}, M{"manual_id": uuid.NewString(), "reason": "too early", "seen_count": json.Number("0")}, planManual)
	require.Error(t, e)
	require.Equal(t, "0", f.value("select count(*)::text from work_items where owner_id=$1", f.owner))
}

func TestPlansHTTPBackgroundVisibleAfterCommit(t *testing.T) {
	f := plansSetup(t)
	first, second := f.replica(), f.replica()
	input := f.draft("issued")
	ticket, _ := first.ticket("a", "plan.create", M{}, "", input)
	lookup := "/operations/" + str(ticket, "op_ref")
	require.Equal(t, "open", second.get("a", lookup)["state"])
	resp := second.send("a", "POST", "/plans", input, str(ticket, "key"), "", 201)
	pid := str(obj(resp, "result"), "plan_id")
	require.Equal(t, "committed", first.get("a", lookup)["state"])
	f.exec("update work_plans set created_at=$2,active_from=$2,next_key=$3,next_at=$4 where id=$1", pid, f.when.Add(-time.Hour), f.key, f.when)
	f.exec("update work_plan_rules set effective_from=$2 where plan_id=$1", pid, f.when.Add(-time.Hour))
	h := NewHandler(f.db, f.cfg, f.runtime)
	require.NoError(t, h.Tick(f.ctx))
	require.NoError(t, h.Tick(f.ctx))
	period := list(second.get("a", "/plans/"+pid+"/periods"), "items")[0].(M)
	require.Equal(t, "created", period["status"])
	require.Equal(t, []any{"timer"}, list(period, "sources"))
	iid := str(period, "item_id")
	require.NotEmpty(t, iid)
	require.Equal(t, "1", f.value("select count(*)::text from work_items where owner_id=$1", f.owner))
	require.Equal(t, "1", f.value("select count(*)::text from work_events where item_id=$1", iid))
	require.Equal(t, "draft", first.get("a", "/items/"+iid)["state"])
	second.send("b", "GET", "/items/"+iid, nil, "", "", 404)
}

func TestPlansUnmappedEventOnlyPromptsAuthorizedHolder(t *testing.T) {
	f := plansSetup(t)
	s := f.sender()
	d := s.event(1)
	receipt, e := s.send(d)
	require.NoError(t, e)
	require.Equal(t, "0", f.value("select count(*)::text from work_plan_jobs where delivery_ref=$1", receipt))
	require.True(t, f.hasTransition(f.owner, "source_event", "needs_check"))
	require.False(t, f.hasTransition(f.other, "source_event", "needs_check"))
	f.exec("update work_plan_objects set revoked_at=clock_timestamp() where connection_id=$1", s.connection)
	require.False(t, f.hasTransition(f.owner, "source_event", "needs_check"))
}
