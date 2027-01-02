package collaboration

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestPlansOldTimerAcrossRuleBoundary(t *testing.T) {
	for _, tc := range []struct {
		name    string
		delta   time.Duration
		winner  string
		version int
	}{
		{"before", -5 * time.Minute, "new", 2},
		{"equal", 0, "new", 2},
		{"after", 5 * time.Minute, "old", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := plansSetup(t)
			loc, e := time.LoadLocation(f.zone)
			require.NoError(t, e)
			later := f.when
			f.when = f.when.Add(-9 * time.Minute)
			f.clock = f.when.In(loc).Format("15:04")
			f.key = f.when.In(loc).Format(time.DateOnly)
			pid := f.create(f.draft("old"))
			oldJob := f.schedule(pid)
			d := f.draft("new")
			obj(d, "rule")["local_time"] = later.In(loc).Format("15:04")
			f.ok(f.owner, "plan.edit", "A1", M{"plan_id": pid}, M{"name": "new", "rule": obj(d, "rule")}, planWrite)
			boundary := f.when.Add(tc.delta)
			f.exec(`update work_plan_rules set effective_from=case when version=2 then $2 else effective_from end,
			 effective_to=case when version=1 then $2 else null end where plan_id=$1`, pid, boundary)
			f.exec("update work_plans set next_at=$2,next_key=$3 where id=$1", pid, later, f.key)
			f.process(oldJob)
			firstCount := "0"
			if tc.version == 1 {
				firstCount = "1"
			}
			require.Equal(t, firstCount, f.value("select count(*)::text from work_plan_occurrences where plan_id=$1", pid))
			f.ok("", "", "", nil, nil, func(c *command) (M, error) { return nil, planSchedule(c, pid) })
			j := f.value("select id::text from work_plan_jobs where plan_id=$1 and rule_version=2", pid)
			f.process(j)
			period := f.period(pid)
			require.Equal(t, float64(tc.version), period["rule_version"])
			require.Equal(t, "created", period["status"])
			require.Equal(t, "timer", period["source"])
			require.Equal(t, tc.winner, f.value("select brief->>'title' from work_items where id=$1", period["item_id"]))
			require.Equal(t, "1", f.value("select count(*)::text from work_items where owner_id=$1", f.owner))
			require.Equal(t, "2", f.value("select count(*)::text from work_plan_jobs where plan_id=$1 and processed_at is not null", pid))
		})
	}
}

func TestPlansLockDelayCannotExtendExternalWindow(t *testing.T) {
	f := plansSetup(t)
	pid := f.create(f.draft("busy"))
	s := f.sender(pid)
	early := f.when.Add(-time.Hour)
	f.exec("update work_plan_connections set created_at=$2 where id=$1", s.connection, early)
	f.exec("update work_plan_objects set approved_at=$2 where connection_id=$1", s.connection, early)
	f.exec("update work_plan_bindings set bound_at=$2 where plan_id=$1", pid, early)
	d := s.event(1)
	occurred := d.OccurredAt.Add(-15*time.Minute + 1600*time.Millisecond)
	d.OccurredAt = &occurred
	ref, e := s.send(d)
	require.NoError(t, e)
	job := s.job(pid, ref)
	tx, e := f.db.Begin(f.ctx)
	require.NoError(t, e)
	defer tx.Rollback(context.Background())
	var server int
	require.NoError(t, tx.QueryRow(f.ctx, "select pg_backend_pid() from work_plans where id=$1 for update", pid).Scan(&server))
	done := make(chan error, 1)
	go func() {
		_, err := f.run("", "", "", nil, nil, func(c *command) (M, error) { return nil, planProcess(c, job) })
		done <- err
	}()
	require.Eventually(t, func() bool {
		var blocked bool
		err := tx.QueryRow(f.ctx, `select exists(select 1 from pg_locks where not granted and $1::int=any(pg_blocking_pids(pid)))`, server).Scan(&blocked)
		return err == nil && blocked
	}, 3*time.Second, 25*time.Millisecond)
	_, e = tx.Exec(f.ctx, `select pg_sleep(greatest(extract(epoch from $1::timestamptz-clock_timestamp()),0)::float8)`, occurred.Add(15*time.Minute))
	require.NoError(t, e)
	require.NoError(t, tx.Commit(f.ctx))
	require.NoError(t, <-done)
	require.Equal(t, "missed", f.value("select reason from work_plan_jobs where id=$1", job))
	require.Equal(t, "0", f.value("select count(*)::text from work_plan_occurrences where plan_id=$1", pid))
	require.Equal(t, "0", f.value("select count(*)::text from work_items where owner_id=$1", f.owner))
	require.Equal(t, "true", f.value("select (high_version is null)::text from work_plan_bindings where plan_id=$1", pid))
}

func TestPlansBudgetPreflightAndRelease(t *testing.T) {
	f := plansSetup(t)
	agent := f.agent(f.owner, "private")
	for _, field := range []string{"file_urls", "upload_image_urls"} {
		d := f.personal(agent)
		obj(obj(obj(d, "rule"), "template"), "input")[field] = []any{"one-use"}
		_, e := f.run(f.owner, "plan.create", "", M{}, d, planWrite)
		require.Error(t, e)
	}
	var plans []string
	for range 10 {
		plans = append(plans, f.create(f.personal(agent)))
	}
	for _, pid := range plans {
		f.process(f.schedule(pid))
	}
	_, e := f.run(f.owner, "plan.create", "", M{}, f.personal(agent), planWrite)
	require.Error(t, e)
	require.Equal(t, 429, knownProblem(e).status)
	pid := plans[0]
	p := f.period(pid)
	require.Zero(t, p["manual_remaining"])
	_, e = f.manual(pid, uuid.NewString(), p, "whole budget already reserved")
	require.Error(t, e)
	f.ok(f.owner, "plan.disable", "A1", M{"plan_id": plans[9]}, M{}, planWrite)
	now := f.period(pid)
	require.NotZero(t, now["manual_remaining"])
	_, e = f.manual(pid, uuid.NewString(), now, "one slot released")
	require.NoError(t, e)
	require.Equal(t, "10", f.value(`select count(*)::text from work_plan_occurrences o join work_plans p on p.id=o.plan_id
		where p.owner_id=$1 and o.status='pending'`, f.owner))
}

func TestPlansTrialExitFreezesOnlyCollaborativeResponsibility(t *testing.T) {
	f := plansSetup(t)
	rid, _ := f.makeRoster()
	work := f.create(f.draft("independent owner"))
	f.process(f.schedule(work))
	iid := str(f.period(work), "item_id")
	agent := f.agent(f.owner, "private")
	personal := f.create(f.personal(agent))
	f.exec("update work_accounts set pilot=false,eligible=false where user_id=$1", f.owner)
	h := NewHandler(f.db, f.cfg, f.runtime)
	require.NoError(t, h.Tick(f.ctx))
	require.Equal(t, "true", f.value("select (frozen_at is not null and closed_at is null)::text from work_items where id=$1", iid))
	require.Equal(t, "false", f.value("select enabled::text from work_plans where id=$1", work))
	require.Equal(t, "true", f.value("select enabled::text from work_plans where id=$1", personal))
	require.Equal(t, "1", f.value("select count(*)::text from runs where agent_id=$1", agent))
	require.Equal(t, "1", f.value("select count(*)::text from work_roster_members where roster_id=$1 and ended_at is null", rid))
	f.exec("update work_accounts set pilot=true,eligible=true where user_id=$1", f.owner)
	require.Len(t, f.list(f.owner, nil, planRosters), 1)
	require.False(t, f.hasTransition(f.owner, "term", "valid"))
	require.True(t, f.hasTransition(f.owner, "plan", "valid"))
	f.exec("update users set disabled_at=clock_timestamp() where id=$1", f.owner)
	f.exec("update users set disabled_at=null where id=$1", f.owner)
	require.NoError(t, h.Tick(f.ctx))
	require.Empty(t, f.list(f.owner, nil, planRosters))
	require.Empty(t, f.list(f.owner, nil, planList))
	require.Equal(t, "false", f.value("select enabled::text from work_plans where id=$1", personal))
}

func TestPlansMonthChurnSuppressesAdjacentCohort(t *testing.T) {
	f := plansSetup(t)
	rid, manager := f.makeRoster()
	start := planReportMonth(f.when)
	from := start.AddDate(0, -3, 0)
	f.exec("update work_rosters set created_at=$2,stats_approved_at=$2 where id=$1", rid, from)
	f.exec("update work_roster_members set invited_at=$2,joined_at=$2 where id=$1", manager, from)
	snapshot := map[string]bool{manager: true}
	for n := 1; n < 10; n++ {
		u, mid, joined := f.user(), uuid.NewString(), from
		if n == 9 {
			joined = start.AddDate(0, -1, 2)
		}
		f.exec("insert into work_roster_members (id,roster_id,user_id,account_generation,role,invited_at,joined_at) values($1,$2,$3,1,'member',$4,$4)", mid, rid, u, joined)
		snapshot[mid] = n < 5
	}
	band, e := f.publishMonth(rid, start, snapshot)
	require.NoError(t, e)
	require.Empty(t, band)
	m := f.ok(f.owner, "", "", M{"roster_id": rid}, nil, planRosterStats)
	require.Equal(t, "insufficient", m["status"])
	require.Nil(t, m["gap_band"])
	require.True(t, exact(m, "month", "status", "gap_band"))
	for key := range snapshot {
		require.NotContains(t, fmt.Sprint(m), key)
	}
}

func TestPlansUnlaunchedIntentDoesNotConsumeLaterTimer(t *testing.T) {
	f := plansSetup(t)
	agent := f.agent(f.owner, "private")
	loc, e := time.LoadLocation(f.zone)
	require.NoError(t, e)
	later := f.when
	f.when = f.when.Add(-9 * time.Minute)
	f.clock = f.when.In(loc).Format("15:04")
	pid := f.create(f.personal(agent))
	first := f.schedule(pid)
	f.process(first)
	f.exec("update work_plan_occurrences set launch_deadline=clock_timestamp()-interval '1 microsecond' where plan_id=$1", pid)
	require.NoError(t, DispatchPlanRuns(f.ctx, f.db, f.runtime))
	require.Equal(t, "0", f.value("select count(*)::text from runs where agent_id=$1", agent))
	require.Equal(t, "missed", f.period(pid)["status"])
	d := f.personal(agent)
	obj(d, "rule")["local_time"] = later.In(loc).Format("15:04")
	obj(obj(obj(d, "rule"), "template"), "input")["message"] = "later"
	f.ok(f.owner, "plan.edit", "A1", M{"plan_id": pid}, M{"name": "retry with new timer", "rule": obj(d, "rule")}, planWrite)
	boundary := f.when.Add(5 * time.Minute)
	f.exec(`update work_plan_rules set effective_from=case when version=2 then $2 else effective_from end,
	 effective_to=case when version=1 then $2 else null end where plan_id=$1`, pid, boundary)
	f.exec("update work_plans set next_at=$2,next_key=$3 where id=$1", pid, later, f.key)
	f.ok("", "", "", nil, nil, func(c *command) (M, error) { return nil, planSchedule(c, pid) })
	second := f.value("select id::text from work_plan_jobs where plan_id=$1 and rule_version=2", pid)
	f.process(second)
	require.NoError(t, DispatchPlanRuns(f.ctx, f.db, f.runtime))
	period := f.period(pid)
	require.Equal(t, "created", period["status"])
	require.Equal(t, float64(2), period["rule_version"])
	require.Equal(t, "later", f.value("select input->>'message' from runs where agent_id=$1", agent))
	require.Equal(t, "ignored", f.value("select status from work_plan_jobs where id=$1", first))
	require.Equal(t, "committed", f.value("select status from work_plan_jobs where id=$1", second))
	require.Equal(t, "1", f.value("select count(*)::text from work_plan_occurrences where plan_id=$1", pid))
}

func TestPlansFutureSourceCannotBeBoundOrUsed(t *testing.T) {
	f := plansSetup(t)
	s := f.sender()
	pid := f.create(f.draft("not authorized yet"))
	f.exec("update work_plan_objects set approved_at=clock_timestamp()+interval '1 hour' where connection_id=$1", s.connection)
	require.Empty(t, f.list(f.owner, nil, planConnections))
	_, e := f.run(f.owner, "plan.bind", "A1", M{"plan_id": pid}, M{"connection_id": s.connection, "object_ref": "repo55"}, planWrite)
	require.Error(t, e)
	_, e = s.send(s.event(1))
	require.Error(t, e)
	require.Equal(t, "0", f.value("select count(*)::text from work_plan_deliveries where connection_id=$1", s.connection))
}

func TestPlansDanglingClaimExpiryAndFingerprintMismatch(t *testing.T) {
	f := plansSetup(t)
	agent := f.agent(f.owner, "private")
	pid := f.create(f.personal(agent))
	f.process(f.schedule(pid))
	f.exec("update work_plan_occurrences set claim_id=$2,next_attempt_at=clock_timestamp()+interval '1 minute' where plan_id=$1", pid, uuid.NewString())
	require.NoError(t, DispatchPlanRuns(f.ctx, f.db, f.runtime))
	require.Equal(t, "0", f.value("select count(*)::text from runs where agent_id=$1", agent))
	f.exec("update work_plan_occurrences set next_attempt_at=clock_timestamp()-interval '1 second' where plan_id=$1", pid)
	require.NoError(t, DispatchPlanRuns(f.ctx, f.db, f.runtime))
	require.Equal(t, "created", f.period(pid)["status"])
	require.Equal(t, "1", f.value("select count(*)::text from runs where agent_id=$1", agent))
	next := f.create(f.personal(agent))
	f.process(f.schedule(next))
	f.exec("update work_plan_occurrences set launch_fingerprint=$2 where plan_id=$1", next, make([]byte, 32))
	require.NoError(t, DispatchPlanRuns(f.ctx, f.db, f.runtime))
	require.Equal(t, "needs_check", f.period(next)["status"])
	require.Nil(t, f.period(next)["run_id"])
	require.Equal(t, "1", f.value("select count(*)::text from runs where agent_id=$1", agent))
}

func TestPlansDraftCreationChargesOnceAndRollsBackOnCapacity(t *testing.T) {
	f := plansSetup(t)
	h := f.replica()
	pid := f.create(f.draft("charge once"))
	s := f.sender(pid)
	ref, err := s.send(s.event(1))
	require.NoError(t, err)
	j := s.job(pid, ref)
	reservation := uuid.NewString()
	f.exec("insert into work_usage(user_id,op_ref,bytes,reserved) values ($1,$2,134217728,false)", f.owner, reservation)
	t.Cleanup(func() {
		_, e := f.db.Exec(context.Background(), "delete from work_usage where op_ref=$1", reservation)
		require.NoError(t, e)
	})
	_, err = f.run("", "", "", nil, nil, func(c *command) (M, error) { return nil, planProcess(c, j) })
	require.Error(t, err)
	require.Equal(t, "capacity_limit", knownProblem(err).reason)
	require.Equal(t, "received", f.value("select status from work_plan_jobs where id=$1", j))
	require.Equal(t, "0", f.value("select count(*)::text from work_items where owner_id=$1", f.owner))
	require.Equal(t, "0", f.value("select count(*)::text from work_plan_occurrences where plan_id=$1", pid))
	require.Equal(t, "0", f.value("select count(high_version)::text from work_plan_bindings where plan_id=$1", pid))
	f.exec("delete from work_usage where op_ref=$1", reservation)
	f.process(j)
	f.process(j)
	f.process(f.schedule(pid))
	p := f.period(pid)
	route := "/plans/" + pid + "/periods/" + f.key + "/manual"
	body := M{"manual_id": uuid.NewString(), "reason": "explicit repeat", "seen_count": 0}
	ticket, _ := h.ticket("a", "plan.manual", M{"plan_id": pid, "period_key": f.key}, str(p, "revision"), body)
	for _, code := range []int{201, 200} {
		h.send("a", "POST", route, body, str(ticket, "key"), str(p, "revision"), code)
	}
	require.Equal(t, "2", f.value("select count(*)::text from work_usage where user_id=$1 and not reserved and bytes>0", f.owner))
	require.Equal(t, "2", f.value(`select count(distinct u.item_id)::text from work_usage u join work_plan_occurrences o on o.item_id=u.item_id
		where u.user_id=$1 and o.plan_id=$2 and not u.reserved and bytes>0`, f.owner, pid))
}

func TestPlansRestoredGenerationRequiresExplicitActivation(t *testing.T) {
	f := plansSetup(t)
	pid := f.create(f.draft("before"))
	target := M{"plan_id": pid}
	old := f.schedule(pid)
	f.exec("update work_mode set incarnation=incarnation+1 where singleton")
	a := f.replica()
	v := a.get("a", "/plans/"+pid)
	require.Equal(t, false, v["enabled"])
	require.Nil(t, v["next_at"])
	require.Equal(t, false, list(a.get("a", "/plans?view=mine"), "items")[0].(M)["enabled"])
	d := f.draft("after")
	changed := f.ok(f.owner, "plan.edit", "A1", target, M{"name": "changed", "rule": obj(d, "rule")}, planWrite)
	require.Equal(t, false, changed["enabled"])
	f.process(old)
	require.Equal(t, "ignored", f.value("select status from work_plan_jobs where id=$1", old))
	require.Equal(t, "0", f.value("select count(*)::text from work_items where owner_id=$1", f.owner))
	resumed := f.ok(f.owner, "plan.enable", "A2", target, M{}, planWrite)
	require.Equal(t, true, resumed["enabled"])
	require.Equal(t, "true", f.value("select (active_from>created_at and next_at>clock_timestamp())::text from work_plans where id=$1", pid))
	s := f.sender()
	f.ok(f.owner, "plan.bind", "A3", M{"plan_id": pid}, M{"connection_id": s.connection, "object_ref": "repo55"}, planWrite)
	receipt, err := s.send(s.event(1))
	require.NoError(t, err)
	f.process(s.job(pid, receipt))
	require.Equal(t, "after", f.value("select brief->>'title' from work_items where owner_id=$1", f.owner))
}
