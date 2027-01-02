package collaboration

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func (f *plansFixture) agent(owner, visibility string) string {
	f.t.Helper()
	if f.value("SELECT mode FROM runtime_cluster_control WHERE singleton_id=1") == "hard_maintenance" {
		tag, e := f.db.Exec(f.ctx, `UPDATE runtime_cluster_control SET mode='normal',reopened_at=clock_timestamp(),version=version+1,updated_at=clock_timestamp()
		 WHERE singleton_id=1 AND mode='hard_maintenance' AND NOT EXISTS (SELECT 1 FROM runtime_cluster_members)`)
		require.NoError(f.t, e)
		require.EqualValues(f.t, 1, tag.RowsAffected())
		f.t.Cleanup(func() {
			_, e := f.db.Exec(context.Background(), `UPDATE runtime_cluster_control SET mode='hard_maintenance',reopened_at=NULL,version=version+1,updated_at=clock_timestamp() WHERE singleton_id=1`)
			require.NoError(f.t, e)
		})
	}
	agent := uuid.NewString()
	f.exec(`insert into agents(id,creator_id,slug,name,description,endpoint_url,price_per_call_cents,visibility,connection_mode)
		values($1,$2,$3,'Scheduled','Plans test',$4,0,$5,'runtime')`, agent, owner, "p-"+agent, "openlinker-runtime://"+agent, visibility)
	return agent
}
func (f *plansFixture) personal(agent string) M {
	d := f.draft("Personal")
	d["goal"] = "agent"
	obj(d, "rule")["template"] = M{"agent_id": agent, "input": M{"message": "Check"}}
	return d
}

func TestPlansRuntimeExactlyOnceAndAuthority(t *testing.T) {
	f := plansSetup(t)
	invited := f.agent(f.other, "private")
	f.exec("insert into agent_owner_settings(agent_id,invitations_enabled,risks_confirmed_by,risks_confirmed_at) values ($1,true,$2,clock_timestamp())", invited, f.other)
	f.exec(`insert into collaboration_grants(resource_id,owner_id,grantee_id,role,status,short_code,applied_at,decided_at,decided_by)
		values($1,$2,$3,'caller','active','123456',clock_timestamp(),clock_timestamp(),$2)`, invited, f.other, f.owner)
	_, err := f.run(f.owner, "plan.create", "", M{}, f.personal(invited), planWrite)
	require.Error(t, err)
	agent := f.agent(f.owner, "private")
	pid := f.create(f.personal(agent))
	j := f.schedule(pid)
	f.process(j)
	require.Equal(t, "0", f.value("select count(*)::text from runs where user_id=$1", f.owner))
	require.Equal(t, "pending", f.value("select status from work_plan_occurrences where plan_id=$1", pid))
	var group sync.WaitGroup
	out := make(chan error, 2)
	for range 2 {
		group.Go(func() { out <- DispatchPlanRuns(f.ctx, f.db, f.runtime) })
	}
	group.Wait()
	close(out)
	for e := range out {
		require.NoError(t, e)
	}
	f.process(j)
	require.NoError(t, DispatchPlanRuns(f.ctx, f.db, f.runtime))
	require.Equal(t, "1", f.value("select count(*)::text from runs where user_id=$1", f.owner))
	runID := f.value("select run_id::text from work_plan_occurrences where plan_id=$1 and status='created'", pid)
	require.Equal(t, runID, f.period(pid)["run_id"])
	require.Equal(t, "api", f.value("select source from runs where id=$1 and agent_id=$2", runID, agent))
	require.Equal(t, "Check", f.value("select input->>'message' from runs where id=$1", runID))
	require.Equal(t, "0", f.value("select count(*)::text from work_run_origins where run_id=$1", runID))
	require.Equal(t, "0", f.value("select count(*)::text from run_authorization_basis where run_id=$1 and basis='grant'", runID))
	require.Equal(t, "0", f.value("select count(*)::text from workflow_runs where user_id=$1", f.owner))
	f.ok(f.owner, "plan.delete", "A1", M{"plan_id": pid}, M{}, planWrite)
	require.Equal(t, "running", f.value("select status from runs where id=$1", runID))
	_, err = f.run(f.owner, "", "", M{"plan_id": pid}, nil, planRead)
	require.Error(t, err)
}

func TestPlansRestrictedTargetAndRevocationBeforeLaunch(t *testing.T) {
	for _, reason := range []string{"target", "account", "plan", "window", "mode", "restart"} {
		t.Run(reason, func(t *testing.T) {
			f := plansSetup(t)
			agent := f.agent(f.other, "public")
			pid := f.create(f.personal(agent))
			f.process(f.schedule(pid))
			switch reason {
			case "target":
				f.exec("update agents set visibility='private' where id=$1", agent)
			case "account":
				f.exec("update users set disabled_at=clock_timestamp() where id=$1", f.owner)
				f.exec("update users set disabled_at=null where id=$1", f.owner)
			case "plan":
				f.ok(f.owner, "plan.disable", "A1", M{"plan_id": pid}, M{}, planWrite)
			case "restart":
				f.ok(f.owner, "plan.disable", "A1", M{"plan_id": pid}, M{}, planWrite)
				f.ok(f.owner, "plan.enable", "A2", M{"plan_id": pid}, M{}, planWrite)
			case "window":
				f.exec("update work_plan_occurrences set launch_deadline=clock_timestamp()-interval '1 second' where plan_id=$1", pid)
			case "mode":
				f.exec("update work_mode set mode='drain' where singleton")
			}
			require.NoError(t, DispatchPlanRuns(f.ctx, f.db, f.runtime))
			require.Equal(t, "0", f.value("select count(*)::text from runs where agent_id=$1", agent))
		})
	}
}

func TestPlansPersonalPlanSurvivesOnlyPilotWithdrawal(t *testing.T) {
	f := plansSetup(t)
	agent := f.agent(f.owner, "private")
	pid := f.create(f.personal(agent))
	j := f.schedule(pid)
	f.exec("update work_accounts set pilot=false,eligible=false where user_id=$1", f.owner)
	f.process(j)
	require.NoError(t, DispatchPlanRuns(f.ctx, f.db, f.runtime))
	require.Equal(t, "1", f.value("select count(*)::text from runs where user_id=$1 and agent_id=$2", f.owner, agent))
	f.exec("update work_accounts set pilot=true,eligible=true where user_id=$1", f.owner)
	v := f.ok(f.owner, "", "", M{"plan_id": pid}, M{}, planRead)
	require.Equal(t, "agent", v["goal"])
}

func TestPlansReplaceAndDeleteRetainOccupancy(t *testing.T) {
	f := plansSetup(t)
	pid := f.create(f.draft("old"))
	f.process(f.schedule(pid))
	target := M{"plan_id": pid}
	prev := f.period(pid)
	next := f.draft("replacement")
	next["calendar"] = "week"
	next["zone"] = "Asia/Tokyo"
	r := f.ok(f.owner, "plan.replace", "A1", target, next, planWrite)
	require.Equal(t, pid, r["plan_id"])
	successor := str(r, "successor_id")
	var starts time.Time
	require.NoError(t, f.db.QueryRow(f.ctx, "select active_from from work_plans where id=$1", successor).Scan(&starts))
	require.False(t, starts.Before(plansTime(str(prev, "ends_at"))))
	tokyo, e := time.LoadLocation("Asia/Tokyo")
	require.NoError(t, e)
	require.Equal(t, time.Monday, starts.In(tokyo).Weekday())
	require.Zero(t, starts.In(tokyo).Hour())
	_, e = f.run(f.owner, "plan.enable", "A2", target, M{}, planWrite)
	require.Error(t, e)
	_, e = f.run(f.owner, "plan.manual", "K1", M{"plan_id": successor, "period_key": f.key}, M{"manual_id": uuid.NewString(), "seen_count": json.Number("0"), "reason": "too early"}, planManual)
	require.Error(t, e)
	f.ok(f.owner, "plan.delete", "A2", target, M{}, planWrite)
	require.Equal(t, "1", f.value("select count(*)::text from work_plan_occurrences where plan_id=$1", pid))
	require.Equal(t, "1", f.value("select count(*)::text from work_items where id=$1 and state='draft'", prev["item_id"]))
	require.Equal(t, "true", f.value("select bool_and(template is null)::text from work_plan_rules where plan_id=$1", pid))
}

func TestPlansCleanupAndNoLateRestart(t *testing.T) {
	f := plansSetup(t)
	pid := f.create(f.draft("cleanup"))
	s := f.sender(pid)
	d := s.event(10)
	ref, e := s.send(d)
	require.NoError(t, e)
	job := s.job(pid, ref)
	f.process(job)
	itemID := str(f.period(pid), "item_id")
	f.exec("update work_items set state='canceled',brief=null,body_until=clock_timestamp(),cleared_at=clock_timestamp(),closed_at=clock_timestamp() where id=$1", itemID)
	f.ok("", "", "", nil, nil, func(c *command) (M, error) {
		return nil, planChanged(c, &item{ID: itemID, State: "canceled"}, "body_removed")
	})
	f.process(job)
	now := f.period(pid)
	require.Nil(t, now["item_id"])
	require.Equal(t, "created", now["status"])
	f.exec("update work_plan_deliveries set received_at=clock_timestamp()-interval '32 days' where id=$1", ref)
	f.exec("update work_plan_jobs set created_at=clock_timestamp()-interval '32 days' where id=$1", job)
	f.exec("update work_plan_periods set starts_at=clock_timestamp()-interval '35 days',ends_at=clock_timestamp()-interval '34 days' where plan_id=$1", pid)
	f.ok("", "", "", nil, nil, func(c *command) (M, error) { return nil, planCleanup(c) })
	require.Equal(t, "0", f.value("select count(*)::text from work_plan_deliveries where id=$1", ref))
	require.Equal(t, "0", f.value("select count(*)::text from work_plan_occurrences where plan_id=$1", pid))
	require.Equal(t, "10", f.value("select high_version::text from work_plan_bindings where plan_id=$1", pid))
	again, e := s.send(d)
	require.NoError(t, e)
	f.process(s.job(pid, again))
	require.Equal(t, "0", f.value("select count(*)::text from work_plan_occurrences where plan_id=$1", pid))
	raw, e := json.Marshal(f.list(f.owner, M{"plan_id": pid}, planEvents))
	require.NoError(t, e)
	for _, v := range []string{d.DeliveryID, d.ContentDigest, "cleanup", f.owner} {
		require.False(t, strings.Contains(string(raw), v))
	}
}
