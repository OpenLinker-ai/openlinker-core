package collaboration

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

type plansFixture struct {
	t                                     *testing.T
	db                                    *pgxpool.Pool
	ctx                                   context.Context
	cfg                                   *config.Config
	runtime                               *runtime.Service
	owner, other, third, zone, key, clock string
	when                                  time.Time
}

func plansSetup(t *testing.T) *plansFixture {
	t.Helper()
	p := plansDB(t)
	cfg := &config.Config{JWTSecret: "fixture-secret-plans-2026-test-only", AllowLocalHTTPEndpoints: true, RunTimeoutSeconds: 15, WorkItemsMode: "on", WorkPilotUsers: "*", WorkExtensions: "plans:on,rosters:on", WorkBindingSecret: uuid.NewString()}
	f := &plansFixture{t: t, db: p, ctx: t.Context(), cfg: cfg, runtime: runtime.NewService(p, cfg)}
	f.runtime.ConfigureCoreRuntime(uuid.New())
	var ext []byte
	var mode string
	var ready bool
	var epoch int64
	require.NoError(t, p.QueryRow(f.ctx, "select mode,extensions,ready from work_mode where singleton").Scan(&mode, &ext, &ready))
	require.NoError(t, p.QueryRow(f.ctx, `update work_mode set mode='on',ready=true,extensions=extensions||'{"plans":"on","rosters":"on"}'::jsonb
		where singleton returning mode_epoch,clock_timestamp()`).Scan(&epoch, &f.when))
	t.Logf("plans_fixture mode_epoch=%d db_time=%s features=%s", epoch, f.when.UTC().Format(time.RFC3339Nano), cfg.WorkExtensions)
	t.Cleanup(func() {
		_, e := p.Exec(context.Background(), "update work_mode set mode=$1,extensions=$2,ready=$3 where singleton", mode, ext, ready)
		require.NoError(t, e)
	})
	f.when = f.when.UTC().Truncate(time.Minute).Add(-time.Minute)
	f.zone = "UTC"
	if f.when.Hour() < 2 || f.when.Hour() >= 22 {
		f.zone = "Asia/Singapore"
	}
	loc, e := time.LoadLocation(f.zone)
	require.NoError(t, e)
	f.key = f.when.In(loc).Format(time.DateOnly)
	f.clock = f.when.In(loc).Format("15:04")
	f.owner, f.other, f.third = f.user(), f.user(), f.user()
	t.Cleanup(f.stopPending)
	return f
}

func (f *plansFixture) stopPending() {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	e := pgx.BeginFunc(ctx, f.db, func(tx pgx.Tx) error {
		c := &command{tx: tx, ctx: ctx}
		if e := c.resample(); e != nil {
			return e
		}
		rows, e := tx.Query(ctx, `UPDATE work_plans SET enabled=false,next_at=NULL,next_key=NULL,updated_at=$4,revision=revision+1
			WHERE owner_id IN ($1,$2,$3) AND enabled RETURNING id::text`, f.owner, f.other, f.third, c.now)
		if e != nil {
			return e
		}
		ids, e := pgx.CollectRows(rows, pgx.RowTo[string])
		if e != nil {
			return e
		}
		for _, pid := range ids {
			if e = planStopInputs(c, pid, false); e != nil {
				return e
			}
		}
		return nil
	})
	require.NoError(f.t, e)
}

func (f *plansFixture) exec(q string, args ...any) {
	f.t.Helper()
	_, err := f.db.Exec(f.ctx, q, args...)
	require.NoError(f.t, err)
}
func (f *plansFixture) user() string {
	f.t.Helper()
	u := uuid.NewString()
	f.exec("insert into users(id,email,display_name,password_hash,is_creator,creator_verified) values ($1,$2,'Synthetic','test',true,true)", u, u+"@example.invalid")
	return u
}
func (f *plansFixture) value(q string, args ...any) string {
	f.t.Helper()
	var s string
	require.NoError(f.t, f.db.QueryRow(f.ctx, q, args...).Scan(&s))
	return s
}
func (f *plansFixture) run(actor, kind, condition string, target, input M, fn func(*command) (M, error)) (M, error) {
	tx, e := f.db.Begin(f.ctx)
	if e != nil {
		return nil, e
	}
	defer tx.Rollback(context.Background())
	c := &command{ctx: f.ctx, tx: tx, pool: f.db, cfg: f.cfg, actor: actor, kind: kind, input: input, target: target, condition: condition, runtime: f.runtime, opRef: uuid.NewString(), query: url.Values{}}
	e = c.loadMode(" FOR SHARE", false)
	if e != nil {
		return nil, e
	}
	c.now = c.now.UTC()
	if actor != "" {
		if e = tx.QueryRow(f.ctx, "select epoch from work_accounts where user_id=$1", actor).Scan(&c.epoch); e != nil {
			return nil, e
		}
	}
	result, e := fn(c)
	if e != nil {
		return nil, e
	}
	return result, tx.Commit(f.ctx)
}
func (f *plansFixture) ok(actor, kind, condition string, target, input M, fn func(*command) (M, error)) M {
	f.t.Helper()
	v, e := f.run(actor, kind, condition, target, input, fn)
	require.NoError(f.t, e)
	return v
}
func (f *plansFixture) draft(name string) M {
	return M{"name": name, "calendar": "day", "zone": f.zone, "goal": "draft", "rule": M{"local_time": f.clock, "day": json.Number("1"), "template": M{"title": name, "criteria": []any{M{"text": "K"}}, "due_at": nil, "due_zone": nil, "external_ref": nil}}}
}
func (f *plansFixture) create(input M) string {
	f.t.Helper()
	r := f.ok(f.owner, "plan.create", "", M{}, input, planWrite)
	require.Equal(f.t, "A1", r["revision"])
	u := str(r, "plan_id")
	require.NotEmpty(f.t, u)
	f.exec("update work_plans set created_at=$2,active_from=$2,next_key=$3,next_at=$4 where id=$1", u, f.when.Add(-time.Hour), f.key, f.when)
	f.exec("update work_plan_rules set effective_from=$2 where plan_id=$1", u, f.when.Add(-time.Hour))
	return u
}
func (f *plansFixture) schedule(pid string) string {
	f.t.Helper()
	f.ok("", "", "", nil, nil, func(c *command) (M, error) { return nil, planSchedule(c, pid) })
	return f.value("select id::text from work_plan_jobs where plan_id=$1 and source='timer' order by created_at limit 1", pid)
}
func (f *plansFixture) process(j string) {
	f.t.Helper()
	f.ok("", "", "", nil, nil, func(c *command) (M, error) { return nil, planProcess(c, j) })
}
func (f *plansFixture) period(pid string) M {
	f.t.Helper()
	rows := f.list(f.owner, M{"plan_id": pid}, planPeriods)
	for _, r := range rows {
		if str(r, "period_key") == f.key {
			return r
		}
	}
	f.t.Fatalf("missing current period %v", rows)
	return nil
}
func (f *plansFixture) list(actor string, target M, fn func(*command) (M, error)) []M {
	f.t.Helper()
	v := f.ok(actor, "", "", target, nil, fn)
	raw, e := json.Marshal(v["items"])
	require.NoError(f.t, e)
	var list []M
	require.NoError(f.t, json.Unmarshal(raw, &list))
	return list
}
func (f *plansFixture) manual(pid, mid string, row M, reason string) (M, error) {
	return f.run(f.owner, "plan.manual", str(row, "revision"), M{"plan_id": pid, "period_key": f.key}, M{"manual_id": mid, "reason": reason, "seen_count": json.Number(fmt.Sprint(row["manual_count"]))}, planManual)
}

func TestPlansInvalidAndUnauthorized(t *testing.T) {
	f := plansSetup(t)
	for _, mutate := range []func(M){
		func(m M) { m["zone"] = "Local" }, func(m M) { m["goal"] = "workflow" }, func(m M) { m["role"] = "O" }, func(m M) { m["goal"] = "agent" },
		func(m M) { obj(m, "rule")["local_time"] = "24:00" }, func(m M) { obj(m, "rule")["day"] = json.Number("2") },
		func(m M) { obj(obj(m, "rule"), "template")["criteria"] = []any{} }, func(m M) { obj(obj(m, "rule"), "template")["auto_publish"] = true },
		func(m M) { obj(obj(m, "rule"), "template")["due_at"] = "2025-03-15T00:00:00Z" },
	} {
		m := f.draft("Bad")
		mutate(m)
		_, e := f.run(f.owner, "plan.create", "", M{}, m, planWrite)
		require.Error(t, e)
	}
	require.Equal(t, "0", f.value("select count(*)::text from work_plans where owner_id=$1", f.owner))
	pid := f.create(f.draft("Private body"))
	target := M{"plan_id": pid}
	for _, fn := range []func(*command) (M, error){planRead, planPeriods, planBindings, planEvents, planWrite, planManual} {
		_, e := f.run(f.other, "plan.disable", "A1", target, M{}, fn)
		require.Error(t, e)
		require.NotContains(t, e.Error(), "Private body")
	}
	_, e := f.run(f.owner, "plan.disable", "A0", target, M{}, planWrite)
	require.Error(t, e)
	require.Equal(t, "true", f.value("select enabled::text from work_plans where id=$1", pid))
}

func TestPlansEditAndPrivateDraft(t *testing.T) {
	f := plansSetup(t)
	pid := f.create(f.draft("original"))
	target := M{"plan_id": pid}
	oldJob := f.schedule(pid)
	edited := f.draft("edited")
	obj(edited, "rule")["local_time"] = "21:59"
	f.ok(f.owner, "plan.edit", "A1", target, M{"name": "edited", "rule": obj(edited, "rule")}, planWrite)
	f.process(oldJob)
	f.process(oldJob)
	row := f.period(pid)
	require.Equal(t, "created", row["status"])
	require.Equal(t, "timer", row["source"])
	require.Equal(t, float64(1), row["rule_version"])
	require.Nil(t, row["run_id"])
	itemID := str(row, "item_id")
	require.NotEmpty(t, itemID)
	require.Equal(t, "draft", f.value("select state from work_items where id=$1 and owner_id=$2", itemID, f.owner))
	require.Equal(t, "original", f.value("select brief->>'title' from work_items where id=$1", itemID))
	require.Equal(t, "O", f.value("select string_agg(slot,',') from work_terms where item_id=$1", itemID))
	require.Equal(t, "0", f.value("select count(*)::text from work_offers where item_id=$1", itemID))
	require.Empty(t, f.list(f.other, M{}, planList))
	f.ok(f.owner, "plan.disable", "A2", target, M{}, planWrite)
	_, e := f.manual(pid, uuid.NewString(), row, "stale")
	require.Error(t, e)
	f.ok(f.owner, "plan.enable", "A3", target, M{}, planWrite)
	require.Equal(t, "1", f.value("select count(*)::text from work_plan_occurrences where plan_id=$1", pid))
	require.Equal(t, "edited", str(f.ok(f.owner, "", "", target, M{}, planRead), "name"))
}

func TestPlansManualReceiptsAndCompetingDevices(t *testing.T) {
	f := plansSetup(t)
	pid, other := f.create(f.draft("A")), f.create(f.draft("B"))
	first := f.period(pid)
	mid := uuid.NewString()
	v, e := f.manual(pid, mid, first, "recover")
	require.NoError(t, e)
	w, e := f.manual(pid, mid, first, "recover")
	require.NoError(t, e)
	require.Equal(t, v, w)
	_, e = f.manual(pid, mid, first, "different")
	require.Error(t, e)
	_, e = f.manual(other, mid, f.period(other), "recover")
	require.NoError(t, e)
	row := f.period(pid)
	wrong := M{"revision": row["revision"], "manual_count": 0}
	_, e = f.manual(pid, uuid.NewString(), wrong, "stale observation")
	require.Error(t, e)
	out := make(chan error, 2)
	barrier := make(chan struct{})
	for range 2 {
		go func() { <-barrier; _, err := f.manual(pid, uuid.NewString(), row, "another"); out <- err }()
	}
	close(barrier)
	a, b := <-out, <-out
	require.NotEqual(t, a == nil, b == nil, "concurrent results %v %v", a, b)
	require.Equal(t, "2", f.value("select count(*)::text from work_plan_occurrences where plan_id=$1 and manual_id is not null", pid))
	require.Equal(t, "open", f.period(pid)["status"])
	f.process(f.schedule(pid))
	last := f.period(pid)
	require.Equal(t, "created", last["status"])
	require.Len(t, last["manuals"], 2)
	require.Equal(t, "3", f.value("select count(distinct item_id)::text from work_plan_occurrences where plan_id=$1", pid))
	key := f.when.AddDate(0, 0, -33).Format(time.DateOnly)
	_, e = f.run(f.owner, "plan.manual", "K1", M{"plan_id": pid, "period_key": key}, M{"manual_id": uuid.NewString(), "seen_count": json.Number("0"), "reason": "old"}, planManual)
	require.Error(t, e)
}

type plansSender struct {
	connection string
	priv       ed25519.PrivateKey
	f          *plansFixture
}

func (f *plansFixture) sender(pids ...string) plansSender {
	pub, priv, e := ed25519.GenerateKey(rand.Reader)
	require.NoError(f.t, e)
	conn := uuid.NewString()
	f.exec("insert into work_plan_connections(id,owner_id,owner_epoch,public_key,expires_at) values($1,$2,1,$3,clock_timestamp()+interval '1 day')", conn, f.owner, []byte(pub))
	f.exec("insert into work_plan_objects(connection_id,object_ref,label) values ($1,'repo55','Report')", conn)
	for _, pid := range pids {
		f.ok(f.owner, "plan.bind", "A1", M{"plan_id": pid}, M{"connection_id": conn, "object_ref": "repo55"}, planWrite)
	}
	return plansSender{conn, priv, f}
}
func (s plansSender) event(version int64) PlanDelivery {
	var now time.Time
	require.NoError(s.f.t, s.f.db.QueryRow(s.f.ctx, "select clock_timestamp()").Scan(&now))
	return PlanDelivery{ConnectionID: s.connection, DeliveryID: uuid.NewString(), ObjectRef: "repo55", OccurredAt: &now, SourceVersion: &version, ContentDigest: strings.Repeat("a", 64)}
}
func (s plansSender) send(d PlanDelivery) (string, error) {
	data, e := d.SigningBytes()
	if e != nil {
		return "", e
	}
	return ReceivePlanDelivery(s.f.ctx, s.f.db, d, ed25519.Sign(s.priv, data))
}
func (s plansSender) job(pid, receipt string) string {
	return s.f.value("select id::text from work_plan_jobs where plan_id=$1 and delivery_ref=$2", pid, receipt)
}
func TestPlansExternalBranchesRollbackAndDedup(t *testing.T) {
	f := plansSetup(t)
	pa, pb := f.create(f.draft("first")), f.create(f.draft("second"))
	s := f.sender(pa, pb)
	d := s.event(3)
	_, e := ReceivePlanDelivery(f.ctx, f.db, d, make([]byte, ed25519.SignatureSize))
	require.Error(t, e)
	modified := d
	modified.ObjectRef = "not-bound"
	_, e = s.send(modified)
	require.Error(t, e)
	receipt, e := s.send(d)
	require.NoError(t, e)
	again, e := s.send(d)
	require.NoError(t, e)
	require.Equal(t, receipt, again)
	modified = d
	modified.ContentDigest = strings.Repeat("f", 64)
	_, e = s.send(modified)
	require.Error(t, e)
	require.Equal(t, "2", f.value("select count(*)::text from work_plan_jobs where delivery_ref=$1", receipt))
	first, second := s.job(pa, receipt), s.job(pb, receipt)
	f.process(first)
	_, e = f.run("", "", "", nil, nil, func(c *command) (M, error) {
		require.NoError(t, planProcess(c, second))
		return nil, fmt.Errorf("abort before commit")
	})
	require.Error(t, e)
	require.Equal(t, "received", f.value("select status from work_plan_jobs where id=$1", second))
	require.Equal(t, "0", f.value("select count(*)::text from work_plan_occurrences where plan_id=$1", pb))
	require.Equal(t, "true", f.value("select (high_version is null)::text from work_plan_bindings where plan_id=$1", pb))
	f.process(f.schedule(pb))
	f.process(second)
	f.process(f.schedule(pa))
	for pid, winner := range map[string]string{pa: "external", pb: "timer"} {
		row := f.period(pid)
		require.Equal(t, winner, row["source"])
		require.ElementsMatch(t, []string{"timer", "external"}, row["sources"])
		require.Equal(t, "1", f.value("select count(*)::text from work_plan_occurrences where plan_id=$1", pid))
		require.Equal(t, "3", f.value("select high_version::text from work_plan_bindings where plan_id=$1", pid))
	}
	for _, tc := range []struct {
		v      int64
		modify func(*PlanDelivery)
		want   string
	}{
		{2, nil, "ignored"}, {3, nil, "ignored"},
		{3, func(d *PlanDelivery) { d.ContentDigest = strings.Repeat("f", 64) }, "needs_check"},
		{4, func(d *PlanDelivery) { d.OccurredAt = nil }, "needs_check"},
		{4, func(d *PlanDelivery) { d.SourceVersion = nil }, "needs_check"},
		{4, func(d *PlanDelivery) { d.Regression = true }, "needs_check"},
	} {
		d := s.event(tc.v)
		if tc.modify != nil {
			tc.modify(&d)
		}
		r, e := s.send(d)
		require.NoError(t, e)
		j := s.job(pa, r)
		f.process(j)
		require.Equal(t, tc.want, f.value("select status from work_plan_jobs where id=$1", j))
	}
	require.Equal(t, "3", f.value("select high_version::text from work_plan_bindings where plan_id=$1", pa))
	f.exec("update work_plan_connections set revoked_at=clock_timestamp() where id=$1", s.connection)
	_, e = s.send(s.event(5))
	require.Error(t, e)
	require.Empty(t, f.list(f.owner, M{"plan_id": pa}, planBindings))
}

func TestPlansExternalLostBindingAndOverlap(t *testing.T) {
	f := plansSetup(t)
	pid := f.create(f.draft("daily"))
	s := f.sender(pid)
	first := f.schedule(pid)
	f.process(first)
	oldID := str(f.period(pid), "item_id")
	previous := f.when.AddDate(0, 0, -1).Format(time.DateOnly)
	f.exec("insert into work_plan_periods(plan_id,period_key,starts_at,ends_at) select plan_id,$2,starts_at-interval '1 day',ends_at-interval '1 day' from work_plan_periods where plan_id=$1 and period_key=$3", pid, previous, f.key)
	f.exec("update work_plan_occurrences set period_key=$2 where plan_id=$1", pid, previous)
	r, e := s.send(s.event(1))
	require.NoError(t, e)
	f.process(s.job(pid, r))
	require.Equal(t, "skipped_overlap", f.period(pid)["status"])
	f.exec("update work_plan_occurrences set item_id=null,resolved_at=clock_timestamp() where item_id=$1", oldID)
	r, e = s.send(s.event(2))
	require.NoError(t, e)
	f.process(s.job(pid, r))
	require.Equal(t, "skipped_overlap", f.period(pid)["status"])
	r, e = s.send(s.event(3))
	require.NoError(t, e)
	bid := f.value("select id::text from work_plan_bindings where plan_id=$1", pid)
	f.ok(f.owner, "plan.unbind", "A2", M{"plan_id": pid, "binding_id": bid}, M{}, planWrite)
	f.process(s.job(pid, r))
	require.Equal(t, "ignored", f.value("select status from work_plan_jobs where delivery_ref=$1", r))
	require.Equal(t, "2", f.value("select count(*)::text from work_plan_occurrences where plan_id=$1", pid))
}

func TestPlansLateTimerModesAndManualQuota(t *testing.T) {
	f := plansSetup(t)
	pid := f.create(f.draft("late"))
	j := f.schedule(pid)
	f.exec("update work_plan_jobs set planned_at=clock_timestamp()-interval '15 minutes',due_at=clock_timestamp()-interval '15 minutes' where id=$1", j)
	f.process(j)
	require.Equal(t, "0", f.value("select count(*)::text from work_plan_occurrences where plan_id=$1", pid))
	require.NotEqual(t, "created", f.period(pid)["status"])
	pid = f.create(f.draft("switch"))
	j = f.schedule(pid)
	f.ok(f.owner, "plan.disable", "A1", M{"plan_id": pid}, M{}, planWrite)
	f.ok(f.owner, "plan.enable", "A2", M{"plan_id": pid}, M{}, planWrite)
	f.process(j)
	require.Equal(t, "ignored", f.value("select status from work_plan_jobs where id=$1", j))
	for n := 0; n < 3; n++ {
		_, e := f.manual(pid, uuid.NewString(), f.period(pid), "quota "+strconv.Itoa(n))
		require.NoError(t, e)
	}
	row := f.period(pid)
	require.Zero(t, row["manual_remaining"])
	_, e := f.manual(pid, uuid.NewString(), row, "over")
	require.Error(t, e)
	pid = f.create(f.draft("stale after mode"))
	stale := f.schedule(pid)
	f.ok("", "", "", nil, nil, func(c *command) (M, error) { c.mode = "drain"; return nil, planMode(c) })
	f.process(stale)
	require.Equal(t, "0", f.value("select count(*)::text from work_plan_occurrences where plan_id=$1", pid))
}

func TestPlansConcurrentNormalSources(t *testing.T) {
	f := plansSetup(t)
	pid := f.create(f.draft("race"))
	s := f.sender(pid)
	j := f.schedule(pid)
	r, e := s.send(s.event(1))
	require.NoError(t, e)
	var group sync.WaitGroup
	results := make(chan error, 4)
	for _, job := range []string{j, s.job(pid, r), j, s.job(pid, r)} {
		group.Go(func() {
			_, e := f.run("", "", "", nil, nil, func(c *command) (M, error) { return nil, planProcess(c, job) })
			results <- e
		})
	}
	group.Wait()
	close(results)
	for e := range results {
		require.NoError(t, e)
	}
	require.Equal(t, "1", f.value("select count(*)::text from work_plan_occurrences where plan_id=$1", pid))
	require.Equal(t, "1", f.value("select count(*)::text from work_items where owner_id=$1", f.owner))
	require.ElementsMatch(t, []string{"timer", "external"}, f.period(pid)["sources"])
}
