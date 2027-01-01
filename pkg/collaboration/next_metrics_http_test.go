package collaboration

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func nextMetricsFixture(t *testing.T) *workFixture {
	t.Helper()
	dsn := os.Getenv("WORK_NEXT_METRICS_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires dedicated PG16 v6_metrics database")
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil || cfg.Database != "v6_metrics" || !strings.HasPrefix(cfg.Host, "/") && cfg.Host != "127.0.0.1" && cfg.Host != "::1" {
		t.Fatal("requires a dedicated local v6_metrics database")
	}
	lock, err := pgx.ConnectConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal("dedicated database unavailable")
	}
	t.Cleanup(func() { _ = lock.Close(context.Background()) })
	_, err = lock.Exec(t.Context(), "SELECT pg_advisory_lock(119,5150)")
	require.NoError(t, err)
	t.Setenv("COLLABORATION_TEST_DATABASE_URL", dsn)
	f := fixtureWork(t)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		users := []string{f.users["a"], f.users["b"], f.users["c"], f.users["d"]}
		var subjects []string
		require.NoError(t, f.p.QueryRow(ctx, "SELECT $1::uuid[] || ARRAY(SELECT id FROM work_items WHERE owner_id=ANY($1::uuid[]))", users).Scan(&subjects))
		_, err := f.p.Exec(ctx, "DELETE FROM work_limits WHERE subject=ANY($1::uuid[])", subjects)
		require.NoError(t, err)
		for _, stmt := range []string{
			"DELETE FROM work_items WHERE owner_id=ANY($1::uuid[])",
			"DELETE FROM work_operations WHERE user_id=ANY($1::uuid[])",
			"DELETE FROM work_snapshots WHERE user_id=ANY($1::uuid[])",
			"DELETE FROM work_inbox_users WHERE user_id=ANY($1::uuid[])",
			"DELETE FROM users WHERE id=ANY($1::uuid[])",
			"DELETE FROM work_plan_principals WHERE user_id=ANY($1::uuid[])",
			"DELETE FROM work_invalidations WHERE user_id=ANY($1::uuid[])",
			"DELETE FROM work_accounts WHERE user_id=ANY($1::uuid[])",
		} {
			_, err = f.p.Exec(ctx, stmt, users)
			require.NoError(t, err)
		}
	})
	return f
}

func nextMetricsRegister(f *workFixture) string {
	f.t.Helper()
	var window string
	require.NoError(f.t, f.p.QueryRow(f.t.Context(), `INSERT INTO public.work_next_metric_windows(
        deployment,incarnation,source,profile,build_sha256,inputs_sha256,rules_sha256,ends_at)
        SELECT deployment,incarnation,'engineering','team',repeat('a',64),repeat('b',64),repeat('c',64),clock_timestamp()+interval '1 hour'
        FROM public.work_mode WHERE singleton RETURNING id::text`).Scan(&window))
	f.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := f.p.Exec(ctx, "DELETE FROM public.work_next_metric_events WHERE window_id=$1", window)
		require.NoError(f.t, err)
		_, err = f.p.Exec(ctx, "DELETE FROM public.work_next_metric_windows WHERE id=$1", window)
		require.NoError(f.t, err)
	})
	return window
}

func nextMetricsCount(f *workFixture, kind string) int {
	f.t.Helper()
	var count int
	require.NoError(f.t, f.p.QueryRow(f.t.Context(), "SELECT count(*) FROM public.work_next_metric_events WHERE kind=$1", kind).Scan(&count))
	return count
}

func TestNextMetricsHTTPAndBinary(t *testing.T) {
	f := nextMetricsFixture(t)
	ctx := t.Context()
	window := nextMetricsRegister(f)
	item, owner := inboxHTTPPublish(f, M{})
	require.Equal(t, 1, nextMetricsCount(f, "enrolled"))
	require.Equal(t, 2, nextMetricsCount(f, "obligation_opened"))
	require.Equal(t, 0, nextMetricsCount(f, "action_committed"))
	require.Equal(t, 0, nextMetricsCount(f, "next_action_ready"))
	lead := inboxHTTPAppoint(f, item, owner, "L", "b")
	inboxHTTPAppoint(f, item, owner, "R1", "c")
	require.Equal(t, 6, nextMetricsCount(f, "action_committed"))
	require.Equal(t, 2, nextMetricsCount(f, "responsibility_changed"))
	path := "/items/" + item
	q := f.act("b", "blocker.open", path+"/blockers", M{"item_id": item}, str(f.get("b", path), "revision"),
		M{"lead_term": lead, "kind": "material", "mode": "ask_owner", "text": "synthetic-hidden-prompt"}, 201)
	at := path + "/blockers/" + str(q, "blocker_id")
	target := M{"item_id": item, "blocker_id": q["blocker_id"]}
	q = f.act("a", "blocker.answer", at+"/answer", target, str(q, "revision"), M{"owner_term": owner, "lead_term": lead, "blocker_version": q["version"], "text": "synthetic-hidden-answer"}, 200)
	f.act("b", "blocker.resolve", at+"/resolve", target, str(q, "revision"), M{"owner_term": owner, "lead_term": lead, "blocker_version": q["version"]}, 200)
	require.Equal(t, 8, nextMetricsCount(f, "action_committed"))
	for _, outcome := range []string{"changes_requested", "accepted"} {
		ver, criteria := inboxHTTPDeliver(f, item, lead)
		p := path + "/reviews/" + str(ver, "review_id")
		review := f.get("c", p)
		decision := M{"outcome": outcome, "criterion_ids": criteria, "reason": nil}
		if outcome == "changes_requested" {
			decision["reason"] = "hidden-rework"
			decision["criterion_ids"] = criteria[:1]
		}
		body := M{"base": review["base"], "decision": decision}
		ticket, _ := f.ticket("c", "review.decide", M{"item_id": item, "review_id": ver["review_id"]}, str(review, "revision"), body)
		for i := range 2 {
			result := f.send("c", "POST", p+"/decision", body, str(ticket, "key"), str(review, "revision"), 200)
			require.Equal(t, i == 1, result["replayed"])
		}
		var diagnostic string
		require.NoError(t, f.p.QueryRow(ctx, `SELECT jsonb_build_object('effects',(SELECT jsonb_object_agg(kind,n)
		    FROM (SELECT kind,count(*) n FROM work_next_metric_events GROUP BY kind) e),'delta_us',
		    (SELECT extract(epoch FROM (e.created_at-q.closed_at))*1000000 FROM work_reviews q JOIN work_events e
		     ON e.item_id=q.item_id AND e.delivery_id=q.delivery_id AND e.kind='review.decide'
		     WHERE q.id=$1))::text`, ver["review_id"]).Scan(&diagnostic))
		require.Equal(t, 1, nextMetricsCount(f, outcome), "%s %s", outcome, diagnostic)
	}
	require.Equal(t, 12, nextMetricsCount(f, "action_committed"))
	require.Equal(t, 2, nextMetricsCount(f, "delivered"))
	second, own2 := inboxHTTPPublish(f, M{})
	f.act("a", "item.cancel", "/items/"+second+"/cancel", M{"item_id": second}, str(f.get("a", "/items/"+second), "revision"), M{"owner_term": own2, "reason_code": "changed_scope"}, 200)
	require.Equal(t, 1, nextMetricsCount(f, "canceled"))
	var raw string
	require.NoError(t, f.p.QueryRow(ctx, `SELECT jsonb_agg(e)::text FROM public.work_next_metric_events e`).Scan(&raw))
	for _, secret := range []string{item, owner, lead, f.users["a"], "synthetic-hidden", "hidden-rework", second, "核对通过"} {
		require.NotContains(t, raw, secret)
	}
	binary := filepath.Join(t.TempDir(), "work-metrics")
	build := exec.CommandContext(ctx, "go", "build", "-mod=readonly", "-o", binary, "./cmd/work-metrics")
	build.Dir = "../.."
	out, err := build.CombinedOutput()
	require.NoError(t, err, string(out))
	read := func() M {
		t.Helper()
		process := exec.CommandContext(ctx, binary, "next-report", window)
		process.Env = []string{"WORK_METRICS_DATABASE_URL=" + os.Getenv("WORK_NEXT_METRICS_TEST_DATABASE_URL")}
		var stdout, stderr bytes.Buffer
		process.Stdout, process.Stderr = &stdout, &stderr
		require.NoError(t, process.Run(), stderr.String())
		var report M
		require.NoError(t, json.Unmarshal(stdout.Bytes(), &report))
		for _, secret := range []string{item, owner, lead, window, f.users["a"], "synthetic-hidden", "hidden-rework", "核对通过", "occurrence", "item_alias"} {
			require.NotContains(t, stdout.String(), secret)
		}
		return report
	}
	report := read()
	require.Equal(t, "engineering", report["source"])
	require.Equal(t, false, report["authorized"])
	require.EqualValues(t, 2, report["items"])
	require.EqualValues(t, 12, report["actions"])
	require.EqualValues(t, 1, obj(report, "events")["accepted"])
	require.EqualValues(t, 1, obj(report, "events")["changes_requested"])
	require.EqualValues(t, 1, obj(report, "events")["canceled"])
	require.EqualValues(t, 12, obj(report, "handling")["n"])
	require.EqualValues(t, 0, obj(report, "pending")["count"])
	require.Nil(t, obj(report, "pending")["oldest_seconds"])
	require.Equal(t, "unavailable", report["read_probe"])
	t.Logf("dedicated PG16 + Core HTTP + work-metrics binary, items=%v actions=%v events=%v", report["items"], report["actions"], report["events"])
	_, err = f.p.Exec(ctx, "UPDATE work_items SET body_until=clock_timestamp() WHERE id=$1", item)
	require.NoError(t, err)
	current := read()
	require.EqualValues(t, 1, current["items"])
	require.EqualValues(t, 0, current["actions"])
	require.Greater(t, current["discarded"].(float64), 0.0)
	require.Equal(t, "partial", current["status"])
	require.NotContains(t, obj(current, "events"), "accepted")
}

func TestNextMetricsHTTPWithoutWindowAndDuringLoss(t *testing.T) {
	f := nextMetricsFixture(t)
	ctx := t.Context()
	old, _ := inboxHTTPPublish(f, M{})
	require.Zero(t, nextMetricsCount(f, "enrolled"))
	nextMetricsRegister(f)
	f.get("a", "/items/"+old)
	require.Zero(t, nextMetricsCount(f, "enrolled"))
	item, owner := inboxHTTPPublish(f, M{})
	tx, err := f.p.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(ctx, "LOCK TABLE public.work_next_metric_events IN ACCESS EXCLUSIVE MODE")
	require.NoError(t, err)
	timed, stop := context.WithTimeout(context.Background(), 2*time.Second)
	defer stop()
	done := make(chan struct{})
	go func() {
		select {
		case <-timed.Done():
			if timed.Err() == context.DeadlineExceeded {
				_ = tx.Rollback(context.Background())
			}
		case <-done:
		}
	}()
	path := "/items/" + item
	started := time.Now()
	f.act("a", "item.cancel", path+"/cancel", M{"item_id": item}, str(f.get("a", path), "revision"), M{"owner_term": owner, "reason_code": "changed_scope"}, 200)
	close(done)
	require.Less(t, time.Since(started), time.Second)
	require.NoError(t, tx.Rollback(ctx))
	require.Equal(t, 1, nextMetricsCount(f, "enrolled"))
	require.Zero(t, nextMetricsCount(f, "canceled"))
	var state string
	require.NoError(t, f.p.QueryRow(ctx, "SELECT state FROM work_items WHERE id=$1", item).Scan(&state))
	require.Equal(t, "canceled", state)
}

func TestNextMetricsHTTPRollbackRetryAndRetention(t *testing.T) {
	f := nextMetricsFixture(t)
	ctx := t.Context()
	window := nextMetricsRegister(f)
	key := uuid.NewString()
	tx, err := f.p.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	c := &command{tx: tx, ctx: ctx, cfg: f.cfg, actor: f.users["a"], epoch: 1, realm: "next", opRef: uuid.NewString(), kind: "desk.read"}
	require.NoError(t, c.loadMode("", false))
	start := c.now
	c.nextMetric("unknown_started", "regression", "", key, 1, start, time.Time{})
	c.nextMetricCommitted(M{"recorded": true})
	require.NoError(t, tx.Rollback(ctx))
	require.Zero(t, nextMetricsCount(f, "unknown_started"))
	require.Zero(t, nextMetricsCount(f, "read"))
	tx, err = f.p.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	c.tx = tx
	require.NoError(t, c.resample())
	c.nextMetric("unknown_started", "regression", "", key, 1, start, time.Time{})
	c.nextMetric("unknown_started", "regression", "", key, 1, c.now, time.Time{})
	c.nextMetric("unknown_resolved", "regression", "", key, 1, c.now, time.Time{})
	c.nextMetric("unknown_started", "regression", "", key, 2, c.now, time.Time{})
	c.nextMetric("next_action_ready", "tracking", "", key, 1, c.now, time.Time{})
	c.nextMetric("device_accepted", "push", "", key, 2, c.now, c.now)
	c.nextMetric("device_unknown", "push", "", key, 1, c.now, c.now.Add(500*time.Millisecond))
	c.nextMetricCommitted(M{"recorded": true})
	c.nextMetricCommitted(M{"recorded": true})
	require.NoError(t, tx.Commit(ctx))
	require.Equal(t, 2, nextMetricsCount(f, "unknown_started"))
	require.Equal(t, 1, nextMetricsCount(f, "unknown_resolved"))
	require.Equal(t, 1, nextMetricsCount(f, "read"))
	require.Zero(t, nextMetricsCount(f, "next_action_ready"))
	require.Zero(t, nextMetricsCount(f, "device_accepted"))
	require.Equal(t, 1, nextMetricsCount(f, "device_unknown"))
	require.Zero(t, nextMetricsCount(f, "action_committed"))
	var original time.Time
	require.NoError(t, f.p.QueryRow(ctx, `SELECT occurred_at FROM work_next_metric_events WHERE window_id=$1 AND generation=1 AND kind='unknown_started'`, window).Scan(&original))
	require.True(t, start.Equal(original))
	_, err = f.p.Exec(ctx, "SELECT pg_sleep(0.51)")
	require.NoError(t, err)
	require.NoError(t, NewHandler(f.p, f.cfg, nil).Tick(ctx))
	require.Equal(t, 0, nextMetricsCount(f, "device_unknown"))
	require.Equal(t, 2, nextMetricsCount(f, "unknown_started"))
}
