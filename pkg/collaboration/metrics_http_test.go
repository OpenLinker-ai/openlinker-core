package collaboration

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func metricsFixture(t *testing.T) *workFixture {
	t.Helper()
	dsn := os.Getenv("WORK_METRICS_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires dedicated PostgreSQL 16 via WORK_METRICS_TEST_DATABASE_URL")
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil || cfg.Database != "ol_v3_metrics" {
		t.Fatal("dedicated database required")
	}
	lock, err := pgx.ConnectConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal("dedicated database unavailable")
	}
	t.Cleanup(func() { _ = lock.Close(context.Background()) })
	_, err = lock.Exec(t.Context(), "SELECT pg_advisory_lock(118,5150)")
	require.NoError(t, err)
	t.Setenv("COLLABORATION_TEST_DATABASE_URL", dsn)
	f := fixtureWork(t)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		ids := []string{f.users["a"], f.users["b"], f.users["c"], f.users["d"]}
		var subjects []string
		require.NoError(t, f.p.QueryRow(ctx, "SELECT $1::uuid[] || ARRAY(SELECT id FROM work_items WHERE owner_id=ANY($1::uuid[]))", ids).Scan(&subjects))
		err := pgx.BeginFunc(ctx, f.p, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, "DELETE FROM work_limits WHERE subject=ANY($1::uuid[])", subjects); err != nil {
				return err
			}
			for _, sql := range []string{
				"DELETE FROM work_items WHERE owner_id=ANY($1::uuid[])",
				"DELETE FROM work_operations WHERE user_id=ANY($1::uuid[])",
				"DELETE FROM work_snapshots WHERE user_id=ANY($1::uuid[])",
				"DELETE FROM work_inbox_users WHERE user_id=ANY($1::uuid[])",
				"DELETE FROM users WHERE id=ANY($1::uuid[])",
				"DELETE FROM work_plan_principals WHERE user_id=ANY($1::uuid[])",
				"DELETE FROM work_invalidations WHERE user_id=ANY($1::uuid[])",
				"DELETE FROM work_accounts WHERE user_id=ANY($1::uuid[])",
			} {
				if _, e := tx.Exec(ctx, sql, ids); e != nil {
					return e
				}
			}
			return nil
		})
		require.NoError(t, err)
		var residual int
		require.NoError(t, f.p.QueryRow(ctx, "SELECT count(*) FROM work_limits WHERE subject=ANY($1::uuid[])", subjects).Scan(&residual))
		require.Zero(t, residual)
	})
	return f
}

func metricsSamples(f *workFixture, item string) map[string]int {
	f.t.Helper()
	rows, err := f.p.Query(f.t.Context(), "SELECT kind,cardinality(samples_us) FROM work_metric_waits WHERE item_id=$1", item)
	require.NoError(f.t, err)
	defer rows.Close()
	counts := map[string]int{}
	for rows.Next() {
		var kind string
		var count int
		require.NoError(f.t, rows.Scan(&kind, &count))
		counts[kind] = count
	}
	require.NoError(f.t, rows.Err())
	return counts
}

func TestMetricsHTTPPublicationAndOnlyMatchedActions(t *testing.T) {
	f := metricsFixture(t)
	ctx := t.Context()
	f.cfg.WorkExtensions = "consensus:on,files:finishing"
	f.cfg.WorkNoticesEnabled = true
	require.NoError(t, ChangeMode(ctx, f.p, f.cfg))
	f.cfg.WorkNoticesEnabled = false
	item, owner := inboxHTTPPublish(f, M{})
	checkPublication := func() {
		t.Helper()
		var scope string
		var features []string
		require.NoError(t, f.p.QueryRow(ctx, "SELECT pilot_scope,features FROM work_metric_publications WHERE item_id=$1", item).Scan(&scope, &features))
		require.Equal(t, "all", scope)
		require.ElementsMatch(t, []string{"items", "consensus", "files:finishing"}, features)
	}
	checkPublication()
	f.cfg.WorkExtensions = "consensus:on"
	require.NoError(t, ChangeMode(ctx, f.p, f.cfg))
	checkPublication()
	path := "/items/" + item
	require.Empty(t, metricsSamples(f, item))
	lead := inboxHTTPAppoint(f, item, owner, "L", "b")
	inboxHTTPAppoint(f, item, owner, "R1", "c")
	want := map[string]int{"fill_seat": 2, "verify_offer": 2, "accept_offer": 2}
	require.Equal(t, want, metricsSamples(f, item))
	for _, mode := range []string{"ask_owner", "record"} {
		q := f.act("b", "blocker.open", path+"/blockers", M{"item_id": item}, str(f.get("b", path), "revision"),
			M{"lead_term": lead, "kind": "material", "mode": mode, "text": "synthetic-private"}, 201)
		require.Equal(t, want, metricsSamples(f, item))
		target := M{"item_id": item, "blocker_id": q["blocker_id"]}
		at := path + "/blockers/" + str(q, "blocker_id")
		if mode == "ask_owner" {
			q = f.act("a", "blocker.answer", at+"/answer", target, str(q, "revision"), M{"owner_term": owner, "lead_term": lead, "blocker_version": q["version"], "text": "synthetic-private"}, 200)
			want["answer"]++
			want["check_answer"]++
		} else {
			want["follow_up"]++
		}
		f.act("b", "blocker.resolve", at+"/resolve", target, str(q, "revision"), M{"owner_term": owner, "lead_term": lead, "blocker_version": q["version"]}, 200)
		require.Equal(t, want, metricsSamples(f, item))
	}
	v1, criteria := inboxHTTPDeliver(f, item, lead)
	want["prepare"]++
	require.Equal(t, want, metricsSamples(f, item))
	qpath := path + "/reviews/" + str(v1, "review_id")
	r := f.get("c", qpath)
	input := M{"base": r["base"], "decision": M{"outcome": "changes_requested", "criterion_ids": criteria[:1], "reason": "synthetic-private"}}
	ticket, _ := f.ticket("c", "review.decide", M{"item_id": item, "review_id": v1["review_id"]}, str(r, "revision"), input)
	for n := 0; n < 2; n++ {
		out := f.send("c", "POST", qpath+"/decision", input, str(ticket, "key"), str(r, "revision"), 200)
		require.Equal(t, n == 1, out["replayed"])
	}
	want["review"]++
	require.Equal(t, want, metricsSamples(f, item))
	v2, _ := inboxHTTPDeliver(f, item, lead)
	want["revise"]++
	qpath = path + "/reviews/" + str(v2, "review_id")
	r = f.get("b", qpath)
	f.act("b", "review.withdraw", qpath+"/withdraw", M{"item_id": item, "review_id": v2["review_id"]}, str(r, "revision"), M{"base": r["base"]}, 200)
	require.Equal(t, want, metricsSamples(f, item))
	f.act("a", "item.cancel", path+"/cancel", M{"item_id": item}, str(f.get("a", path), "revision"), M{"owner_term": owner, "reason_code": "changed_scope"}, 200)
	require.Equal(t, want, metricsSamples(f, item))
	_, err := f.p.Exec(ctx, "UPDATE work_items SET body_until=clock_timestamp() WHERE id=$1", item)
	require.NoError(t, err)
	require.NoError(t, NewHandler(f.p, f.cfg, nil).Tick(ctx))
	require.Empty(t, metricsSamples(f, item))
	var n int
	require.NoError(t, f.p.QueryRow(ctx, "SELECT count(*) FROM work_metric_publications WHERE item_id=$1", item).Scan(&n))
	require.Zero(t, n)
}

func TestMetricsHTTPVotesUseIndividualProcessingTime(t *testing.T) {
	f := metricsFixture(t)
	ctx := t.Context()
	item, owner := inboxHTTPPublish(f, M{"review_mode": "unanimous", "reviewer_count": 2})
	lead := inboxHTTPAppoint(f, item, owner, "L", "b")
	inboxHTTPAppoint(f, item, owner, "R1", "c")
	inboxHTTPAppoint(f, item, owner, "R2", "d")
	delivered, criteria := inboxHTTPDeliver(f, item, lead)
	round := str(delivered, "round_id")
	path := "/items/" + item + "/rounds/" + round
	var want []int64
	for n, who := range []string{"c", "d"} {
		var since time.Time
		require.NoError(t, f.p.QueryRow(ctx, `UPDATE work_inbox_entries SET available_since=available_since-$3::int*interval '1 hour'
			WHERE item_id=$1 AND user_id=$2 AND kind='review' RETURNING available_since`, item, f.users[who], n+1).Scan(&since))
		base := f.get(who, path)
		vote := f.act(who, "round.vote", path+"/votes", M{"item_id": item, "round_id": round}, "V1", M{"base": base["base"], "decision": M{"outcome": "accepted", "criterion_ids": criteria, "reason": nil}}, 200)
		var end time.Time
		require.NoError(t, f.p.QueryRow(ctx, "SELECT created_at FROM review_votes WHERE id=$1", vote["vote_id"]).Scan(&end))
		want = append(want, end.Sub(since).Microseconds())
		var got []int64
		require.NoError(t, f.p.QueryRow(ctx, "SELECT samples_us FROM work_metric_waits WHERE item_id=$1 AND kind='review'", item).Scan(&got))
		require.Equal(t, want, got)
	}
}

func TestMetricsHTTPTakeDeclineOverflowAndRevocation(t *testing.T) {
	f := metricsFixture(t)
	ctx := t.Context()
	draft := f.act("a", "item.create", "/items", M{}, "", M{"create_id": nil, "draft": workTestDraft()}, 201)
	item := str(draft, "item_id")
	path := "/items/" + item
	detail := f.get("a", path)
	owner := str(detail["terms"].([]any)[0].(M), "term_id")
	f.act("a", "item.publish", path+"/publish", M{"item_id": item}, "J1",
		M{"owner_term": owner, "mode": "request", "policy": "assignable", "initial_reviewer": "pending", "brief_ref": detail["brief_ref"], "extensions": M{}}, 200)
	f.act("a", "seat.take", path+"/take-review", M{"item_id": item}, "J2", M{"owner_term": owner, "slot": "R1", "reason_code": "owner_take", "close_offer": nil}, 200)
	require.Equal(t, map[string]int{"fill_seat": 1}, metricsSamples(f, item))
	_, err := f.p.Exec(ctx, "UPDATE work_metric_waits SET samples_us=array_fill(1::bigint,ARRAY[128]) WHERE item_id=$1", item)
	require.NoError(t, err)
	off := inboxHTTPVerify(f, item, owner, "L", "b")
	f.act("b", "offer.decline", "/offers/"+str(off, "offer_id")+"/decline", M{"offer_id": off["offer_id"]}, "F3", M{}, 200)
	var omitted int
	require.NoError(t, f.p.QueryRow(ctx, "SELECT omitted FROM work_metric_waits WHERE item_id=$1 AND kind='fill_seat'", item).Scan(&omitted))
	require.Equal(t, 1, omitted)
	want := map[string]int{"fill_seat": 128, "verify_offer": 1, "accept_offer": 1}
	require.Equal(t, want, metricsSamples(f, item))
	_, err = f.p.Exec(ctx, "UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", f.users["a"])
	require.NoError(t, err)
	require.NoError(t, NewHandler(f.p, f.cfg, nil).Tick(ctx))
	require.Equal(t, want, metricsSamples(f, item))
}

func TestMetricsHTTPMismatchedEntryAndRollback(t *testing.T) {
	f := metricsFixture(t)
	ctx := t.Context()
	itemID, owner := inboxHTTPPublish(f, M{})
	result, err := f.p.Exec(ctx, `WITH old AS (
		DELETE FROM work_inbox_entries WHERE item_id=$1 AND kind='fill_seat' AND slot='L'
		RETURNING item_id,user_id,epoch,slot,kind,term_id,available_since,due_at
	)
	INSERT INTO work_inbox_entries(item_id,user_id,epoch,slot,kind,term_id,available_since,due_at,source_id)
	SELECT item_id,user_id,epoch,slot,kind,term_id,available_since,due_at,gen_random_uuid() FROM old`, itemID)
	require.NoError(t, err)
	require.EqualValues(t, 1, result.RowsAffected())
	off := inboxHTTPVerify(f, itemID, owner, "L", "b")
	require.Equal(t, map[string]int{"verify_offer": 1}, metricsSamples(f, itemID))
	offer := str(off, "offer_id")
	_, err = f.p.Exec(ctx, "UPDATE work_inbox_entries SET available_since=hard_until-interval '1 minute' WHERE item_id=$1 AND kind='accept_offer'", itemID)
	require.NoError(t, err)
	f.act("b", "offer.decline", "/offers/"+offer+"/decline", M{"offer_id": offer}, "F3", M{}, 200)
	require.Equal(t, map[string]int{"verify_offer": 1}, metricsSamples(f, itemID))
	tx, err := f.p.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(ctx, "ALTER TABLE public.work_metric_publications RENAME TO metrics_absent")
	require.NoError(t, err)
	c := &command{ctx: ctx, tx: tx, mode: "on", actor: f.users["a"], epoch: 1, kind: "item.publish", itemID: itemID, termID: owner, metadata: M{"item_id": itemID}, now: time.Now().UTC()}
	require.NoError(t, metricsBeforeChange(c, &item{ID: itemID, OwnerID: c.actor}, "item.publish"))
	require.NoError(t, tx.Rollback(ctx))
	require.Equal(t, map[string]int{"verify_offer": 1}, metricsSamples(f, itemID))
}

func TestMetricsHTTPChildPublicationAndScope(t *testing.T) {
	f := metricsFixture(t)
	ctx := t.Context()
	f.cfg.WorkExtensions = "parts:on"
	require.NoError(t, ChangeMode(ctx, f.p, f.cfg))
	item, owner := inboxHTTPPublish(f, M{})
	lead := inboxHTTPAppoint(f, item, owner, "L", "b")
	path := "/items/" + item
	area := f.get("b", path)
	criterion := obj(area, "brief")["criteria"].([]any)[0].(M)["id"]
	part := f.act("b", "part.create", path+"/parts", M{"item_id": item}, str(area, "revision"), M{"lead_term": lead, "criterion_ids": []any{criterion}, "requirement": "synthetic"}, 201)
	_, err := f.p.Exec(ctx, "UPDATE work_accounts SET pilot=false,eligible=false WHERE user_id=$1", f.users["d"])
	require.NoError(t, err)
	child := f.act("b", "part.child", path+"/parts/"+str(part, "part_id")+"/children", M{"item_id": item, "part_id": part["part_id"]}, str(f.get("b", path), "revision"),
		M{"lead_term": lead, "generation": 1, "draft": workTestDraft(), "purpose": "synthetic", "accept_dual_role": true}, 201)
	var distinct bool
	require.NoError(t, f.p.QueryRow(ctx, `SELECT a.pilot_generation<b.pilot_generation AND a.pilot_scope='all' AND b.pilot_scope='exceptions'
		AND a.features=b.features FROM work_metric_publications a, work_metric_publications b WHERE a.item_id=$1 AND b.item_id=$2`, item, child["child_id"]).Scan(&distinct))
	require.True(t, distinct)
}
