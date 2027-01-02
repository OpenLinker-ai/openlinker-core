package collaboration

import (
	"net/url"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func lifecycleCreate(t *testing.T, f *workFixture, title string) (string, string, string) {
	t.Helper()
	draft := workTestDraft()
	draft["title"] = title
	input := M{"create_id": nil, "draft": draft}
	ticket, _ := f.ticket("a", "item.create", M{}, "", input)
	input["create_id"] = ticket["create_id"]
	result := f.send("a", "POST", "/items", input, str(ticket, "key"), "", 201)
	return str(obj(result, "result"), "item_id"), str(ticket, "create_id"), str(ticket, "op_ref")
}

func lifecyclePublishInput(t *testing.T, f *workFixture, item string) M {
	t.Helper()
	detail := f.get("a", "/items/"+item)
	owner := str(detail["terms"].([]any)[0].(M), "term_id")
	return M{"owner_term": owner, "mode": "request", "policy": "independent", "initial_reviewer": "pending", "brief_ref": detail["brief_ref"], "extensions": M{}}
}

func TestWorkCreationIdentitySurvivesTicketExpiry(t *testing.T) {
	f := fixtureWork(t)
	ctx := t.Context()
	for _, initial := range []string{"alpha", "beta"} {
		t.Run(initial, func(t *testing.T) {
			item, creation, op := lifecycleCreate(t, f, initial)
			target, path := M{"item_id": item}, "/items/"+item
			_, err := f.p.Exec(ctx, "UPDATE work_items SET created_at=clock_timestamp()-interval '480 hours',draft_until=clock_timestamp()+interval '240 hours' WHERE id=$1", item)
			require.NoError(t, err)
			draft := workTestDraft()
			draft["title"] = "same"
			f.act("a", "item.edit", path, target, "J1", M{"draft": draft}, 200)
			for _, stmt := range []string{
				"UPDATE work_creations SET created_at=clock_timestamp()-interval '744 hours',deadline=clock_timestamp()-interval '24 hours' WHERE item_id=$1",
				"UPDATE work_items SET created_at=clock_timestamp()-interval '744 hours',updated_at=clock_timestamp()-interval '264 hours',draft_until=clock_timestamp()+interval '456 hours' WHERE id=$1",
				"UPDATE work_operations SET issued_at=clock_timestamp()-interval '744 hours',admit_until=clock_timestamp()-interval '720 hours',retain_until=clock_timestamp()-interval '24 hours' WHERE item_id=$1 AND kind='item.create'",
			} {
				_, err := f.p.Exec(ctx, stmt, item)
				require.NoError(t, err)
			}
			require.NoError(t, NewHandler(f.p, f.cfg, nil).Tick(ctx))
			f.send("a", "GET", "/operations/"+op, nil, "", "", 404)
			again := workTestDraft()
			again["title"] = "alpha"
			input := M{"create_id": creation, "draft": again}
			if initial == "alpha" {
				located := f.act("a", "item.create", "/items", M{}, "", input, 200)
				require.Equal(t, M{"outcome": "located", "item_id": item, "revision": "J2"}, located)
			} else {
				rejected := f.act("a", "item.create", "/items", M{}, "", input, 409)
				require.Contains(t, string(canonical(rejected)), "creation_mismatch")
			}
			require.Equal(t, "same", obj(f.get("a", path), "brief")["title"])
			var n int
			require.NoError(t, f.p.QueryRow(ctx, "SELECT count(*) FROM work_creations WHERE user_id=$1 AND item_id=$2 AND initial_fingerprint IS NOT NULL", f.users["a"], item).Scan(&n))
			require.Equal(t, 1, n)
			require.Len(t, list(f.get("a", "/creations?create_id="+creation), "items"), 1)
			require.Empty(t, list(f.get("b", "/creations?create_id="+creation), "items"))
		})
	}
	var n int
	require.NoError(t, f.p.QueryRow(ctx, "SELECT count(*) FROM work_items WHERE owner_id=$1", f.users["a"]).Scan(&n))
	require.Equal(t, 2, n)
}

func TestWorkClosedCreationCannotBeProbedOrReused(t *testing.T) {
	f := fixtureWork(t)
	ctx := t.Context()
	item, creation, _ := lifecycleCreate(t, f, "original")
	path := "/items/" + item
	info := lifecyclePublishInput(t, f, item)
	f.act("a", "item.cancel", path+"/cancel", M{"item_id": item}, "J1", M{"owner_term": info["owner_term"], "reason_code": "abandon"}, 200)
	for _, title := range []string{"original", "different"} {
		draft := workTestDraft()
		draft["title"] = title
		result := f.act("a", "item.create", "/items", M{}, "", M{"create_id": creation, "draft": draft}, 409)
		require.Contains(t, string(canonical(result)), "creation_closed")
		require.NotContains(t, string(canonical(result)), item)
	}
	check := func(who, key string) {
		t.Helper()
		w := str(f.get(who, "/capabilities"), "intent_window")
		f.send(who, "POST", "/operations", M{"intent_id": w + "." + uuid.NewString(), "schema": 1, "kind": "item.create", "condition": nil, "target": M{}, "input": M{"create_id": key, "draft": workTestDraft()}}, "", "", 404)
	}
	check("b", creation)
	check("a", uuid.NewString())
	var protected bool
	require.NoError(t, f.p.QueryRow(ctx, "SELECT initial_fingerprint IS NULL FROM work_creations WHERE create_id=$1", creation).Scan(&protected))
	require.True(t, protected)
	_, err := f.p.Exec(ctx, "UPDATE work_items SET hold_until=clock_timestamp() WHERE id=$1", item)
	require.NoError(t, err)
	require.NoError(t, NewHandler(f.p, f.cfg, nil).Tick(ctx))
	check("a", creation)
	var remaining int
	require.NoError(t, f.p.QueryRow(ctx, "SELECT count(*) FROM work_creations WHERE create_id=$1", creation).Scan(&remaining))
	require.Zero(t, remaining)
}

func TestWorkDraftDeadlineBeforeSweep(t *testing.T) {
	for _, action := range []string{"publish-before", "publish-expired", "edit-expired"} {
		t.Run(action, func(t *testing.T) {
			f := fixtureWork(t)
			ctx := t.Context()
			item, _, _ := lifecycleCreate(t, f, "三仓巡检")
			path, target := "/items/"+item, M{"item_id": item}
			var deadline time.Time
			err := f.p.QueryRow(ctx, "UPDATE work_items SET draft_until=clock_timestamp()+interval '120 seconds' WHERE id=$1 RETURNING draft_until", item).Scan(&deadline)
			require.NoError(t, err)
			same := M{"draft": workTestDraft()}
			noChange, _ := f.ticket("a", "item.edit", target, "J1", same)
			for _, retry := range []bool{false, true} {
				saved := f.send("a", "PATCH", path, same, str(noChange, "key"), "J1", 200)
				require.Equal(t, retry, saved["replayed"])
				require.Equal(t, false, obj(saved, "result")["changed"])
				var actual time.Time
				require.NoError(t, f.p.QueryRow(ctx, "SELECT draft_until FROM work_items WHERE id=$1", item).Scan(&actual))
				require.True(t, actual.Equal(deadline))
			}
			publish := lifecyclePublishInput(t, f, item)
			send, _ := f.ticket("a", "item.publish", target, "J1", publish)
			if action == "publish-before" {
				f.send("a", "POST", path+"/publish", publish, str(send, "key"), "J1", 200)
				require.Equal(t, "open", f.get("a", path)["state"])
				return
			}
			changed := workTestDraft()
			changed["title"] = "late edit"
			edit := M{"draft": changed}
			late, _ := f.ticket("a", "item.edit", target, "J1", edit)
			_, err = f.p.Exec(ctx, "UPDATE work_items SET draft_until=clock_timestamp() WHERE id=$1", item)
			require.NoError(t, err)
			if action == "publish-expired" {
				f.send("a", "POST", path+"/publish", publish, str(send, "key"), "J1", 404)
			} else {
				f.send("a", "PATCH", path, edit, str(late, "key"), "J1", 404)
			}
			var canceled bool
			require.NoError(t, f.p.QueryRow(ctx, `SELECT state='canceled' AND brief IS NULL AND published_at IS NULL AND closure='abandoned'
                AND closed_at=draft_until AND body_until=draft_until AND cleared_at IS NOT NULL FROM work_items WHERE id=$1`, item).Scan(&canceled))
			require.True(t, canceled)
		})
	}
}

func TestWorkRecentTicketLookupBeyondFirstPage(t *testing.T) {
	f := fixtureWork(t)
	item, _, _ := lifecycleCreate(t, f, "locate")
	code := str(f.get("a", "/items/"+item), "item_code")
	edit := M{"draft": workTestDraft()}
	ticket, issued := f.ticket("a", "item.edit", M{"item_id": item}, "J1", edit)
	key, op := str(ticket, "key"), str(ticket, "op_ref")
	for range 21 {
		f.ticket("a", "item.create", M{}, "", M{"create_id": nil, "draft": workTestDraft()})
	}
	first := f.get("a", "/operations?recent=1")
	require.Len(t, list(first, "items"), 20)
	require.NotContains(t, string(canonical(first)), op)
	next := f.get("a", "/operations?recent=1&cursor="+url.QueryEscape(str(first, "next_cursor")))
	require.Contains(t, string(canonical(next)), op)
	for _, filter := range []string{"op_ref=" + op, "item_code=" + code + "&kind=item.edit", "intent_id=" + url.QueryEscape(str(ticket, "intent_id"))} {
		rows := list(f.get("a", "/operations?recent=1&"+filter), "items")
		require.Len(t, rows, 1)
		require.Equal(t, op, rows[0].(M)["op_ref"])
		require.NotContains(t, string(canonical(rows)), key)
		require.Empty(t, list(f.get("b", "/operations?recent=1&"+filter), "items"))
	}
	recovered := f.send("a", "POST", "/operations", issued, "", "", 200)
	require.Equal(t, op, recovered["op_ref"])
	require.NotContains(t, recovered, "key")
	require.Equal(t, "closed_unused", f.send("a", "POST", "/operations/"+op+"/settle", M{}, "", "", 200)["state"])
	f.send("a", "PATCH", "/items/"+item, edit, key, "J1", 409)
	var remaining int
	require.NoError(t, f.p.QueryRow(t.Context(), "SELECT count(*) FROM work_operations WHERE user_id=$1 AND state='open'", f.users["a"]).Scan(&remaining))
	require.Equal(t, 21, remaining)
}

func TestWorkCreationDeploymentMismatchHidesLiveIdentity(t *testing.T) {
	f := fixtureWork(t)
	item, creation, ref := lifecycleCreate(t, f, "private title")
	draft := workTestDraft()
	draft["title"] = "private title"
	input := M{"create_id": creation, "draft": draft}
	ticket, issue := f.ticket("a", "item.create", M{}, "", input)
	f.cfg.WorkDeploymentID = uuid.NewString()
	for _, path := range []string{"/creations?create_id=" + creation, "/operations/" + ref, "/items/" + item} {
		got := f.send("a", "GET", path, nil, "", "", 503)
		for _, hidden := range []string{item, "private title", creation, ref} {
			require.NotContains(t, string(canonical(got)), hidden)
		}
	}
	f.send("a", "POST", "/operations", issue, "", "", 503)
	f.send("a", "POST", "/items", input, str(ticket, "key"), "", 503)
	f.cfg.WorkDeploymentID = ""
	located := f.send("a", "POST", "/items", input, str(ticket, "key"), "", 200)
	require.Equal(t, M{"outcome": "located", "item_id": item, "revision": "J1"}, obj(located, "result"))
	var n int
	require.NoError(t, f.p.QueryRow(t.Context(), "SELECT count(*) FROM work_items WHERE owner_id=$1", f.users["a"]).Scan(&n))
	require.Equal(t, 1, n)
}

func TestWorkCreationOfPublishedItemOnlyLocates(t *testing.T) {
	f := fixtureWork(t)
	item, creation, ref := lifecycleCreate(t, f, "published")
	path := "/items/" + item
	publish := lifecyclePublishInput(t, f, item)
	f.act("a", "item.publish", path+"/publish", M{"item_id": item}, "J1", publish, 200)
	before := f.get("a", path)
	draft := workTestDraft()
	draft["title"] = "published"
	input := M{"create_id": creation, "draft": draft}
	for range 2 {
		located := f.act("a", "item.create", "/items", M{}, "", input, 200)
		require.Equal(t, M{"outcome": "located", "item_id": item, "revision": "J2"}, located)
		require.Equal(t, "committed", f.get("a", "/operations/"+ref)["state"])
	}
	after := f.get("a", path)
	for _, field := range []string{"state", "revision", "brief_ref", "brief", "terms"} {
		require.Contains(t, before, field)
		require.Equal(t, before[field], after[field])
	}
	var items, creations int
	require.NoError(t, f.p.QueryRow(t.Context(), "SELECT (SELECT count(*) FROM work_items WHERE owner_id=$1), (SELECT count(*) FROM work_creations WHERE user_id=$1)", f.users["a"]).Scan(&items, &creations))
	require.Equal(t, 1, items)
	require.Equal(t, 1, creations)
}
