package collaboration_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/stretchr/testify/require"
)

func inboxReviewFile(t *testing.T, seats int) (*filesHTTP, filesHTTPItem, filesJSON, string, func()) {
	t.Helper()
	t.Setenv("WORK_NOTICES_ENABLED", "true")
	f, approach := filesClockFixture(t)
	cfg, err := config.Load()
	require.NoError(t, err)
	require.NoError(t, collaboration.ChangeMode(t.Context(), f.p, cfg))
	i := f.item(seats)
	file := f.upload(i, "review.txt")
	id := file["file_id"].(string)
	i.draft["extensions"] = filesJSON{"files": []any{file}}
	d := f.submit(i, f.preview(i), 201)
	return f, i, d, id, func() {
		t.Helper()
		approach(id)
		_, err := f.p.Exec(t.Context(), "UPDATE offsets SET delta=delta+interval '3 seconds'")
		require.NoError(t, err)
	}
}

func inboxFileAction(t *testing.T, f *filesHTTP, actor int) filesJSON {
	t.Helper()
	page := f.read(actor, "/actions", 200)
	require.EqualValues(t, 1, page["visible_actions"])
	return page["items"].([]any)[0].(filesJSON)["actions"].([]any)[0].(filesJSON)
}

func TestInboxHTTPExpiredReviewFileBeforeSweep(t *testing.T) {
	f, i, d, id, expire := inboxReviewFile(t, 2)
	require.NoError(t, f.handler.Tick(t.Context()))
	review := inboxFileAction(t, f, 1)
	require.Equal(t, []any{"round.vote"}, review["allowed_actions"])
	var expires time.Time
	require.NoError(t, f.p.QueryRow(t.Context(), "SELECT expires_at FROM work_files WHERE id=$1", id).Scan(&expires))
	_, err := f.p.Exec(t.Context(), "UPDATE offsets SET delta=($1::timestamptz-pg_catalog.clock_timestamp()-interval '1 minute')", expires)
	require.NoError(t, err)
	f.windows[1] = f.read(1, "/capabilities", 200)["intent_window"].(string)
	page := f.read(1, "/notices?kind=ordinary", 200)
	require.Len(t, page["items"], 1)
	notice := page["items"].([]any)[0].(filesJSON)["notice_id"].(string)
	path := "/notices/" + notice
	require.Equal(t, d["round_id"], f.read(1, path+"/target", 200)["round_id"])
	single := f.ticket(1, "notice.read", filesJSON{"notice_id": notice}, "N1", filesJSON{})
	ref := fmt.Sprintf("N%.0f", page["snapshot_version"])
	input := filesJSON{"scope": "filtered", "snapshot_ref": page["snapshot_ref"], "page_ref": nil}
	batch := f.ticket(1, "notice.range", filesJSON{}, ref, input)
	expire()
	f.read(1, path+"/target", 404)
	f.read(1, path, 404)
	f.read(1, "/preferences/"+review["action_id"].(string), 404)
	after := f.read(1, "/notices?kind=ordinary", 200)
	require.Empty(t, after["items"])
	require.Equal(t, page["notice_unread"].(float64)-1, after["notice_unread"])
	f.decode(f.request(1, 1, "POST", path+"/read", filesJSON{}, single["key"].(string), "N1"), 404)
	f.decode(f.request(1, 1, "POST", "/notices/read-through", input, batch["key"].(string), ref), 200)
	var untouched bool
	require.NoError(t, f.p.QueryRow(t.Context(), "SELECT read_at IS NULL FROM work_notices WHERE id=$1", notice).Scan(&untouched))
	require.True(t, untouched)
	prepare := inboxFileAction(t, f, 0)
	require.Equal(t, "prepare", prepare["kind"])
	require.Equal(t, expires.UTC().Format(time.RFC3339Nano), prepare["available_since"])
	for _, actor := range []int{1, 2} {
		require.Empty(t, f.read(actor, "/actions", 200)["items"])
	}
	f.read(1, i.path+"/rounds/"+d["round_id"].(string), 200)
	require.Equal(t, prepare, inboxFileAction(t, f, 0))
}

func TestInboxHTTPMissingReviewFileBeforeDispatch(t *testing.T) {
	f, i, _, id, _ := inboxReviewFile(t, 1)
	var lost time.Time
	require.NoError(t, f.p.QueryRow(t.Context(), "UPDATE work_files SET availability='missing' WHERE id=$1 RETURNING unavailable_at", id).Scan(&lost))
	_, err := f.p.Exec(t.Context(), `UPDATE work_file_erasure SET next_at=clock_timestamp()+interval '1 hour'
		WHERE locator=(SELECT object_id FROM work_files WHERE id=$1)`, id)
	require.NoError(t, err)
	require.NoError(t, f.handler.Tick(t.Context()))
	var pending bool
	var sent int
	require.NoError(t, f.p.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM work_reviews WHERE item_id=$1 AND status='pending'),
		(SELECT count(*) FROM work_notices n JOIN work_inbox_entries e ON e.id=n.entry_id WHERE e.item_id=$1 AND e.kind='review')`, i.id).Scan(&pending, &sent))
	require.True(t, pending)
	require.Zero(t, sent)
	require.Empty(t, f.read(1, "/notices?kind=ordinary", 200)["items"])
	prepare := inboxFileAction(t, f, 0)
	require.Equal(t, "prepare", prepare["kind"])
	require.Equal(t, lost.UTC().Format(time.RFC3339Nano), prepare["available_since"])
}

func TestInboxHTTPUnknownReviewFilePausesDecision(t *testing.T) {
	f, _, _, id, _ := inboxReviewFile(t, 1)
	before := inboxFileAction(t, f, 1)
	require.Equal(t, []any{"review.decide"}, before["allowed_actions"])
	f.report(id, "unknown")
	paused := inboxFileAction(t, f, 1)
	require.Equal(t, before["action_id"], paused["action_id"])
	require.Empty(t, paused["allowed_actions"])
	require.Empty(t, f.read(0, "/actions", 200)["items"])
	f.report(id, "available")
	require.Equal(t, before, inboxFileAction(t, f, 1))
}

func TestInboxHTTPRestrictedFilesReplicaLeavesReviewPending(t *testing.T) {
	f, _, _, _, _ := inboxReviewFile(t, 1)
	action := inboxFileAction(t, f, 1)
	narrow, err := config.Load()
	require.NoError(t, err)
	narrow.WorkExtensions = "consensus:on"
	require.NoError(t, collaboration.NewHandler(f.p, narrow, nil).Tick(t.Context()))
	var available bool
	require.NoError(t, f.p.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM work_outbox
		WHERE entry_id=$1 AND completed_at IS NULL AND claim_ref IS NULL AND run_at<=clock_timestamp())`, action["action_id"]).Scan(&available))
	require.True(t, available)
	require.Empty(t, f.read(1, "/notices?kind=ordinary", 200)["items"])
	for range 2 {
		require.NoError(t, f.handler.Tick(t.Context()))
		require.Len(t, f.read(1, "/notices?kind=ordinary", 200)["items"], 1)
	}
}

func TestInboxHTTPAcceptedReviewRetainsReceiptWhenFileExpires(t *testing.T) {
	f, i, d, _, expire := inboxReviewFile(t, 1)
	path := i.path + "/reviews/" + d["review_id"].(string)
	q := f.read(1, path, 200)
	f.post(1, "review.decide", path+"/decision", filesJSON{"item_id": i.id, "review_id": d["review_id"]}, q["revision"].(string),
		filesJSON{"base": q["base"], "decision": filesJSON{"outcome": "accepted", "criterion_ids": []any{i.criterion}, "reason": nil}}, 200)
	require.NoError(t, f.handler.Tick(t.Context()))
	page := f.read(1, "/notices?kind=accepted", 200)
	require.Len(t, page["items"], 1)
	receipt := page["items"].([]any)[0].(filesJSON)
	expire()
	require.Empty(t, f.read(0, "/actions", 200)["items"])
	require.Empty(t, f.read(1, "/actions", 200)["items"])
	require.Equal(t, page["items"], f.read(1, "/notices?kind=accepted", 200)["items"])
	target := f.read(1, "/notices/"+receipt["notice_id"].(string)+"/target", 200)
	require.Equal(t, d["delivery_id"], target["delivery_id"])
}
