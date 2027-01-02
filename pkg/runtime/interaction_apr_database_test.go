package runtime_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func aprSQL(t *testing.T, f *interactionFixture, s string, args ...any) {
	t.Helper()
	_, err := f.pool.Exec(t.Context(), s, args...)
	require.NoError(t, err)
}

func aprCount(t *testing.T, f *interactionFixture, s string, args ...any) int {
	t.Helper()
	var count int
	require.NoError(t, f.pool.QueryRow(t.Context(), s, args...).Scan(&count))
	return count
}

func aprMigration(t *testing.T, direction string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", "migrations", "121_interaction_receipts."+direction+".sql"))
	require.NoError(t, err)
	inside, ok := strings.CutPrefix(strings.TrimSpace(string(b)), "BEGIN;")
	require.True(t, ok)
	inside, ok = strings.CutSuffix(inside, "COMMIT;")
	require.True(t, ok)
	return inside
}

func TestInteractionAPRReceiptMigration(t *testing.T) {
	f, h, token := aprNew(t)
	ctx := t.Context()
	up, down := aprMigration(t, "up"), aprMigration(t, "down")
	tx, err := f.pool.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(ctx)
	for _, sql := range []string{down, up, down, up} {
		_, err = tx.Exec(ctx, sql)
		require.NoError(t, err)
	}
	_, err = tx.Exec(ctx, up)
	require.Error(t, err)
	require.NoError(t, tx.Rollback(ctx))
	_, _, d := aprSubmit(t, f, h)
	path := "/" + d["id"].(string)
	h.web(token, "POST", path+"/answer", aprAnswer(d, "approve"), 200)
	require.Equal(t, 1, aprCount(t, f, `SELECT count(*) FROM interaction_receipts r JOIN work_mode w ON w.deployment=r.deployment
 WHERE request_ref=$1 AND actor_id=$2 AND actor_generation=1 AND kind='approval' AND retain_until>decided_at AND retain_until<=decided_at+interval '720 hours'`, d["id"], f.owner))
	require.Zero(t, aprCount(t, f, `SELECT count(*) FROM information_schema.columns WHERE table_schema='public' AND table_name='interaction_receipts'
 AND column_name NOT IN ('request_ref','actor_id','actor_generation','deployment','kind','decision','decided_at','ack_state','retain_until')`))
	for _, sql := range []string{
		`UPDATE interaction_receipts SET actor_id=gen_random_uuid()`,
		`UPDATE interaction_receipts SET decision='deny'`,
		`UPDATE interaction_receipts SET actor_generation=actor_generation+1`,
		`UPDATE interaction_receipts SET ack_state='delivered'`,
		`UPDATE interaction_receipts SET retain_until=decided_at+interval '721 hours'`,
		`UPDATE interaction_requests SET decision='deny'`,
		`INSERT INTO interaction_receipts SELECT * FROM interaction_receipts`,
	} {
		_, err = f.pool.Exec(ctx, sql)
		require.Error(t, err, sql)
	}
	tx, err = f.pool.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, down)
	require.ErrorContains(t, err, "cannot remove interaction receipt")
	require.NoError(t, tx.Rollback(ctx))
	aprVerifyReceipt(t, h.web(token, "GET", path+"/receipt", nil, 200), d["id"].(string), "approval", "approve", "pending", "unknown")
	t.Log("C01 down/up repeated on empty receipt catalog; nonempty downgrade refused; original decision unchanged")
}

func TestInteractionAPRAtomicityAndRecovery(t *testing.T) {
	f, h, token := aprNew(t)
	msg, wire, d := aprSubmit(t, f, h)
	path := "/" + d["id"].(string)
	answer := aprAnswer(d, "approve")
	ctx := t.Context()
	aprSQL(t, f, `CREATE FUNCTION public.apr_injected_failure() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN RAISE EXCEPTION 'injected receipt failure'; END $$;
CREATE TRIGGER apr_injected_failure BEFORE INSERT OR UPDATE ON interaction_receipts FOR EACH ROW EXECUTE FUNCTION public.apr_injected_failure()`)
	t.Cleanup(func() {
		_, err := f.pool.Exec(context.Background(), `DROP TRIGGER IF EXISTS apr_injected_failure ON interaction_receipts;
DROP FUNCTION IF EXISTS public.apr_injected_failure()`)
		require.NoError(t, err)
	})
	check := func(status string, receipts int) {
		t.Helper()
		require.Equal(t, 1, aprCount(t, f, `SELECT count(*) FROM interaction_requests WHERE id=$1 AND status=$2`, d["id"], status))
		require.Equal(t, receipts, aprCount(t, f, `SELECT count(*) FROM interaction_receipts WHERE request_ref=$1`, d["id"]))
	}
	reject := func() {
		t.Helper()
		resp := h.send(h.request(token, "POST", aprRoot+path+"/answer", answer))
		require.Contains(t, []int{500, 503}, resp.code)
		require.NotContains(t, string(resp.data), "injected")
		check("pending", 0)
	}
	reject()
	aprSQL(t, f, `CREATE OR REPLACE FUNCTION public.apr_injected_failure() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN RETURN NULL; END $$`)
	reject()
	aprSQL(t, f, `DROP TRIGGER apr_injected_failure ON interaction_receipts`)
	aprSQL(t, f, `CREATE TRIGGER apr_injected_failure BEFORE UPDATE ON interaction_requests FOR EACH ROW EXECUTE FUNCTION public.apr_injected_failure()`)
	suppressed := h.send(h.request(token, "POST", aprRoot+path+"/answer", answer))
	aprSQL(t, f, `DROP TRIGGER apr_injected_failure ON interaction_requests`)
	require.Contains(t, []int{409, 503}, suppressed.code)
	check("pending", 0)
	h.web(token, "POST", path+"/answer", answer, 200)
	check("answered", 1)
	aprSQL(t, f, `CREATE OR REPLACE FUNCTION public.apr_injected_failure() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN RAISE EXCEPTION 'injected receipt failure'; END $$;
CREATE TRIGGER apr_injected_failure BEFORE UPDATE ON interaction_receipts FOR EACH ROW EXECUTE FUNCTION public.apr_injected_failure()`)
	h.worker(f, interactionPoll(msg, wire, "ack"), 503)
	check("answered", 1)
	aprVerifyReceipt(t, h.web(token, "GET", path+"/receipt", nil, 200), d["id"].(string), "approval", "approve", "pending", "unknown")
	aprSQL(t, f, `DROP TRIGGER apr_injected_failure ON interaction_receipts`)
	h.worker(f, interactionPoll(msg, wire, "ack"), 200)
	check("execution_unknown", 1)
	_, err := f.pool.Exec(ctx, `UPDATE interaction_receipts SET ack_state='pending' WHERE request_ref=$1`, d["id"])
	require.Error(t, err)
	aprVerifyReceipt(t, h.web(token, "GET", path+"/receipt", nil, 200), d["id"].(string), "approval", "approve", "delivered", "unknown")
	var missing int
	tx, err := f.pool.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(ctx)
	query := `SELECT count(*) FROM interaction_requests i CROSS JOIN interaction_receipt_control c LEFT JOIN interaction_receipts x ON x.request_ref=i.id
WHERE i.answered_at>=c.installed_at AND i.answered_at>clock_timestamp()-interval '720 hours' AND (x.request_ref IS NULL OR x.deployment<>c.deployment OR x.actor_id<>i.actor_id OR x.decided_at<>i.answered_at OR x.decision<>CASE WHEN i.decision='answer' THEN 'responded' ELSE i.decision END OR (i.acknowledged_at IS NOT NULL)<>(x.ack_state='delivered'))`
	require.NoError(t, tx.QueryRow(ctx, query).Scan(&missing))
	require.Zero(t, missing)
	_, err = tx.Exec(ctx, `TRUNCATE interaction_receipts`)
	require.NoError(t, err)
	require.NoError(t, tx.QueryRow(ctx, query).Scan(&missing))
	require.Equal(t, 1, missing)
	require.NoError(t, tx.Rollback(ctx))
	check("execution_unknown", 1)
	t.Log("C02 C06 Z08 insert fault, suppressed receipt, suppressed answer, ACK failure and missing evidence all detected")
}

func TestInteractionAPRBodyCleanupAndRetention(t *testing.T) {
	f, h, _ := aprNew(t)
	msg := f.submit(interactionQuestion())
	wire := h.worker(f, msg, 200)
	d := f.pending(f.caller)[0].(aprJSON)
	ref := d["id"].(string)
	path := "/" + ref
	token := presenceJWT(t, f.caller)
	h.web(token, "POST", path+"/answer", aprAnswer(d, "answer"), 200)
	_, err := f.pool.Exec(t.Context(), `UPDATE interaction_requests SET answer=NULL WHERE id=$1`, ref)
	require.Error(t, err)
	h.worker(f, interactionPoll(msg, wire, "ack"), 200)
	aprSQL(t, f, `UPDATE interaction_requests SET deadline=clock_timestamp() WHERE id=$1`, ref)
	aprSQL(t, f, `UPDATE interaction_requests SET answer=NULL,body='{}'::jsonb WHERE id=$1`, ref)
	require.Equal(t, 1, aprCount(t, f, `SELECT count(*) FROM interaction_requests WHERE id=$1 AND answer IS NULL AND body='{}'::jsonb`, ref))
	h.web(token, "GET", path, nil, 404)
	aprVerifyReceipt(t, h.web(token, "GET", path+"/receipt", nil, 200), ref, "question", "responded", "delivered", "not_applicable")
	aprSQL(t, f, `UPDATE interaction_receipts SET retain_until=clock_timestamp() WHERE request_ref=$1`, ref)
	h.web(token, "GET", path+"/receipt", nil, 410)
	require.Empty(t, h.pageAll(token, "/receipts", 0))
	require.NoError(t, aprService(f).Reconcile(t.Context()))
	require.NoError(t, aprService(f).Reconcile(t.Context()))
	require.Zero(t, aprCount(t, f, `SELECT count(*) FROM interaction_receipts WHERE request_ref=$1`, ref))
	_, _, another := aprSubmit(t, f, h)
	second := "/" + another["id"].(string)
	owner := presenceJWT(t, f.owner)
	h.web(owner, "POST", second+"/answer", aprAnswer(another, "deny"), 200)
	aprSQL(t, f, `DELETE FROM interaction_requests WHERE id=$1`, another["id"])
	h.web(owner, "GET", second+"/receipt", nil, 404)
	require.Zero(t, aprCount(t, f, `SELECT count(*) FROM interaction_receipts`))
	t.Log("C07 Z09 delivered answer body removed, retained minimal state, deadline and earlier parent cleanup honored")
}

func TestInteractionAPRHistoryWithoutProof(t *testing.T) {
	f, h, token := aprNew(t)
	_, _, d := aprSubmit(t, f, h)
	ctx := t.Context()
	tx, err := f.pool.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(ctx)
	exec := func(query string) {
		t.Helper()
		_, err := tx.Exec(ctx, query)
		require.NoError(t, err)
	}
	exec(`CREATE TEMP TABLE apr_old_pending ON COMMIT DROP AS SELECT * FROM interaction_requests;
 DELETE FROM interaction_requests`)
	exec(aprMigration(t, "down"))
	exec(`INSERT INTO interaction_requests SELECT * FROM apr_old_pending;
 UPDATE interaction_requests SET status='answered',decision='approve',answered_by=actor_id,answered_at=clock_timestamp()`)
	exec(aprMigration(t, "up"))
	require.NoError(t, tx.Commit(ctx))
	path := "/" + d["id"].(string)
	require.Zero(t, aprCount(t, f, `SELECT count(*) FROM interaction_receipts`))
	h.web(token, "GET", path, nil, 404)
	h.web(token, "GET", path+"/receipt", nil, 410)
	h.web(presenceJWT(t, f.caller), "GET", path+"/receipt", nil, 404)
	require.Empty(t, h.pageAll(token, "/receipts", 20))
	h.web(token, "POST", path+"/answer", aprAnswer(d, "approve"), 409)
	require.Zero(t, aprCount(t, f, `SELECT count(*) FROM interaction_receipts`))
}

func TestInteractionAPRRollbackDoesNotChangeCallerAuthority(t *testing.T) {
	f, h, token := aprNew(t)
	_, _, d := aprSubmit(t, f, h)
	path := "/" + d["id"].(string)
	ctx := t.Context()
	aprSQL(t, f, `UPDATE work_mode SET mode='blocked' WHERE singleton`)
	h.web(token, "GET", "/receipts", nil, 503)
	h.web(token, "GET", "/pending-page", nil, 503)
	got := h.send(h.request(token, "POST", aprRoot+path+"/answer", aprAnswer(d, "approve")))
	require.Contains(t, []int{409, 503}, got.code)
	aprSQL(t, f, `UPDATE work_mode SET mode='off' WHERE singleton`)
	h.web(token, "GET", path, nil, 200)
	h.web(token, "POST", path+"/answer", aprAnswer(d, "approve"), 200)
	before := h.web(token, "GET", path+"/receipt", nil, 200)
	aprSQL(t, f, `UPDATE work_mode SET ready=false WHERE singleton`)
	h.web(token, "GET", path+"/receipt", nil, 503)
	aprSQL(t, f, `UPDATE work_mode SET ready=true WHERE singleton`)
	after := h.web(token, "GET", path+"/receipt", nil, 200)
	require.Equal(t, before["decided_at"], after["decided_at"])
	require.Equal(t, before["decision"], after["decision"])
	var exists bool
	require.NoError(t, f.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM interaction_receipts WHERE request_ref=$1 AND ack_state='pending')`, d["id"]).Scan(&exists))
	require.True(t, exists)
}

func TestInteractionAPRPageStartsAfterLastScannedKey(t *testing.T) {
	f, h, token := aprNew(t)
	for range 8 {
		h.worker(f, f.submit(aprTool()), 200)
	}
	page := h.web(token, "GET", "/pending-page?limit=2", nil, 200)
	items := page["items"].([]any)
	first, second := items[0].(aprJSON), items[1].(aprJSON)
	aprSQL(t, f, `UPDATE interaction_requests SET deadline=clock_timestamp() WHERE id IN ($1,$2)`, first["id"], second["id"])
	require.NoError(t, aprService(f).Reconcile(t.Context()))
	tail := h.web(token, "GET", "/pending-page?limit=2&cursor="+page["next"].(string), nil, 200)
	for _, item := range tail["items"].([]any) {
		require.NotEqual(t, second["id"], item.(aprJSON)["id"])
	}
	require.Len(t, tail["items"], 2)
	conn, err := f.pool.BeginTx(t.Context(), pgx.TxOptions{AccessMode: pgx.ReadOnly})
	require.NoError(t, err)
	defer conn.Rollback(t.Context())
	var at time.Time
	require.NoError(t, conn.QueryRow(t.Context(), `SELECT clock_timestamp()`).Scan(&at))
	require.False(t, at.IsZero())
}
