package collaboration_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func TestFilesHTTPRemoveOptionalRequiresFreshPreview(t *testing.T) {
	f := filesStartHTTP(t)
	i := f.item(1)
	required := f.upload(i, "required.txt")
	optional := f.upload(i, "optional.txt")
	i.draft["extensions"] = filesJSON{"files": []any{required, optional}}
	old := f.preview(i)
	i.draft["extensions"] = filesJSON{"files": []any{}}
	f.post(0, "delivery.preview", i.path+"/previews", i.target, i.revision, filesJSON{"lead_term": i.lead, "draft": i.draft}, 422)
	i.draft["extensions"] = filesJSON{"files": []any{required}}
	f.submit(i, old, 409)
	var n int
	require.NoError(t, f.p.QueryRow(t.Context(), "SELECT count(*) FROM work_delivery_files WHERE item_id=$1", i.id).Scan(&n))
	require.Zero(t, n)
	fresh := f.preview(i)
	require.NotEqual(t, old["preview_id"], fresh["preview_id"])
	sent := f.submit(i, fresh, 201)
	path := i.path + "/deliveries/" + sent["delivery_id"].(string) + "/files"
	files := f.read(1, path, 200)["files"].([]any)
	require.Len(t, files, 1)
	require.Equal(t, required["file_id"], files[0].(filesJSON)["file_id"])
	f.read(1, path+"/"+optional["file_id"].(string)+"/chunks/0", 404)
	require.NoError(t, f.p.QueryRow(t.Context(), "SELECT count(*) FROM work_delivery_files WHERE item_id=$1 AND file_id=$2", i.id, optional["file_id"]).Scan(&n))
	require.Zero(t, n)
}

func filesClockFixture(t *testing.T) (*filesHTTP, func(string)) {
	t.Helper()
	dsn := os.Getenv("FILES_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires an isolated PostgreSQL files database via FILES_TEST_DATABASE_URL")
	}
	pool, err := pgxpool.New(t.Context(), dsn)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	var database string
	require.NoError(t, pool.QueryRow(t.Context(), "SELECT current_database()").Scan(&database))
	require.True(t, strings.HasSuffix(database, "_files") || strings.HasSuffix(database, "_test"))
	guard := func(ctx context.Context) string {
		t.Helper()
		var definition string
		require.NoError(t, pool.QueryRow(ctx, `SELECT pg_get_functiondef(p.oid) FROM pg_proc p
			JOIN pg_trigger t ON t.tgfoid=p.oid AND t.tgrelid='public.work_files'::regclass
			WHERE p.oid='public.work_guard_file_state()'::regprocedure AND NOT p.prosecdef
			AND t.tgenabled='O' AND p.proconfig=ARRAY['search_path=pg_catalog, public']`).Scan(&definition))
		return definition
	}
	original := guard(t.Context())
	schema := "file_clock_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	_, err = pool.Exec(t.Context(), "CREATE SCHEMA "+schema)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx := context.Background()
		_, e := pool.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE")
		require.NoError(t, e)
		var dropped bool
		require.NoError(t, pool.QueryRow(ctx, "SELECT to_regnamespace($1) IS NULL", schema).Scan(&dropped))
		require.True(t, dropped)
		require.Equal(t, original, guard(ctx))
	})
	_, err = pool.Exec(t.Context(), `CREATE TABLE `+schema+`.offsets (delta interval NOT NULL);
		INSERT INTO `+schema+`.offsets VALUES (interval '0');
		CREATE FUNCTION `+schema+`.clock_timestamp() RETURNS timestamptz LANGUAGE sql VOLATILE AS $$
			SELECT pg_catalog.clock_timestamp()+CASE WHEN current_setting('file_clock.test', true)='`+schema+`'
				THEN delta ELSE interval '0' END FROM `+schema+`.offsets
		$$`)
	require.NoError(t, err)
	_, err = pool.Exec(t.Context(), "ALTER FUNCTION public.work_guard_file_state() SET search_path="+schema+",pg_catalog,public")
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx := context.Background()
		_, e := pool.Exec(ctx, "ALTER FUNCTION public.work_guard_file_state() SET search_path=pg_catalog,public")
		require.NoError(t, e)
	})
	t.Setenv("PGOPTIONS", "-c search_path="+schema+",pg_catalog,public -c file_clock.test="+schema)
	f := filesStartHTTP(t)
	return f, func(id string) {
		t.Helper()
		tag, err := pool.Exec(t.Context(), `UPDATE `+schema+`.offsets SET delta=(
			SELECT expires_at-pg_catalog.clock_timestamp()-interval '2 seconds' FROM work_files WHERE id=$1 AND status='bound')`, id)
		require.NoError(t, err)
		require.EqualValues(t, 1, tag.RowsAffected())
		var near bool
		require.NoError(t, f.p.QueryRow(t.Context(), `SELECT pg_catalog.clock_timestamp()+interval '7 days'<clock_timestamp()
			AND clock_timestamp()<expires_at FROM work_files WHERE id=$1`, id).Scan(&near))
		require.True(t, near)
	}
}

func TestFilesHTTPLastVoteExpirationOrders(t *testing.T) {
	for _, order := range []string{"expiry_first", "vote_first"} {
		t.Run(order, func(t *testing.T) {
			f, approachExpiry := filesClockFixture(t)
			i := f.item(2)
			ref := f.upload(i, "deadline.txt")
			fid := ref["file_id"].(string)
			i.draft["extensions"] = filesJSON{"files": []any{ref}}
			d := f.submit(i, f.preview(i), 201)
			round := d["round_id"].(string)
			target := filesJSON{"item_id": i.id, "round_id": round}
			path := i.path + "/rounds/" + round
			vote := func(actor int) filesJSON {
				return filesJSON{"base": f.read(actor, path, 200)["base"], "decision": filesJSON{
					"outcome": "accepted", "criterion_ids": []any{i.criterion}, "reason": nil}}
			}
			require.Equal(t, "recorded", f.post(1, "round.vote", path+"/votes", target, "V1", vote(1), 200)["outcome"])
			approachExpiry(fid)
			f.windows[2] = f.read(2, "/capabilities", 200)["intent_window"].(string)
			last := vote(2)
			ticket := f.ticket(2, "round.vote", target, "V1", last)
			send := func() filesResponse {
				return f.exchange(1, 2, "POST", path+"/votes", last, ticket["key"].(string), "V1")
			}
			expired := func() bool {
				var late bool
				return f.p.QueryRow(t.Context(), "SELECT clock_timestamp()>=expires_at FROM work_files WHERE id=$1", fid).Scan(&late) == nil && late
			}
			if order == "expiry_first" {
				lock, err := f.p.Begin(t.Context())
				require.NoError(t, err)
				defer lock.Rollback(context.Background())
				var pid int32
				require.NoError(t, lock.QueryRow(t.Context(), "SELECT pg_backend_pid() FROM work_files WHERE id=$1 FOR UPDATE", fid).Scan(&pid))
				response := make(chan filesResponse, 1)
				go func() { response <- send() }()
				require.Eventually(t, func() bool {
					var waiting bool
					return f.p.QueryRow(t.Context(), `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database()
						AND $1::integer=ANY(pg_blocking_pids(pid))) AND clock_timestamp()<expires_at FROM work_files WHERE id=$2`, pid, fid).Scan(&waiting) == nil && waiting
				}, 2*time.Second, 10*time.Millisecond)
				require.Eventually(t, expired, 4*time.Second, 10*time.Millisecond)
				require.NoError(t, lock.Rollback(t.Context()))
				f.decode(<-response, 409)
			} else {
				reply := f.decode(send(), 200)
				require.Equal(t, "accepted", reply["result"].(filesJSON)["outcome"])
				require.Eventually(t, expired, 4*time.Second, 10*time.Millisecond)
			}
			view := f.read(1, path, 200)
			var votes, results int
			var chronology bool
			require.NoError(t, f.p.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM review_votes WHERE round_id=$1),
				(SELECT count(*) FROM round_results WHERE round_id=$1), CASE WHEN q.status='void' THEN q.closed_at=f.expires_at
					ELSE EXISTS (SELECT 1 FROM round_results WHERE round_id=$1 AND verdict='accepted' AND decided_at<f.expires_at) END
				FROM work_reviews q JOIN work_files f ON f.item_id=q.item_id
				WHERE q.delivery_id=$2 AND f.id=$3`, round, d["delivery_id"], fid).Scan(&votes, &results, &chronology))
			require.True(t, chronology)
			if order == "expiry_first" {
				require.Equal(t, "void", view["status"])
				require.Equal(t, "file_unavailable", view["void_reason"])
				require.Equal(t, 1, votes)
				require.Zero(t, results)
			} else {
				require.Equal(t, "accepted", view["status"])
				require.Equal(t, 2, votes)
				require.Equal(t, 1, results)
			}
			files := i.path + "/deliveries/" + d["delivery_id"].(string) + "/files"
			require.Equal(t, "expired", f.read(1, files, 200)["files"].([]any)[0].(filesJSON)["availability"])
			f.read(1, files+"/"+fid+"/chunks/0", 410)
		})
	}
}
