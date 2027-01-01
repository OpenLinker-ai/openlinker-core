package collaboration_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/coreapi"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"github.com/stretchr/testify/require"
)

type filesJSON = map[string]any

type filesHTTP struct {
	t               *testing.T
	p               *pgxpool.Pool
	servers         [2]*echo.Echo
	listeners       [2]*httptest.Server
	tokens, windows [3]string
	users           [3]string
	handler         *collaboration.Handler
}

func filesStartHTTP(t *testing.T) *filesHTTP {
	t.Helper()
	dsn := os.Getenv("FILES_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires isolated PostgreSQL with current Core migrations via FILES_TEST_DATABASE_URL")
	}
	ctx := t.Context()
	p, err := pgxpool.New(ctx, dsn)
	require.NoError(t, err)
	t.Cleanup(p.Close)
	var name string
	require.NoError(t, p.QueryRow(ctx, "SELECT current_database()").Scan(&name))
	require.True(t, strings.HasSuffix(name, "_files") || strings.HasSuffix(name, "_test"), "use an isolated files database")
	_, err = p.Exec(ctx, `UPDATE work_mode SET mode='on',verified=true,ready=true,extensions='{"files":"on","consensus":"on"}' WHERE singleton`)
	require.NoError(t, err)
	for k, v := range map[string]string{"DATABASE_URL": dsn, "JWT_SECRET": uuid.NewString(), "WORK_BINDING_SECRET": uuid.NewString(), "WORK_ITEMS_MODE": "on", "WORK_PILOT_USERS": "*", "WORK_EXTENSIONS": "files:on,consensus:on", "AGENT_PRESENCE_ENABLED": "false", "AVAILABILITY_MONITOR_ENABLED": "false", "WORKFLOW_RUN_WORKER_ENABLED": "false", "REGISTRY_PROXY_RUN_WORKER_ENABLED": "false"} {
		t.Setenv(k, v)
	}
	cfg, err := config.Load()
	require.NoError(t, err)
	f := &filesHTTP{t: t, p: p, handler: collaboration.NewHandler(p, cfg, nil)}
	for i := range f.tokens {
		uid := uuid.NewString()
		f.users[i] = uid
		var version int64
		require.NoError(t, p.QueryRow(ctx, "INSERT INTO users(id,email,display_name,password_hash) VALUES ($1,$2,'test','synthetic') RETURNING token_version", uid, uid+"@example.invalid").Scan(&version))
		f.tokens[i], err = auth.GenerateTokenWithVersion(uid, cfg.JWTSecret, time.Hour, version)
		require.NoError(t, err)
	}
	for i := range f.servers {
		pool := p
		if i != 0 {
			pool, err = pgxpool.New(ctx, dsn)
			require.NoError(t, err)
			t.Cleanup(pool.Close)
		}
		api := echo.New()
		api.HTTPErrorHandler = func(err error, c echo.Context) { _ = httpx.SendError(c, err) }
		api.Use(middleware.BodyLimit("8M"))
		workers, stop := context.WithCancel(ctx)
		stop()
		coreapi.Register(workers, api, pool, cfg, coreapi.Options{CoreInstanceID: uuid.New()})
		f.servers[i] = api
		f.listen(i)
	}
	for actor := range f.tokens {
		f.windows[actor] = f.read(actor, "/capabilities", 200)["intent_window"].(string)
	}
	return f
}

func (f *filesHTTP) listen(n int) *httptest.Server {
	if f.listeners[n] == nil {
		s := httptest.NewServer(f.servers[n])
		f.t.Cleanup(s.Close)
		s.Client().Timeout = 20 * time.Second
		s.Client().CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		f.listeners[n] = s
	}
	return f.listeners[n]
}

type filesResponse struct {
	code   int
	header http.Header
	body   []byte
	err    error
}

func (f *filesHTTP) exchange(server, actor int, method, path string, body any, key, cond string) filesResponse {
	payload, mime := []byte(nil), "application/json"
	switch v := body.(type) {
	case []byte:
		payload, mime = v, "application/octet-stream"
	case nil:
	default:
		var err error
		payload, err = json.Marshal(v)
		if err != nil {
			return filesResponse{err: err}
		}
	}
	srv := f.listen(server)
	r, err := http.NewRequestWithContext(f.t.Context(), method, srv.URL+"/api/v1/collaboration"+path, bytes.NewReader(payload))
	if err != nil {
		return filesResponse{err: err}
	}
	if server == 1 && mime == "application/octet-stream" {
		r.ContentLength = -1
	}
	r.Header.Set("Content-Type", mime)
	r.Header.Set("Authorization", "Bearer "+f.tokens[actor])
	r.Header.Set("X-Collaboration-Schema", "1")
	if key != "" {
		r.Header.Set("Idempotency-Key", key)
	}
	if cond != "" {
		r.Header.Set("If-Match", fmt.Sprintf("%q", cond))
	}
	resp, err := srv.Client().Do(r)
	if err != nil {
		return filesResponse{err: err}
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
	return filesResponse{code: resp.StatusCode, header: resp.Header, body: data, err: err}
}

func (f *filesHTTP) request(server, actor int, method, path string, body any, key, cond string) filesResponse {
	f.t.Helper()
	w := f.exchange(server, actor, method, path, body, key, cond)
	require.NoError(f.t, w.err)
	return w
}

func (f *filesHTTP) decode(w filesResponse, status int) filesJSON {
	f.t.Helper()
	require.NoError(f.t, w.err)
	body := filesJSON{}
	require.NoError(f.t, json.Unmarshal(w.body, &body))
	if w.code != status {
		apiErr, _ := body["error"].(filesJSON)
		details, _ := apiErr["details"].(filesJSON)
		f.t.Fatalf("HTTP %d reason %v, expected %d", w.code, details["reason"], status)
	}
	require.Contains(f.t, w.header.Get("Cache-Control"), "no-store")
	return body
}

func (f *filesHTTP) read(actor int, path string, status int) filesJSON {
	f.t.Helper()
	return f.decode(f.request(0, actor, http.MethodGet, path, nil, "", ""), status)
}

func (f *filesHTTP) ticket(actor int, kind string, target filesJSON, cond string, input filesJSON) filesJSON {
	f.t.Helper()
	var condition any
	if cond != "" {
		condition = cond
	}
	m := filesJSON{"schema": 1, "intent_id": f.windows[actor] + "." + uuid.NewString(), "kind": kind, "target": target, "condition": condition, "input": input}
	return f.decode(f.request(0, actor, "POST", "/operations", m, "", ""), 201)
}

func (f *filesHTTP) post(actor int, kind, path string, target filesJSON, cond string, input filesJSON, status int) filesJSON {
	f.t.Helper()
	ticket := f.ticket(actor, kind, target, cond, input)
	if kind == "item.create" {
		input["create_id"] = ticket["create_id"]
	}
	rep := f.decode(f.request(1, actor, "POST", path, input, ticket["key"].(string), cond), status)
	if status >= 400 {
		return rep
	}
	require.Equal(f.t, ticket["op_ref"], rep["op_ref"])
	require.Equal(f.t, "committed", rep["state"])
	require.Equal(f.t, kind, rep["kind"])
	return rep["result"].(filesJSON)
}

func filesHTTPSeat(i filesJSON, slot string) string {
	for _, v := range i["terms"].([]any) {
		row := v.(filesJSON)
		if row["slot"] == slot {
			return row["term_id"].(string)
		}
	}
	return ""
}

type filesHTTPItem struct {
	id, path, criterion, lead, revision string
	target, draft                       filesJSON
}

func (f *filesHTTP) item(seats int) filesHTTPItem {
	f.t.Helper()
	created := f.post(0, "item.create", "/items", filesJSON{}, "", filesJSON{"create_id": nil, "draft": filesJSON{"title": "binary evidence", "criteria": []any{filesJSON{"text": "verified"}}, "due_at": nil, "due_zone": nil, "external_ref": nil}}, 201)
	uid := created["item_id"].(string)
	path := "/items/" + uid
	target := filesJSON{"item_id": uid}
	i := f.read(0, path, 200)
	criterion := i["brief"].(filesJSON)["criteria"].([]any)[0].(filesJSON)["id"].(string)
	owner := filesHTTPSeat(i, "O")
	requirements := filesJSON{"file_requirements": []any{filesJSON{"criterion_id": criterion, "min_count": 1}}}
	if seats > 1 {
		requirements["review_mode"] = "unanimous"
		requirements["reviewer_count"] = seats
	}
	f.post(0, "item.publish", path+"/publish", target, i["revision"].(string), filesJSON{"owner_term": owner, "mode": "self", "policy": "independent", "initial_reviewer": "pending", "brief_ref": i["brief_ref"], "extensions": requirements}, 200)
	i = f.read(0, path, 200)
	lead := filesHTTPSeat(i, "L")
	for k := 1; k <= seats; k++ {
		slot := fmt.Sprint("R", k)
		offer := f.post(0, "offer.issue", path+"/offers", target, i["revision"].(string), filesJSON{"owner_term": owner, "slot": slot, "reason_code": "initial", "incumbent": nil, "replace": nil}, 201)
		f.post(k, "offer.apply", "/offers/apply", filesJSON{}, "", filesJSON{"token": offer["fragment"]}, 200)
		op := "/offers/" + offer["offer_id"].(string)
		applied := f.read(k, op, 200)
		ot := filesJSON{"offer_id": offer["offer_id"]}
		f.post(0, "offer.verify", op+"/verify", ot, fmt.Sprint("F", applied["version"]), filesJSON{"owner_term": owner, "slot": slot, "applicant_ref": applied["applicant_ref"], "check_code": applied["check_code"]}, 200)
		verified := f.read(k, op, 200)
		f.post(k, "offer.accept", op+"/accept", ot, fmt.Sprint("F", verified["version"]), filesJSON{"slot": slot, "brief_ref": verified["brief_ref"], "effects_ref": verified["effects_ref"]}, 200)
		i = f.read(0, path, 200)
	}
	rev := i["revision"].(string)
	draft := filesJSON{"summary": "ok", "findings": []any{filesJSON{"criterion_id": criterion, "result": "met", "evidence": "ok", "evidence_ref": nil}}, "source_ref": nil, "extensions": filesJSON{}}
	return filesHTTPItem{uid, path, criterion, lead, rev, target, draft}
}

func (f *filesHTTP) upload(i filesHTTPItem, name string) filesJSON {
	f.t.Helper()
	return f.uploadUntil(i, name, time.Now().UTC().Add(9*24*time.Hour).Truncate(time.Second))
}

func (f *filesHTTP) uploadUntil(i filesHTTPItem, name string, expires time.Time) filesJSON {
	f.t.Helper()
	data := []byte("immutable " + name)
	digest := fmt.Sprintf("%x", sha256.Sum256(data))
	r := f.post(0, "file.reserve", i.path+"/files", i.target, i.revision, filesJSON{
		"lead_term": i.lead, "target_version": 1, "criterion_id": i.criterion, "name": name, "media_type": "text/plain",
		"size": len(data), "sha256": digest, "expires_at": expires.UTC().Format(time.RFC3339Nano),
	}, 201)
	fid := r["file_id"].(string)
	path := i.path + "/files/" + fid
	cond := fmt.Sprint("C", r["upload_generation"])
	ticket := f.ticket(0, "file.chunk", filesJSON{"item_id": i.id, "file_id": fid, "index": "0"}, cond, filesJSON{
		"upload_generation": r["upload_generation"], "offset": 0, "length": len(data), "sha256": digest,
	})
	f.decode(f.request(1, 0, "PUT", path+"/chunks/0", data, ticket["key"].(string), cond), 200)
	info := f.read(0, path, 200)
	result := f.post(0, "file.complete", path+"/complete", filesJSON{"item_id": i.id, "file_id": fid},
		fmt.Sprint("U", info["version"]), filesJSON{"upload_generation": r["upload_generation"]}, 200)
	require.Equal(f.t, "scanning", result["status"])
	require.NoError(f.t, collaboration.RunFileScans(f.t.Context(), f.p))
	ready := f.read(0, path, 200)
	require.Equal(f.t, "ready", ready["status"])
	return filesJSON{"file_id": fid, "version": ready["version"], "criterion_id": i.criterion}
}

func (f *filesHTTP) observation(fid, status string) collaboration.FileAvailabilityObservation {
	f.t.Helper()
	o := collaboration.FileAvailabilityObservation{Status: status}
	require.NoError(f.t, f.p.QueryRow(f.t.Context(), `SELECT m.deployment::text,m.incarnation,m.mode_epoch,
		f.item_id::text,f.id::text,f.object_id::text,f.sha256,f.version,f.upload_generation,f.scan_version,f.availability_version
		FROM work_files f CROSS JOIN work_mode m WHERE f.id=$1 AND m.singleton`, fid).Scan(&o.Deployment, &o.Incarnation, &o.ModeEpoch,
		&o.ItemID, &o.FileID, &o.ObjectID, &o.SHA256, &o.Version, &o.Generation, &o.ScanVersion, &o.AvailabilityVersion))
	return o
}

func (f *filesHTTP) report(fid, status string) {
	f.t.Helper()
	require.NoError(f.t, f.handler.RecordFileAvailability(f.t.Context(), f.observation(fid, status)))
}

func (f *filesHTTP) preview(i filesHTTPItem) filesJSON {
	f.t.Helper()
	return f.post(0, "delivery.preview", i.path+"/previews", i.target, i.revision, filesJSON{"lead_term": i.lead, "draft": i.draft}, 201)
}

func (f *filesHTTP) submit(i filesHTTPItem, preview filesJSON, status int) filesJSON {
	f.t.Helper()
	return f.post(0, "delivery.submit", i.path+"/deliveries", i.target, i.revision, filesJSON{
		"lead_term": i.lead, "draft": i.draft, "preview_id": preview["preview_id"], "confirmation": preview["confirmation"],
	}, status)
}

func TestFilesHTTPTwoInstances(t *testing.T) {
	f := filesStartHTTP(t)
	i := f.item(1)
	uid, path, criterion, lead, rev, target, draft := i.id, i.path, i.criterion, i.lead, i.revision, i.target, i.draft
	f.post(0, "delivery.preview", path+"/previews", target, rev, filesJSON{"lead_term": lead, "draft": draft}, 422)
	data := []byte(strings.Repeat("x", 1<<20) + "end")
	res := f.post(0, "file.reserve", path+"/files", target, rev, filesJSON{"lead_term": lead, "target_version": 1, "name": "report.txt", "media_type": "text/plain", "size": len(data), "sha256": fmt.Sprintf("%x", sha256.Sum256(data)), "criterion_id": criterion, "expires_at": time.Now().UTC().Add(10 * 24 * time.Hour).Format(time.RFC3339)}, 201)
	fid := res["file_id"].(string)
	fp := path + "/files/" + fid
	ft := filesJSON{"item_id": uid, "file_id": fid}
	f.read(1, fp, 404)
	f.read(2, fp, 404)
	for n, chunk := range [][]byte{data[:1<<20], data[1<<20:]} {
		index := fmt.Sprint(n)
		chunkPath := fp + "/chunks/" + index
		cond := fmt.Sprint("C", res["upload_generation"])
		ticket := f.ticket(0, "file.chunk", filesJSON{"item_id": uid, "file_id": fid, "index": index}, cond, filesJSON{"upload_generation": res["upload_generation"], "offset": n << 20, "length": len(chunk), "sha256": fmt.Sprintf("%x", sha256.Sum256(chunk))})
		key := ticket["key"].(string)
		if n == 0 {
			require.Equal(t, 413, f.request(0, 0, "PUT", chunkPath, bytes.Repeat([]byte{'q'}, (8<<20)+1), key, cond).code)
			f.decode(f.request(1, 0, "PUT", chunkPath, append(bytes.Clone(chunk), 'x'), key, cond), 413)
			f.decode(f.request(1, 0, "PUT", chunkPath, bytes.Repeat([]byte{'z'}, len(chunk)), key, cond), 409)
			require.Equal(t, "open", f.read(0, "/operations/"+ticket["op_ref"].(string), 200)["state"])
			require.Empty(t, f.read(0, fp, 200)["received"])
		}
		first := f.decode(f.request(1, 0, "PUT", chunkPath, chunk, key, cond), 200)
		replay := f.decode(f.request(0, 0, "PUT", chunkPath, chunk, key, cond), 200)
		require.Equal(t, false, first["replayed"])
		require.Equal(t, true, replay["replayed"])
		require.Equal(t, first["result"], replay["result"])
		require.Len(t, f.read(0, fp, 200)["received"], n+1)
	}
	info := f.read(0, fp, 200)
	f.post(0, "file.complete", fp+"/complete", ft, fmt.Sprint("U", info["version"]), filesJSON{"upload_generation": res["upload_generation"]}, 200)
	require.NoError(t, collaboration.RunFileScans(t.Context(), f.p))
	info = f.read(0, fp, 200)
	require.Equal(t, "ready", info["status"])
	draft["extensions"] = filesJSON{"files": []any{filesJSON{"file_id": fid, "version": info["version"], "criterion_id": criterion}}}
	preview := f.post(0, "delivery.preview", path+"/previews", target, rev, filesJSON{"lead_term": lead, "draft": draft}, 201)
	require.Len(t, preview["disclosure"].(filesJSON)["files"], 1)
	del := f.post(0, "delivery.submit", path+"/deliveries", target, rev, filesJSON{"lead_term": lead, "draft": draft, "preview_id": preview["preview_id"], "confirmation": preview["confirmation"]}, 201)
	dp := path + "/deliveries/" + del["delivery_id"].(string) + "/files"
	f.read(2, dp, 404)
	require.Len(t, f.read(1, dp, 200)["files"], 1)
	var got []byte
	for i := 0; i < 2; i++ {
		url := dp + "/" + fid + "/chunks/" + fmt.Sprint(i)
		f.read(2, url, 404)
		w := f.request(i, 1, "GET", url, nil, "", "")
		require.Equal(t, 200, w.code)
		require.Equal(t, "application/octet-stream", w.header.Get("Content-Type"))
		require.Contains(t, w.header.Get("Cache-Control"), "no-store")
		require.Equal(t, "attachment", w.header.Get("Content-Disposition"))
		require.Equal(t, "nosniff", w.header.Get("X-Content-Type-Options"))
		require.Empty(t, w.header.Get("Location"))
		got = append(got, w.body...)
	}
	require.True(t, bytes.Equal(data, got))
	qp := path + "/reviews/" + del["review_id"].(string)
	review := f.read(1, qp, 200)
	decision := f.post(1, "review.decide", qp+"/decision", filesJSON{"item_id": uid, "review_id": del["review_id"]}, review["revision"].(string), filesJSON{"base": review["base"], "decision": filesJSON{"outcome": "accepted", "criterion_ids": []any{criterion}, "reason": nil}}, 200)
	require.Equal(t, "accepted", decision["outcome"])
	f.report(fid, "revoked")
	require.Equal(t, "accepted", f.read(1, qp, 200)["status"])
	require.Equal(t, 410, f.request(0, 1, "GET", dp+"/"+fid+"/chunks/0", nil, "", "").code)
}

func TestFilesHTTPConsensusEvidence(t *testing.T) {
	for _, lostFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("loss-first=%t", lostFirst), func(t *testing.T) {
			f := filesStartHTTP(t)
			i := f.item(2)
			first := f.upload(i, "required.txt")
			second := f.upload(i, "optional.txt")
			fid := second["file_id"].(string)
			i.draft["extensions"] = filesJSON{"files": []any{first, second}}
			original := f.preview(i)
			i.draft["extensions"] = filesJSON{"files": []any{first}}
			f.submit(i, original, 409)
			i.draft["extensions"] = filesJSON{"files": []any{first, second}}
			d := f.submit(i, f.preview(i), 201)
			round := d["round_id"].(string)
			target := filesJSON{"item_id": i.id, "round_id": round}
			route := i.path + "/rounds/" + round
			vote := func(actor int, outcome string) filesJSON {
				view := f.read(actor, route, 200)
				var reason any
				if outcome == "changes_requested" {
					reason = "check again"
				}
				return filesJSON{"base": view["base"], "decision": filesJSON{"outcome": outcome, "criterion_ids": []any{i.criterion}, "reason": reason}}
			}
			receipt := f.post(1, "round.vote", route+"/votes", target, "V1", vote(1, "accepted"), 200)
			require.Equal(t, "recorded", receipt["outcome"])
			outcome := "accepted"
			if lostFirst {
				outcome = "changes_requested"
			}
			last := vote(2, outcome)
			ticket := f.ticket(2, "round.vote", target, "V1", last)
			key := ticket["key"].(string)
			f.report(fid, "unknown")
			f.decode(f.request(1, 2, "POST", route+"/votes", last, key, "V1"), 503)
			require.Equal(t, "open", f.read(2, "/operations/"+ticket["op_ref"].(string), 200)["state"])
			status := f.read(2, route, 200)
			require.Equal(t, "pending", status["status"])
			require.Empty(t, status["allowed_actions"])
			filesPath := i.path + "/deliveries/" + d["delivery_id"].(string) + "/files"
			f.read(2, filesPath+"/"+fid+"/chunks/0", 503)
			require.Equal(t, "unknown", f.read(2, filesPath, 200)["files"].([]any)[1].(filesJSON)["availability"])
			f.report(fid, "available")
			var voted, decided int
			if lostFirst {
				f.report(fid, "missing")
				f.decode(f.request(0, 2, "POST", route+"/votes", last, key, "V1"), 409)
				final := f.read(1, route, 200)
				require.Equal(t, "void", final["status"])
				require.Equal(t, "file_unavailable", final["void_reason"])
			} else {
				res := f.decode(f.request(0, 2, "POST", route+"/votes", last, key, "V1"), 200)
				require.Equal(t, "accepted", res["result"].(filesJSON)["outcome"])
				f.report(fid, "revoked")
				require.Equal(t, "accepted", f.read(1, route, 200)["status"])
			}
			require.NoError(t, f.p.QueryRow(t.Context(), `SELECT
				(SELECT count(*) FROM review_votes WHERE round_id=$1),
				(SELECT count(*) FROM round_results WHERE round_id=$1)`, round).Scan(&voted, &decided))
			if lostFirst {
				require.Equal(t, 1, voted)
				require.Zero(t, decided)
			} else {
				require.Equal(t, 2, voted)
				require.Equal(t, 1, decided)
			}
		})
	}
}

func TestFilesHTTPUnknownAllowsWithdrawal(t *testing.T) {
	f := filesStartHTTP(t)
	i := f.item(1)
	ref := f.upload(i, "file.txt")
	i.draft["extensions"] = filesJSON{"files": []any{ref}}
	d := f.submit(i, f.preview(i), 201)
	f.report(ref["file_id"].(string), "unknown")
	q := i.path + "/reviews/" + d["review_id"].(string)
	target := filesJSON{"item_id": i.id, "review_id": d["review_id"]}
	r := f.read(1, q, 200)
	f.post(1, "review.decide", q+"/decision", target, r["revision"].(string), filesJSON{"base": r["base"], "decision": filesJSON{
		"outcome": "changes_requested", "criterion_ids": []any{i.criterion}, "reason": "check evidence",
	}}, 503)
	l := f.read(0, q, 200)
	require.Contains(t, l["allowed_actions"], "withdraw")
	f.post(0, "review.withdraw", q+"/withdraw", target, l["revision"].(string), filesJSON{"base": l["base"]}, 200)
	require.Equal(t, "withdrawn", f.read(1, q, 200)["void_reason"])
}

func TestFilesHTTPExpiryAcrossPreview(t *testing.T) {
	f := filesStartHTTP(t)
	i := f.item(1)
	var threshold time.Time
	require.NoError(t, f.p.QueryRow(t.Context(), "SELECT clock_timestamp()+interval '3 seconds'").Scan(&threshold))
	ref := f.uploadUntil(i, "near-limit.txt", threshold.Add(7*24*time.Hour))
	i.draft["extensions"] = filesJSON{"files": []any{ref}}
	preview := f.preview(i)
	lock, err := f.p.Begin(t.Context())
	require.NoError(t, err)
	defer lock.Rollback(context.Background())
	_, err = lock.Exec(t.Context(), "SELECT id FROM work_files WHERE id=$1 FOR UPDATE", ref["file_id"])
	require.NoError(t, err)
	input := filesJSON{"lead_term": i.lead, "draft": i.draft, "preview_id": preview["preview_id"], "confirmation": preview["confirmation"]}
	ticket := f.ticket(0, "delivery.submit", i.target, i.revision, input)
	result := make(chan filesResponse, 1)
	go func() {
		result <- f.exchange(1, 0, "POST", i.path+"/deliveries", input, ticket["key"].(string), i.revision)
	}()
	require.Eventually(t, func() bool {
		var waiting bool
		return f.p.QueryRow(t.Context(), `SELECT EXISTS(SELECT 1 FROM pg_stat_activity
			WHERE datname=current_database() AND $1::integer=ANY(pg_blocking_pids(pid))) AND clock_timestamp()<$2`,
			int32(lock.Conn().PgConn().PID()), threshold).Scan(&waiting) == nil && waiting
	}, 3*time.Second, 15*time.Millisecond)
	require.Eventually(t, func() bool {
		var late bool
		return f.p.QueryRow(t.Context(), "SELECT clock_timestamp()>$1", threshold).Scan(&late) == nil && late
	}, 4*time.Second, 20*time.Millisecond)
	require.NoError(t, lock.Rollback(t.Context()))
	r := f.decode(<-result, 409)
	require.Equal(t, "file_expiry_too_soon", r["error"].(filesJSON)["details"].(filesJSON)["reason"])
	var versions int
	require.NoError(t, f.p.QueryRow(t.Context(), "SELECT count(*) FROM work_deliveries WHERE item_id=$1", i.id).Scan(&versions))
	require.Zero(t, versions)
}

func TestFilesHTTPBodyAndHoldCleanup(t *testing.T) {
	f := filesStartHTTP(t)
	i := f.item(1)
	ref := f.upload(i, "retained.txt")
	i.draft["extensions"] = filesJSON{"files": []any{ref}}
	d := f.submit(i, f.preview(i), 201)
	q := i.path + "/reviews/" + d["review_id"].(string)
	view := f.read(1, q, 200)
	f.post(1, "review.decide", q+"/decision", filesJSON{"item_id": i.id, "review_id": d["review_id"]}, view["revision"].(string),
		filesJSON{"base": view["base"], "decision": filesJSON{"outcome": "accepted", "criterion_ids": []any{i.criterion}, "reason": nil}}, 200)
	dir := i.path + "/deliveries/" + d["delivery_id"].(string) + "/files"
	download := dir + "/" + ref["file_id"].(string) + "/chunks/0"
	f.read(1, dir+"?raw=true", 400)
	f.read(1, download+"?raw=true", 400)
	require.Equal(t, 200, f.request(1, 1, "GET", download, nil, "", "").code)
	var objectID, erasureID string
	require.NoError(t, f.p.QueryRow(t.Context(), `SELECT e.locator::text,e.id::text FROM work_file_erasure e
		JOIN work_files f ON f.object_id=e.locator WHERE f.id=$1`, ref["file_id"]).Scan(&objectID, &erasureID))
	_, err := f.p.Exec(t.Context(), "UPDATE work_items SET body_until=clock_timestamp() WHERE id=$1", i.id)
	require.NoError(t, err)
	require.NoError(t, f.handler.Tick(t.Context()))
	f.read(2, dir, 404)
	f.read(2, download, 404)
	f.read(1, dir, 410)
	f.read(1, download, 410)
	var erased bool
	require.NoError(t, f.p.QueryRow(t.Context(), `SELECT
		NOT EXISTS (SELECT 1 FROM work_files WHERE item_id=$1)
		AND NOT EXISTS (SELECT 1 FROM work_delivery_files WHERE item_id=$1)
		AND NOT EXISTS (SELECT 1 FROM work_file_chunks WHERE object_id=$2)
		AND NOT EXISTS (SELECT 1 FROM work_operations WHERE item_id=$1 AND kind LIKE 'file.%')
		AND EXISTS (SELECT 1 FROM work_file_erasure WHERE id=$3 AND locator IS NULL AND completed_at IS NOT NULL AND removed_chunks=1)
		AND EXISTS (SELECT 1 FROM work_deliveries WHERE item_id=$1 AND files IS NULL)
		AND EXISTS (SELECT 1 FROM work_decisions WHERE item_id=$1 AND outcome='accepted')`, i.id, objectID, erasureID).Scan(&erased))
	require.True(t, erased)
	_, err = f.p.Exec(t.Context(), "UPDATE work_items SET hold_until=clock_timestamp() WHERE id=$1", i.id)
	require.NoError(t, err)
	require.NoError(t, f.handler.Tick(t.Context()))
	f.read(1, dir, 404)
	f.read(1, download, 404)
	require.NoError(t, f.p.QueryRow(t.Context(), `SELECT NOT EXISTS (SELECT 1 FROM work_items WHERE id=$1)
		AND EXISTS (SELECT 1 FROM work_file_erasure WHERE id=$2 AND locator IS NULL AND completed_at IS NOT NULL)`, i.id, erasureID).Scan(&erased))
	require.True(t, erased)
}

func TestFilesHTTPRequirementsAndIndependentLimits(t *testing.T) {
	f := filesStartHTTP(t)
	f.decode(f.request(0, 0, "POST", "/operations", filesJSON{"value": strings.Repeat("x", 256<<10)}, "", ""), 413)
	created := f.post(0, "item.create", "/items", filesJSON{}, "", filesJSON{"create_id": nil, "draft": filesJSON{
		"title": "requirements", "criteria": []any{filesJSON{"text": "required"}}, "due_at": nil, "due_zone": nil, "external_ref": nil,
	}}, 201)
	path := "/items/" + created["item_id"].(string)
	i := f.read(0, path, 200)
	criterion := i["brief"].(filesJSON)["criteria"].([]any)[0].(filesJSON)["id"]
	rule := filesJSON{"criterion_id": criterion, "min_count": 1}
	for _, invalid := range []any{[]any{rule, rule}, []any{filesJSON{"criterion_id": criterion, "min_count": 6}}, []any{filesJSON{"criterion_id": uuid.NewString(), "min_count": 1}}} {
		f.post(0, "item.publish", path+"/publish", filesJSON{"item_id": created["item_id"]}, i["revision"].(string), filesJSON{
			"owner_term": filesHTTPSeat(i, "O"), "mode": "self", "policy": "independent", "initial_reviewer": "pending",
			"brief_ref": i["brief_ref"], "extensions": filesJSON{"file_requirements": invalid},
		}, 422)
		require.Equal(t, "draft", f.read(0, path, 200)["state"])
	}
}

func TestFilesHTTPLastVoteRacesRevocation(t *testing.T) {
	for _, revocationFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("revocation-first=%t", revocationFirst), func(t *testing.T) {
			f := filesStartHTTP(t)
			i := f.item(2)
			ref := f.upload(i, "review.txt")
			i.draft["extensions"] = filesJSON{"files": []any{ref}}
			del := f.submit(i, f.preview(i), 201)
			round := del["round_id"].(string)
			route := i.path + "/rounds/" + round
			target := filesJSON{"item_id": i.id, "round_id": round}
			vote := func(actor int) filesJSON {
				view := f.read(actor, route, 200)
				return filesJSON{"base": view["base"], "decision": filesJSON{"outcome": "accepted", "criterion_ids": []any{i.criterion}, "reason": nil}}
			}
			require.Equal(t, "recorded", f.post(1, "round.vote", route+"/votes", target, "V1", vote(1), 200)["outcome"])
			last := vote(2)
			key := f.ticket(2, "round.vote", target, "V1", last)["key"].(string)
			observation := f.observation(ref["file_id"].(string), "revoked")
			ctx := t.Context()
			barrier, err := f.p.Begin(ctx)
			require.NoError(t, err)
			defer barrier.Rollback(context.Background())
			_, err = barrier.Exec(ctx, "SELECT id FROM work_items WHERE id=$1 FOR UPDATE", i.id)
			require.NoError(t, err)
			waitFor := func(total int) {
				t.Helper()
				require.Eventually(t, func() bool {
					var count int
					err := f.p.QueryRow(ctx, `WITH RECURSIVE waiting(pid) AS (
						SELECT $1::integer UNION SELECT s.pid FROM pg_stat_activity s
						JOIN waiting w ON w.pid=ANY(pg_blocking_pids(s.pid))
						WHERE s.datname=current_database() AND s.pid<>pg_backend_pid())
						SELECT count(*)-1 FROM waiting`, int32(barrier.Conn().PgConn().PID())).Scan(&count)
					return err == nil && count == total
				}, 5*time.Second, 20*time.Millisecond)
			}
			response, revoked := make(chan filesResponse, 1), make(chan error, 1)
			decide := func() { response <- f.exchange(1, 2, "POST", route+"/votes", last, key, "V1") }
			revoke := func() { revoked <- f.handler.RecordFileAvailability(ctx, observation) }
			if revocationFirst {
				go revoke()
				waitFor(1)
				go decide()
			} else {
				go decide()
				waitFor(1)
				go revoke()
			}
			waitFor(2)
			require.NoError(t, barrier.Rollback(ctx))
			require.NoError(t, <-revoked)
			wantStatus, wantVotes, wantResults, state := 200, 2, 1, "accepted"
			if revocationFirst {
				wantStatus, wantVotes, wantResults, state = 409, 1, 0, "void"
			}
			f.decode(<-response, wantStatus)
			after := f.read(2, route, 200)
			require.Equal(t, state, after["status"])
			if revocationFirst {
				require.Equal(t, "file_unavailable", after["void_reason"])
			}
			var votes, results, bytes int
			require.NoError(t, f.p.QueryRow(ctx, `SELECT
				(SELECT count(*) FROM review_votes WHERE round_id=$1),
				(SELECT count(*) FROM round_results WHERE round_id=$1),
				(SELECT count(*) FROM work_file_chunks WHERE object_id=$2)`, round, observation.ObjectID).Scan(&votes, &results, &bytes))
			require.Equal(t, wantVotes, votes)
			require.Equal(t, wantResults, results)
			require.Zero(t, bytes)
		})
	}
}

func (f *filesHTTP) lockStorage() pgx.Tx {
	f.t.Helper()
	lock, err := f.p.Begin(f.t.Context())
	require.NoError(f.t, err)
	f.t.Cleanup(func() { _ = lock.Rollback(context.Background()) })
	_, err = lock.Exec(f.t.Context(), "LOCK TABLE work_file_chunks IN ACCESS EXCLUSIVE MODE")
	require.NoError(f.t, err)
	return lock
}

func (f *filesHTTP) waitBlocked(lock pgx.Tx) {
	f.t.Helper()
	require.Eventually(f.t, func() bool {
		var waiting bool
		return f.p.QueryRow(f.t.Context(), `SELECT EXISTS(SELECT 1 FROM pg_stat_activity
			WHERE datname=current_database() AND $1::integer=ANY(pg_blocking_pids(pid)))`,
			int32(lock.Conn().PgConn().PID())).Scan(&waiting) == nil && waiting
	}, 2*time.Second, 15*time.Millisecond)
}

func TestFilesHTTPSlowReadAllowsWithdrawal(t *testing.T) {
	f := filesStartHTTP(t)
	i := f.item(1)
	ref := f.upload(i, "bounded.txt")
	i.draft["extensions"] = filesJSON{"files": []any{ref}}
	d := f.submit(i, f.preview(i), 201)
	q := i.path + "/reviews/" + d["review_id"].(string)
	target := filesJSON{"item_id": i.id, "review_id": d["review_id"]}
	r, l := f.read(1, q, 200), f.read(0, q, 200)
	decision := filesJSON{"base": r["base"], "decision": filesJSON{"outcome": "accepted", "criterion_ids": []any{i.criterion}, "reason": nil}}
	ticket := f.ticket(1, "review.decide", target, r["revision"].(string), decision)
	withdraw := filesJSON{"base": l["base"]}
	w := f.ticket(0, "review.withdraw", target, l["revision"].(string), withdraw)
	ctx := t.Context()
	barrier := f.lockStorage()
	response := make(chan filesResponse, 1)
	go func() {
		response <- f.exchange(1, 1, "POST", q+"/decision", decision, ticket["key"].(string), r["revision"].(string))
	}()
	f.waitBlocked(barrier)
	check, err := f.p.Begin(ctx)
	require.NoError(t, err)
	defer check.Rollback(context.Background())
	_, err = check.Exec(ctx, "SELECT id FROM work_items WHERE id=$1 FOR UPDATE NOWAIT", i.id)
	require.NoError(t, err)
	require.NoError(t, check.Rollback(ctx))
	f.decode(f.request(0, 0, "POST", q+"/withdraw", withdraw, w["key"].(string), l["revision"].(string)), 200)
	require.NoError(t, barrier.Rollback(ctx))
	f.decode(<-response, 409)
	require.Equal(t, "withdrawn", f.read(1, q, 200)["void_reason"])
	var n int
	require.NoError(t, f.p.QueryRow(ctx, "SELECT count(*) FROM work_decisions WHERE item_id=$1", i.id).Scan(&n))
	require.Zero(t, n)
}

func TestFilesHTTPStaleProofKeepsTicketOpen(t *testing.T) {
	for _, step := range []struct {
		name      string
		reviewers int
		after     bool
	}{{"item_lock", 1, false}, {"subsequent_check", 1, true}, {"subsequent_check_final_vote", 2, true}} {
		t.Run(step.name, func(t *testing.T) {
			filesCheckProofWindow(t, step.reviewers, step.after)
		})
	}
}

func filesCheckProofWindow(t *testing.T, reviewer int, after bool) {
	f := filesStartHTTP(t)
	i := f.item(reviewer)
	ref := f.upload(i, "proof.txt")
	i.draft["extensions"] = filesJSON{"files": []any{ref}}
	d := f.submit(i, f.preview(i), 201)
	var q, path, revision, kind string
	target := filesJSON{"item_id": i.id}
	accept := func(actor int) filesJSON {
		return filesJSON{"base": f.read(actor, q, 200)["base"], "decision": filesJSON{"outcome": "accepted", "criterion_ids": []any{i.criterion}, "reason": nil}}
	}
	if reviewer == 1 {
		q = i.path + "/reviews/" + d["review_id"].(string)
		target["review_id"] = d["review_id"]
		path, revision, kind = q+"/decision", f.read(reviewer, q, 200)["revision"].(string), "review.decide"
	} else {
		q = i.path + "/rounds/" + d["round_id"].(string)
		target["round_id"] = d["round_id"]
		path, revision, kind = q+"/votes", "V1", "round.vote"
		require.Equal(t, "recorded", f.post(1, kind, path, target, revision, accept(1), 200)["outcome"])
	}
	decision := accept(reviewer)
	ticket := f.ticket(reviewer, kind, target, revision, decision)
	key := ticket["key"].(string)
	ctx := t.Context()
	lock, err := f.p.Begin(ctx)
	require.NoError(t, err)
	defer lock.Rollback(context.Background())
	if after {
		_, err = lock.Exec(ctx, "LOCK TABLE part_delivery_authors IN ACCESS EXCLUSIVE MODE")
	} else {
		_, err = lock.Exec(ctx, "SELECT id FROM work_items WHERE id=$1 FOR UPDATE", i.id)
	}
	require.NoError(t, err)
	response := make(chan filesResponse, 1)
	go func() { response <- f.exchange(0, reviewer, "POST", path, decision, key, revision) }()
	f.waitBlocked(lock)
	var expired time.Time
	require.NoError(t, lock.QueryRow(ctx, "SELECT clock_timestamp()+interval '5 seconds'").Scan(&expired))
	require.Eventually(t, func() bool {
		var late bool
		return f.p.QueryRow(ctx, "SELECT clock_timestamp() >= $1", expired).Scan(&late) == nil && late
	}, 7*time.Second, 100*time.Millisecond)
	require.NoError(t, lock.Rollback(ctx))
	failure := f.decode(<-response, 503)
	require.Equal(t, "file_storage_unavailable", failure["error"].(filesJSON)["details"].(filesJSON)["reason"])
	require.Equal(t, "open", f.read(reviewer, "/operations/"+ticket["op_ref"].(string), 200)["state"])
	require.Equal(t, "pending", f.read(reviewer, q, 200)["status"])
	var decisions, votes int
	require.NoError(t, f.p.QueryRow(ctx, `SELECT (SELECT count(*) FROM work_decisions WHERE item_id=$1),
		(SELECT count(*) FROM review_votes v JOIN review_rounds r ON r.id=v.round_id WHERE r.item_id=$1)`, i.id).Scan(&decisions, &votes))
	require.Zero(t, decisions)
	require.Equal(t, reviewer-1, votes)
	res := f.decode(f.request(1, reviewer, "POST", path, decision, key, revision), 200)
	require.Equal(t, "accepted", res["result"].(filesJSON)["outcome"])
}

func TestFilesHTTPDisabledAllowsExactCancel(t *testing.T) {
	f := filesStartHTTP(t)
	i := f.item(1)
	ref := f.upload(i, "cancel.txt")
	fid := ref["file_id"].(string)
	files := i.path + "/files"
	route := files + "/" + fid
	_, err := f.p.Exec(t.Context(), "UPDATE work_mode SET extensions=extensions-'files' WHERE singleton")
	require.NoError(t, err)
	capabilities := f.read(0, "/capabilities", 200)
	require.NotContains(t, capabilities["features"], "files")
	require.NotContains(t, capabilities["allowed_actions"], "file.reserve")
	require.NotContains(t, capabilities["allowed_actions"], "file.complete")
	require.NotContains(t, capabilities["allowed_actions"], "file.chunk")
	f.read(0, files, 404)
	f.read(0, route, 404)
	f.windows[0] = capabilities["intent_window"].(string)
	target := filesJSON{"item_id": i.id, "file_id": fid}
	condition := fmt.Sprint("U", ref["version"])
	input := filesJSON{"upload_generation": 1}
	f.decode(f.request(1, 1, "POST", "/operations", filesJSON{
		"schema": 1, "intent_id": f.windows[1] + "." + uuid.NewString(), "kind": "file.cancel",
		"target": target, "condition": condition, "input": input,
	}, "", ""), 404)
	result := f.post(0, "file.cancel", route+"/cancel", target, condition, input, 200)
	require.Equal(t, "canceled", result["status"])
	var gone bool
	require.NoError(t, f.p.QueryRow(t.Context(), `SELECT status='canceled' AND released_at IS NOT NULL
		AND NOT EXISTS(SELECT 1 FROM work_file_chunks ch WHERE ch.object_id=f.object_id) FROM work_files f WHERE f.id=$1`, fid).Scan(&gone))
	require.True(t, gone)
}

func TestFilesHTTPTicketValidation(t *testing.T) {
	f := filesStartHTTP(t)
	i := f.item(1)
	reject := func(kind string, target filesJSON, condition string, input filesJSON, want int) {
		t.Helper()
		intent := f.windows[0] + "." + uuid.NewString()
		f.decode(f.request(1, 0, "POST", "/operations", filesJSON{
			"schema": 1, "intent_id": intent, "kind": kind, "target": target, "condition": condition, "input": input,
		}, "", ""), want)
		var n int
		require.NoError(t, f.p.QueryRow(t.Context(), "SELECT count(*) FROM work_operations WHERE user_id=$1 AND intent_id=$2", f.users[0], intent).Scan(&n))
		require.Zero(t, n)
	}
	sum := fmt.Sprintf("%x", sha256.Sum256([]byte("x")))
	valid := filesJSON{"lead_term": i.lead, "target_version": 1, "criterion_id": i.criterion, "name": "sample.txt", "media_type": "text/plain",
		"size": 1, "sha256": sum, "expires_at": time.Now().UTC().Add(9 * 24 * time.Hour).Format(time.RFC3339)}
	reject("file.reserve", i.target, i.revision, filesJSON{}, 422)
	for _, tc := range []struct {
		key   string
		value any
		code  int
	}{
		{"size", 0, 422}, {"size", 10<<20 + 1, 413}, {"target_version", "1", 422}, {"name", "../sample.txt", 422},
		{"media_type", "text/html", 422}, {"sha256", "abcd", 422}, {"expires_at", "tomorrow", 422},
		{"criterion_id", uuid.NewString(), 422}, {"storage_url", "unused", 422},
	} {
		m := filesJSON{}
		for k, v := range valid {
			m[k] = v
		}
		m[tc.key] = tc.value
		reject("file.reserve", i.target, i.revision, m, tc.code)
	}
	res := f.post(0, "file.reserve", i.path+"/files", i.target, i.revision, valid, 201)
	ft := filesJSON{"item_id": i.id, "file_id": res["file_id"]}
	for _, kind := range []string{"file.cancel", "file.complete"} {
		reject(kind, ft, "U1", filesJSON{}, 422)
		reject(kind, ft, "U1", filesJSON{"upload_generation": 0}, 422)
		reject(kind, ft, "U1", filesJSON{"upload_generation": 1, "extra": true}, 422)
	}
	ct := filesJSON{"item_id": i.id, "file_id": res["file_id"], "index": "0"}
	input := filesJSON{"upload_generation": 1, "length": 1, "offset": 0, "sha256": sum}
	reject("file.chunk", ct, "C2", input, 409)
	reject("file.chunk", ct, "C1", filesJSON{}, 422)
	input["offset"] = 1
	reject("file.chunk", ct, "C1", input, 422)
	input["offset"], input["length"] = 0, (1<<20)+1
	reject("file.chunk", ct, "C1", input, 413)
	r := f.post(0, "file.cancel", i.path+"/files/"+res["file_id"].(string)+"/cancel", ft, "U1", filesJSON{"upload_generation": 1}, 200)
	require.Equal(t, "canceled", r["status"])
}

func TestFilesHTTPLeaveDuringDownload(t *testing.T) {
	f := filesStartHTTP(t)
	i := f.item(1)
	term := filesHTTPSeat(f.read(0, i.path, 200), "R1")
	require.NotEmpty(t, term)
	name := "no-replay-after-leave.txt"
	ref := f.upload(i, name)
	i.draft["extensions"] = filesJSON{"files": []any{ref}}
	d := f.submit(i, f.preview(i), 201)
	link := i.path + "/deliveries/" + d["delivery_id"].(string) + "/files/" + ref["file_id"].(string) + "/chunks/0"
	target := filesJSON{"item_id": i.id, "term_id": term}
	input := filesJSON{"actor_term": term, "reason_code": "leave"}
	ticket := f.ticket(1, "term.end", target, "T1", input)
	ctx := t.Context()
	lock := f.lockStorage()
	get := func(actor int) <-chan filesResponse {
		ch := make(chan filesResponse, 1)
		go func() { ch <- f.exchange(1, actor, "GET", link, nil, "", "") }()
		return ch
	}
	deny := func(rep filesResponse) {
		t.Helper()
		f.decode(rep, 404)
		require.Empty(t, rep.header.Get("Content-Disposition"))
		require.NotContains(t, string(rep.body), name)
	}
	select {
	case w := <-get(2):
		deny(w)
	case <-time.After(2 * time.Second):
		t.Fatal("unauthorized request reached file storage")
	}
	reading := get(1)
	f.waitBlocked(lock)
	leaving := make(chan filesResponse, 1)
	go func() {
		leaving <- f.exchange(0, 1, "POST", i.path+"/terms/"+term+"/end", input, ticket["key"].(string), "T1")
	}()
	select {
	case w := <-leaving:
		f.decode(w, 200)
	case <-time.After(2 * time.Second):
		t.Fatal("file storage blocked a term exit")
	}
	require.NoError(t, lock.Rollback(ctx))
	deny(<-reading)
	deny(<-get(1))
	w := <-get(0)
	require.NoError(t, w.err)
	require.Equal(t, 200, w.code)
	require.Equal(t, "immutable "+name, string(w.body))
}

func TestFilesHTTPRevokeDuringDownload(t *testing.T) {
	f := filesStartHTTP(t)
	i := f.item(1)
	ref := f.upload(i, "hold.txt")
	i.draft["extensions"] = filesJSON{"files": []any{ref}}
	del := f.submit(i, f.preview(i), 201)
	fid := ref["file_id"].(string)
	observation := f.observation(fid, "revoked")
	dir := i.path + "/deliveries/" + del["delivery_id"].(string) + "/files"
	link := dir + "/" + fid + "/chunks/0"
	ctx := t.Context()
	lock := f.lockStorage()
	reading := make(chan filesResponse, 1)
	go func() { reading <- f.exchange(1, 1, "GET", link, nil, "", "") }()
	f.waitBlocked(lock)
	revoke, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	require.NoError(t, f.handler.RecordFileAvailability(revoke, observation))
	var job string
	require.NoError(t, f.p.QueryRow(ctx, `SELECT e.id::text FROM work_file_erasure e
		JOIN work_files f ON f.object_id=e.locator JOIN work_reviews r ON r.item_id=f.item_id
		WHERE f.id=$1 AND f.availability='revoked' AND f.released_at IS NULL
		AND e.requested_at IS NOT NULL AND e.completed_at IS NULL AND e.attempts=1
		AND r.status='void' AND r.void_reason='file_unavailable'
		AND NOT EXISTS(SELECT 1 FROM work_decisions WHERE item_id=f.item_id)`, fid).Scan(&job))
	require.NoError(t, lock.Rollback(ctx))
	for _, w := range []filesResponse{<-reading, f.request(0, 1, "GET", link, nil, "", "")} {
		f.decode(w, 410)
		require.Empty(t, w.header.Get("Content-Disposition"))
		require.NotContains(t, string(w.body), "immutable hold.txt")
	}
	require.Equal(t, "revoked", f.read(1, dir, 200)["files"].([]any)[0].(filesJSON)["availability"])
	_, err := f.p.Exec(ctx, "UPDATE work_file_erasure SET next_at=clock_timestamp() WHERE id=$1", job)
	require.NoError(t, err)
	require.NoError(t, f.handler.Tick(ctx))
	var removed bool
	require.NoError(t, f.p.QueryRow(ctx, `SELECT NOT EXISTS (SELECT 1 FROM work_file_chunks WHERE object_id=$1)
		AND EXISTS(SELECT 1 FROM work_file_erasure WHERE id=$2 AND completed_at IS NOT NULL
		AND locator IS NULL AND attempts=2 AND removed_chunks=1)`, observation.ObjectID, job).Scan(&removed))
	require.True(t, removed)
}

func TestFilesHTTPCompletionCannotUndoCancellation(t *testing.T) {
	f := filesStartHTTP(t)
	i := f.item(1)
	payload := []byte("cancel during verification")
	hash := fmt.Sprintf("%x", sha256.Sum256(payload))
	r := f.post(0, "file.reserve", i.path+"/files", i.target, i.revision, filesJSON{
		"lead_term": i.lead, "target_version": 1, "criterion_id": i.criterion, "name": "stop.txt", "media_type": "text/plain",
		"size": len(payload), "sha256": hash, "expires_at": time.Now().Add(9 * 24 * time.Hour).UTC().Format(time.RFC3339),
	}, 201)
	fid := r["file_id"].(string)
	route := i.path + "/files/" + fid
	target := filesJSON{"item_id": i.id, "file_id": fid}
	chunk := f.ticket(0, "file.chunk", filesJSON{"item_id": i.id, "file_id": fid, "index": "0"}, "C1",
		filesJSON{"upload_generation": r["upload_generation"], "offset": 0, "length": len(payload), "sha256": hash})
	f.decode(f.request(0, 0, "PUT", route+"/chunks/0", payload, chunk["key"].(string), "C1"), 200)
	info := f.read(0, route, 200)
	require.Equal(t, "uploaded", info["status"])
	body := filesJSON{"upload_generation": r["upload_generation"]}
	cond := fmt.Sprint("U", info["version"])
	complete := f.ticket(0, "file.complete", target, cond, body)
	cancel := f.ticket(0, "file.cancel", target, cond, body)
	ctx := t.Context()
	lock := f.lockStorage()
	pending := make(chan filesResponse, 1)
	go func() { pending <- f.exchange(1, 0, "POST", route+"/complete", body, complete["key"].(string), cond) }()
	f.waitBlocked(lock)
	for _, replay := range []bool{false, true} {
		canceled := make(chan filesResponse, 1)
		go func() { canceled <- f.exchange(0, 0, "POST", route+"/cancel", body, cancel["key"].(string), cond) }()
		select {
		case w := <-canceled:
			out := f.decode(w, 200)
			require.Equal(t, replay, out["replayed"])
			require.Equal(t, "canceled", out["result"].(filesJSON)["status"])
		case <-time.After(2 * time.Second):
			t.Fatal("an in-progress file verification delayed cancellation")
		}
	}
	require.NoError(t, lock.Rollback(ctx))
	f.decode(<-pending, 409)
	require.Equal(t, "rejected", f.read(0, "/operations/"+complete["op_ref"].(string), 200)["state"])
	var job string
	require.NoError(t, f.p.QueryRow(ctx, `SELECT e.id::text FROM work_file_erasure e
		JOIN work_files f ON f.object_id=e.locator
		WHERE f.id=$1 AND f.status='canceled' AND f.scan_until IS NULL AND f.released_at IS NULL
		AND e.requested_at IS NOT NULL AND e.completed_at IS NULL AND e.attempts=1`, fid).Scan(&job))
	_, err := f.p.Exec(ctx, "UPDATE work_file_erasure SET next_at=clock_timestamp() WHERE id=$1", job)
	require.NoError(t, err)
	require.NoError(t, f.handler.Tick(ctx))
	after := f.read(0, route, 200)
	require.Equal(t, "canceled", after["status"])
	require.Empty(t, after["received"])
}
