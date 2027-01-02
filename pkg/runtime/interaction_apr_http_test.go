package runtime_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/interaction"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"
)

type aprJSON = map[string]any

const aprRoot = "/api/v1/interactions"

type aprHTTP struct {
	t       *testing.T
	server  *httptest.Server
	drop    atomic.Bool
	dropped atomic.Int32
}

func aprServe(t *testing.T, handler http.Handler) *aprHTTP {
	t.Helper()
	h := &aprHTTP{t: t}
	h.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" && h.drop.CompareAndSwap(true, false) {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, r)
			h.dropped.Store(int32(rec.Code))
			panic(http.ErrAbortHandler)
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(h.server.Close)
	return h
}

func aprReplica(t *testing.T, f *interactionFixture, mode string) *aprHTTP {
	t.Helper()
	pool, err := pgxpool.New(t.Context(), f.pool.Config().ConnString())
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	server := echo.New()
	server.HTTPErrorHandler = func(err error, c echo.Context) { _ = httpx.SendError(c, err) }
	handler := runtime.NewHandler(runtime.NewService(pool, f.cfg), f.cfg)
	jwt := auth.JWTMiddlewareWithUserStatus(presenceJWTSecret, auth.NewDBUserStatusChecker(pool))
	handler.RegisterInteractions(nil, server.Group("/api/v1"), jwt, mode)
	return aprServe(t, server)
}

func (h *aprHTTP) request(token, method, path string, body any) *http.Request {
	h.t.Helper()
	var data []byte
	if raw, ok := body.(string); ok {
		data = []byte(raw)
	} else if body != nil {
		var err error
		data, err = json.Marshal(body)
		require.NoError(h.t, err)
	}
	req, err := http.NewRequestWithContext(h.t.Context(), method, h.server.URL+path, bytes.NewReader(data))
	require.NoError(h.t, err)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return req
}

type aprReply struct {
	code   int
	data   []byte
	header http.Header
	err    error
}

func (h *aprHTTP) send(req *http.Request) aprReply {
	resp, err := h.server.Client().Do(req)
	if err != nil {
		return aprReply{err: err}
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	return aprReply{resp.StatusCode, data, resp.Header, err}
}

func (h *aprHTTP) check(resp aprReply, code int) aprJSON {
	h.t.Helper()
	require.NoError(h.t, resp.err)
	require.Equal(h.t, code, resp.code)
	require.Equal(h.t, "private, no-store", resp.header.Get("Cache-Control"))
	var obj aprJSON
	require.NoError(h.t, json.Unmarshal(resp.data, &obj))
	return obj
}

func (h *aprHTTP) web(token, method, path string, body any, code int) aprJSON {
	h.t.Helper()
	return h.check(h.send(h.request(token, method, aprRoot+path, body)), code)
}

func (h *aprHTTP) worker(f *interactionFixture, body aprJSON, code int) aprJSON {
	h.t.Helper()
	id := body["attempt_identity"].(runtime.AttemptIdentity)
	req := h.request(f.token, "POST", "/api/v1/agent-runtime/runs/"+id.RunID.String()+"/interactions", body)
	req.Header.Set(runtime.RuntimeNodeIDHeader, f.principal.NodeID.String())
	req.Header.Set(runtime.RuntimeAttachmentIDHeader, f.principal.AttachmentID.String())
	return h.check(h.send(req), code)
}

func aprTool() aprJSON {
	return aprJSON{"kind": "approval", "tool": "private_apr_tool", "environment": "sandbox", "arguments": aprJSON{"text": "private arguments sentinel", "count": json.Number("9007199254740993")}}
}

func aprAnswer(detail aprJSON, decision string) aprJSON {
	in := aprJSON{"decision": decision, "args_binding": detail["args_binding"], "policy_version": detail["policy_version"]}
	if decision == "answer" {
		in["answer"] = "private reply sentinel"
	}
	return in
}

func aprOnly(t *testing.T, obj aprJSON, fields ...string) {
	t.Helper()
	require.Len(t, obj, len(fields))
	for _, field := range fields {
		require.Contains(t, obj, field)
	}
}

func aprVerifyReceipt(t *testing.T, obj aprJSON, ref, kind, decision, ack, execution string) {
	t.Helper()
	aprOnly(t, obj, "request_ref", "kind", "decision", "decided_at", "ack_state", "execution_state", "checked_at", "allowed")
	require.Equal(t, ref, obj["request_ref"])
	require.Equal(t, kind, obj["kind"])
	require.Equal(t, decision, obj["decision"])
	require.Equal(t, ack, obj["ack_state"])
	require.Equal(t, execution, obj["execution_state"])
	require.Equal(t, []any{"lookup"}, obj["allowed"])
	decided, err := time.Parse(time.RFC3339Nano, obj["decided_at"].(string))
	require.NoError(t, err)
	checked, err := time.Parse(time.RFC3339Nano, obj["checked_at"].(string))
	require.NoError(t, err)
	require.False(t, checked.Before(decided))
	raw, err := json.Marshal(obj)
	require.NoError(t, err)
	for _, text := range []string{"sentinel", "private_apr_tool", "args_binding", "prompt", "argument", "child_run", "credential", "policy_version", "run_id", "attempt_id", "answered_by", "actor_id"} {
		require.NotContains(t, string(raw), text)
	}
}

func TestInteractionAPRLostResponse(t *testing.T) {
	for _, tc := range []struct{ decision, record, execution string }{
		{"approve", "approve", "unknown"}, {"deny", "deny", "not_applicable"}, {"answer", "responded", "not_applicable"},
	} {
		t.Run(tc.decision, func(t *testing.T) {
			f := newInteractionFixture(t, interaction.Feature, interaction.SandboxToolFeature, interaction.QuestionFeature)
			f.enable(true, "fixed", "ask", "owner")
			f.start(true)
			one, two := aprServe(t, f.echo), aprReplica(t, f, "on")
			request, actor, excluded := aprTool(), f.owner, f.caller
			if tc.decision == "answer" {
				request, actor, excluded = interactionQuestion(), f.caller, f.owner
			}
			msg := f.submit(request)
			reply := one.worker(f, msg, 200)
			first := presenceJWT(t, actor)
			second, err := auth.GenerateToken(actor.String(), presenceJWTSecret, 2*time.Hour)
			require.NoError(t, err)
			require.NotEqual(t, first, second)
			pending := one.web(first, "GET", "", nil, 200)["items"].([]any)
			require.Len(t, pending, 1)
			detail := pending[0].(aprJSON)
			ref := detail["id"].(string)
			path := "/" + ref
			require.Equal(t, reply["args_binding"], detail["args_binding"])
			answer := aprAnswer(detail, tc.decision)
			one.drop.Store(true)
			resp := one.send(one.request(first, "POST", aprRoot+path+"/answer", answer))
			require.True(t, errors.Is(resp.err, io.EOF))
			require.EqualValues(t, 200, one.dropped.Load())
			two.web(second, "GET", path, nil, 404)
			two.web(second, "POST", path+"/answer", answer, 409)
			one.server.Close()
			receipt := two.web(second, "GET", path+"/receipt", nil, 200)
			aprVerifyReceipt(t, receipt, ref, request["kind"].(string), tc.record, "pending", tc.execution)
			for _, person := range []uuid.UUID{excluded, f.other} {
				token := presenceJWT(t, person)
				two.web(token, "GET", path+"/receipt", nil, 404)
				require.Empty(t, two.web(token, "GET", "/receipts", nil, 200)["items"])
			}
			_, err = f.pool.Exec(t.Context(), `DELETE FROM notifications WHERE resource_id=$1`, ref)
			require.NoError(t, err)
			restarted := aprServe(t, f.echo)
			wait := restarted.worker(f, interactionPoll(msg, reply, "wait"), 200)
			require.Equal(t, tc.decision, wait["decision"])
			if tc.decision == "answer" {
				require.Equal(t, answer["answer"], wait["answer"])
			}
			early := two.web(second, "GET", path+"/receipt", nil, 200)
			require.Equal(t, "pending", early["ack_state"])
			ack := interactionPoll(msg, reply, "ack")
			for range 2 {
				restarted.worker(f, ack, 200)
			}
			after := two.web(second, "GET", path+"/receipt", nil, 200)
			aprVerifyReceipt(t, after, ref, request["kind"].(string), tc.record, "delivered", tc.execution)
			require.Equal(t, receipt["decided_at"], after["decided_at"])
			history := two.web(second, "GET", "/receipts", nil, 200)
			require.Nil(t, history["next"])
			require.Len(t, history["items"], 1)
			aprVerifyReceipt(t, history["items"].([]any)[0].(aprJSON), ref, request["kind"].(string), tc.record, "delivered", tc.execution)
			var n int
			require.NoError(t, f.pool.QueryRow(t.Context(), `SELECT count(*) FROM interaction_receipts r JOIN interaction_requests i ON i.id=r.request_ref
WHERE r.actor_id=$1 AND r.request_ref=$2 AND r.decided_at=i.answered_at AND r.decision=$3 AND r.ack_state='delivered' AND i.answered_by=$1 AND i.acknowledged_at IS NOT NULL`, actor, ref, tc.record).Scan(&n))
			require.Equal(t, 1, n)
			t.Logf("V03 W09 W10 lost reply, new login, late wait, repeated ACK: %s persisted once, execution %s", tc.record, tc.execution)
		})
	}
}

func (h *aprHTTP) pageAll(token, path string, limit int) []aprJSON {
	h.t.Helper()
	var results []aprJSON
	q := url.Values{}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	} else {
		limit = 20
	}
	seen := map[string]bool{}
	var last time.Time
	lastID := ""
	for {
		endpoint := path
		if len(q) > 0 {
			endpoint += "?" + q.Encode()
		}
		page := h.web(token, "GET", endpoint, nil, 200)
		aprOnly(h.t, page, "items", "next")
		items := page["items"].([]any)
		require.LessOrEqual(h.t, len(items), limit)
		for _, entry := range items {
			row := entry.(aprJSON)
			ref, when := "id", "deadline"
			if path == "/pending-page" {
				aprOnly(h.t, row, "id", "kind", "status", "deadline")
				require.Equal(h.t, "pending", row["status"])
			} else {
				ref, when = "request_ref", "decided_at"
			}
			id := row[ref].(string)
			require.False(h.t, seen[id])
			seen[id] = true
			at, err := time.Parse(time.RFC3339Nano, row[when].(string))
			require.NoError(h.t, err)
			if lastID != "" {
				if path == "/pending-page" {
					require.True(h.t, at.After(last) || at.Equal(last) && id > lastID)
				} else {
					require.True(h.t, at.Before(last) || at.Equal(last) && id < lastID)
				}
			}
			last, lastID = at, id
			results = append(results, row)
		}
		if page["next"] == nil {
			break
		}
		require.Len(h.t, items, limit)
		next := page["next"].(string)
		require.NotEmpty(h.t, next)
		require.NotContains(h.t, next, lastID)
		require.NotEqual(h.t, q.Get("cursor"), next)
		q.Set("cursor", next)
		require.Less(h.t, len(results), 1024)
	}
	return results
}

func TestInteractionAPRIndependentPages101(t *testing.T) {
	cfg := runtime.DefaultRuntimeLeaseConfig()
	cfg.LeaseTTL = 2 * time.Minute
	f := newInteractionLeaseFixture(t, cfg, interaction.Feature, interaction.QuestionFeature, interaction.SandboxToolFeature)
	f.enable(true, "fixed", "ask", "owner")
	ctx := t.Context()
	_, err := f.pool.Exec(ctx, `UPDATE work_accounts SET pilot=false,eligible=false WHERE user_id=$1`, f.caller)
	require.NoError(t, err)
	one, two := aprServe(t, f.echo), aprReplica(t, f, "on")
	type submission struct{ message, reply aprJSON }
	submissions := map[string]submission{}
	for i := range 101 {
		if i%32 == 0 {
			f.start(true)
		}
		for _, body := range []aprJSON{interactionQuestion(), aprTool()} {
			msg := f.submit(body)
			msg["remaining_ms"] = 120000
			reply := one.worker(f, msg, 200)
			submissions[reply["args_binding"].(string)] = submission{msg, reply}
		}
	}
	_, err = f.pool.Exec(ctx, `UPDATE interaction_requests SET deadline=(SELECT min(deadline) FROM interaction_requests)`)
	require.NoError(t, err)
	for _, actor := range []uuid.UUID{f.owner, f.caller} {
		var last submission
		token := presenceJWT(t, actor)
		legacy := one.web(token, "GET", "", nil, 200)["items"].([]any)
		require.Len(t, legacy, 100)
		rows := one.pageAll(token, "/pending-page", 0)
		require.Len(t, rows, 101)
		all := two.pageAll(token, "/pending-page", 100)
		require.Equal(t, rows, all)
		tx, err := f.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly, IsoLevel: pgx.RepeatableRead})
		require.NoError(t, err)
		defer tx.Rollback(ctx)
		var at time.Time
		require.NoError(t, tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&at))
		front, after, err := f.svc.PendingInteractions(ctx, tx, actor, nil, 100, at)
		require.NoError(t, err)
		require.Len(t, front, 100)
		require.NotNil(t, after)
		tail, next, err := f.svc.PendingInteractions(ctx, tx, actor, after, 100, at)
		require.NoError(t, err)
		require.Len(t, tail, 1)
		require.Nil(t, next)
		require.Equal(t, rows[100]["id"], tail[0].ID.String())
		require.NoError(t, tx.Commit(ctx))
		kind, decision, record, execution := "approval", "approve", "approve", "unknown"
		if actor == f.caller {
			kind, decision, record, execution = "question", "answer", "responded", "not_applicable"
		}
		for i := 100; i >= 0; i-- {
			ref := rows[i]["id"].(string)
			detail := one.web(token, "GET", "/"+ref, nil, 200)
			require.Equal(t, kind, detail["kind"])
			if kind == "question" {
				require.Equal(t, interactionQuestion()["prompt"], detail["prompt"])
			} else {
				require.Equal(t, "private arguments sentinel", detail["arguments"].(aprJSON)["text"])
			}
			body := aprAnswer(detail, decision)
			if i == 100 {
				last = submissions[detail["args_binding"].(string)]
				require.NotNil(t, last.message)
				one.drop.Store(true)
				lost := one.send(one.request(token, "POST", aprRoot+"/"+ref+"/answer", body))
				require.True(t, errors.Is(lost.err, io.EOF))
				require.EqualValues(t, 200, one.dropped.Load())
			} else {
				two.web(token, "POST", "/"+ref+"/answer", body, 200)
			}
		}
		require.Empty(t, two.pageAll(token, "/pending-page", 20))
		second, err := auth.GenerateToken(actor.String(), presenceJWTSecret, 2*time.Hour)
		require.NoError(t, err)
		receipts := two.pageAll(second, "/receipts", 0)
		require.Len(t, receipts, 101)
		for i, row := range receipts {
			aprVerifyReceipt(t, row, rows[i]["id"].(string), kind, record, "pending", execution)
		}
		require.Equal(t, rows[100]["id"], receipts[100]["request_ref"])
		firstRef := rows[100]["id"].(string)
		one.worker(f, interactionPoll(last.message, last.reply, "ack"), 200)
		delivery := two.pageAll(second, "/receipts", 100)
		require.Len(t, delivery, 101)
		aprVerifyReceipt(t, delivery[100], firstRef, kind, record, "delivered", execution)
		require.Equal(t, receipts[100]["decided_at"], delivery[100]["decided_at"])
		two.web(second, "GET", "/"+firstRef, nil, 404)
		aprVerifyReceipt(t, two.web(second, "GET", "/"+firstRef+"/receipt", nil, 200), firstRef, kind, record, "delivered", execution)
		t.Logf("W04 X46 V03 old=100 own pending=101 own receipts=101 M off, %s first approval page and last receipt page verified", kind)
	}
	require.Empty(t, one.pageAll(presenceJWT(t, f.other), "/receipts", 0))
}

func TestInteractionAPRPageScope(t *testing.T) {
	f := newInteractionFixture(t, interaction.Feature, interaction.QuestionFeature)
	f.enable(true, "fixed", "fixed", "owner")
	f.start(true)
	h := aprServe(t, f.echo)
	token := presenceJWT(t, f.caller)
	alternative, err := auth.GenerateToken(f.caller.String(), presenceJWTSecret, 3*time.Hour)
	require.NoError(t, err)
	for range 4 {
		h.worker(f, f.submit(interactionQuestion()), 200)
	}
	for _, entry := range f.pending(f.caller)[:2] {
		d := entry.(aprJSON)
		h.web(token, "POST", "/"+d["id"].(string)+"/answer", aprAnswer(d, "answer"), 200)
	}
	for _, route := range []string{"/pending-page", "/receipts"} {
		h.web("", "GET", route, nil, 401)
		h.web(f.token, "GET", route, nil, 401)
		for _, q := range []string{"?limit=0", "?limit=101", "?limit=-1", "?limit=", "?limit=1&limit=2", "?foo=bar", "?cursor=", "?cursor=x&cursor=y", "?offset=1", "?limit=%ZZ"} {
			h.web(token, "GET", route+q, nil, 400)
		}
		dup := h.request(token, "GET", aprRoot+route, nil)
		dup.Header.Add("Authorization", "Bearer "+alternative)
		h.check(h.send(dup), 401)
		page := h.web(token, "GET", route+"?limit=1", nil, 200)
		cursor := page["next"].(string)
		q := "?limit=1&cursor=" + url.QueryEscape(cursor)
		h.web(token, "GET", route+q, nil, 200)
		h.web(alternative, "GET", route+q, nil, 400)
		h.web(presenceJWT(t, f.other), "GET", route+q, nil, 400)
		h.web(token, "GET", route+q+"a", nil, 400)
		other := "/receipts"
		if route == other {
			other = "/pending-page"
		}
		h.web(token, "GET", other+q, nil, 400)
		h.web(token, "GET", route+"?limit=2&cursor="+url.QueryEscape(cursor), nil, 400)
	}
	ref := h.web(token, "GET", "/receipts", nil, 200)["items"].([]any)[0].(aprJSON)["request_ref"].(string)
	h.web(token, "GET", "/"+ref+"/receipt?include=answer", nil, 400)
	h.web(token, "GET", "/"+uuid.NewString()+"/receipt", nil, 404)
	h.web(token, "GET", "/not-a-uuid/receipt", nil, 400)
	h.web(token, "GET", "/"+strings.ToUpper(ref)+"/receipt", nil, 400)
	h.web(token, "GET", "/"+f.pending(f.caller)[0].(aprJSON)["id"].(string)+"/receipt", nil, 404)
	t.Log("W13 anonymous, wrong account, foreign login, token, forged cursor, duplicate query, malformed filter denied")
}

func aprAfterBlocked(t *testing.T, ctx context.Context, f *interactionFixture, pid uint32) {
	t.Helper()
	require.Eventually(t, func() bool {
		var blocked bool
		err := f.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND $1=ANY(pg_blocking_pids(pid)))`, pid).Scan(&blocked)
		return err == nil && blocked
	}, 3*time.Second, 10*time.Millisecond)
}
