package collaboration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

type shareProbe struct {
	*reviewProbe
	session string
	windows map[string]string
}

func shareDatabase(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("SHARE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("SHARE_TEST_DATABASE_URL requires a dedicated local PostgreSQL 16 test database")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)
	require.True(t, strings.HasSuffix(cfg.ConnConfig.Database, "_share_test"))
	host := cfg.ConnConfig.Host
	require.True(t, host == "127.0.0.1" || host == "::1" || strings.HasPrefix(host, "/"))
	return dsn
}

func newShareProbe(t *testing.T) *shareProbe {
	t.Helper()
	dsn := shareDatabase(t)
	t.Setenv("REVIEWS_TEST_DATABASE_URL", dsn)
	t.Setenv("WORK_NEXT_FEATURES", "desk:on,snapshots:on,annotations:on")
	t.Setenv("WORK_NEXT_PILOT_USERS", "*")
	p := &shareProbe{reviewProbe: newReviewProbe(t, 1), windows: map[string]string{}}
	p.cfg.WorkExtensions += ",sessions:on"
	p.exec("UPDATE work_mode SET verified=true,extensions=$1 WHERE singleton", p.cfg.WorkFeatureModes())
	if p.installed("work_next_policies") {
		for n := range p.api {
			pool, err := pgxpool.New(t.Context(), dsn)
			require.NoError(t, err)
			t.Cleanup(pool.Close)
			rt := runtime.NewService(pool, p.cfg)
			rt.ConfigureCoreRuntime(uuid.New())
			h := collaboration.NewHandler(pool, p.cfg, rt)
			require.NoError(t, h.Prepare(t.Context()))
			api := echo.New()
			api.HTTPErrorHandler = func(err error, c echo.Context) {
				if !c.Response().Committed {
					_ = httpx.SendError(c, err)
				}
			}
			h.Register(api.Group("/api/v1"), auth.JWTMiddlewareWithUserStatus(p.cfg.JWTSecret, auth.NewDBUserStatusChecker(pool)))
			ctx, cancel := context.WithCancel(t.Context())
			rt.StartCoreAttemptCancellationCoordinator(ctx)
			t.Cleanup(func() {
				cancel()
				end, stop := context.WithTimeout(context.Background(), 10*time.Second)
				defer stop()
				_, err := pool.Exec(end, "UPDATE work_next_instances SET retired_at=clock_timestamp() WHERE instance_id=$1 AND retired_at IS NULL", h.NextInstanceID())
				require.NoError(t, err)
			})
			h.Start(ctx)
			p.api[n].Close()
			srv := httptest.NewServer(api)
			t.Cleanup(srv.Close)
			srv.Client().Timeout = 20 * time.Second
			srv.Client().CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
			p.api[n] = srv
		}
		p.exec("UPDATE work_next_policies SET mode='on' WHERE feature IN ('desk','snapshots','annotations')")
	}
	return p
}

func shareRaceBatches(t *testing.T, maximum int, run func(*testing.T, int)) {
	t.Helper()
	total := 1
	if os.Getenv("SHARE_RACE_MATRIX") == "1" {
		total = 100
	}
	for at := 0; at < total; at += maximum {
		n := min(total-at, maximum)
		t.Run(fmt.Sprintf("%03d-%03d", at+1, at+n), func(t *testing.T) { run(t, n) })
	}
}

func (p *shareProbe) installed(table string) bool {
	p.t.Helper()
	var ok bool
	require.NoError(p.t, p.pool.QueryRow(p.t.Context(), "SELECT to_regclass($1) IS NOT NULL", "public."+table).Scan(&ok))
	return ok
}

func (p *shareProbe) shareSession() {
	p.t.Helper()
	agent, _, _ := p.sourceAgent()
	s := p.write(reviewWrite{"O", "session.create", "/sessions", "", reviewJSON{}, reviewJSON{"agent_id": agent, "title": "Origin before disclosure"}}, 201)
	p.session = s["session_id"].(string)
}

func (p *shareProbe) sendText(body string) string {
	p.t.Helper()
	return p.sendTurn(reviewWrite{"O", "session.send", "/sessions/" + p.session + "/messages", "", reviewJSON{"session_id": p.session}, reviewJSON{"text": body, "reference": nil}})
}

func (p *shareProbe) sendTurn(w reviewWrite) string {
	p.t.Helper()
	turn := p.write(w, 201)["turn_id"].(string)
	require.Eventually(p.t, func() bool {
		var done bool
		return p.pool.QueryRow(p.t.Context(), "SELECT r.status='success' FROM runs r JOIN work_session_turns t ON r.id=t.run_id WHERE t.id=$1", turn).Scan(&done) == nil && done
	}, 10*time.Second, 10*time.Millisecond)
	return turn
}

func (p *shareProbe) toggleSource(enabled bool) {
	p.t.Helper()
	if p.installed("work_source_policy") {
		p.exec("UPDATE work_source_policy SET allowed=$1 WHERE singleton", enabled)
	}
}

func (p *shareProbe) wire(n int, who, path, key, condition string, body reviewJSON) reviewResponse {
	method := http.MethodGet
	var data []byte
	if body != nil {
		method = http.MethodPost
		data, _ = json.Marshal(body)
	}
	srv := p.api[n]
	req, err := http.NewRequestWithContext(p.t.Context(), method, srv.URL+"/api/v1/collaboration/next"+path, bytes.NewReader(data))
	if err != nil {
		return reviewResponse{}
	}
	if token := p.token[who]; token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	req.Header.Set("X-Collaboration-Schema", "2")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", "https://reviews.example.test")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	if condition != "" {
		req.Header.Set("If-Match", fmt.Sprintf("%q", condition))
	}
	res, err := srv.Client().Do(req)
	if err != nil {
		return reviewResponse{}
	}
	defer res.Body.Close()
	var out reviewJSON
	if err = json.NewDecoder(res.Body).Decode(&out); err != nil {
		return reviewResponse{status: res.StatusCode}
	}
	if res.StatusCode < 300 && !strings.Contains(res.Header.Get("Cache-Control"), "no-store") {
		return reviewResponse{status: -1}
	}
	return reviewResponse{status: res.StatusCode, body: out}
}

func (p *shareProbe) read(who, path string, want int) reviewJSON {
	p.t.Helper()
	return p.check("GET "+path, p.wire(0, who, path, "", "", nil), want)
}

func (p *shareProbe) rows(who, path string) []any {
	p.t.Helper()
	return p.read(who, path, 200)["items"].([]any)
}

func (p *shareProbe) only(who, path string) reviewJSON {
	p.t.Helper()
	rows := p.rows(who, path)
	require.Len(p.t, rows, 1, path)
	return rows[0].(reviewJSON)
}

func (p *shareProbe) find(who, path, field, key string) reviewJSON {
	p.t.Helper()
	for _, v := range p.rows(who, path) {
		if row := v.(reviewJSON); row[field] == key {
			return row
		}
	}
	p.t.Fatalf("missing %s in %s", field, path)
	return nil
}

func (p *shareProbe) sign(w reviewWrite) reviewResponse {
	p.t.Helper()
	if p.windows[w.who] == "" {
		value := p.read(w.who, "/capabilities?schema=2", 200)["intent_window"]
		window, _ := value.(string)
		if m, ok := value.(reviewJSON); ok {
			window, _ = m["ref"].(string)
		}
		require.NotEmpty(p.t, window)
		p.windows[w.who] = window
	}
	var condition any
	if w.condition != "" {
		condition = w.condition
	}
	body := reviewJSON{"schema": 2, "kind": w.kind, "intent_id": p.windows[w.who] + "." + uuid.NewString(), "target": w.target, "condition": condition, "input": w.input}
	return p.wire(0, w.who, "/operations", "", "", body)
}

func (p *shareProbe) signed(w reviewWrite) reviewJSON {
	p.t.Helper()
	return p.check(w.kind+" ticket", p.sign(w), 201)
}

func (p *shareProbe) commitAt(n int, w reviewWrite, ticket reviewJSON) reviewResponse {
	return p.wire(n, w.who, w.path, ticket["key"].(string), w.condition, w.input)
}

func (p *shareProbe) commit(w reviewWrite, ticket reviewJSON, want int) reviewJSON {
	p.t.Helper()
	result := p.check(w.kind, p.commitAt(1, w, ticket), want)
	if want >= 400 {
		return result
	}
	require.Equal(p.t, "committed", result["state"])
	require.Equal(p.t, ticket["op_ref"], result["op_ref"])
	return result["result"].(reviewJSON)
}

func (p *shareProbe) actNext(w reviewWrite, want int) reviewJSON {
	p.t.Helper()
	r := p.sign(w)
	if r.status != 201 && want >= 400 {
		return p.check(w.kind+" ticket", r, want)
	}
	return p.commit(w, p.check(w.kind+" ticket", r, 201), want)
}

func (p *shareProbe) noDisclosure(w reviewWrite, allowed ...int) {
	p.t.Helper()
	reply := p.sign(w)
	if reply.status == 201 {
		reply = p.commitAt(1, w, reply.body)
	}
	require.Contains(p.t, allowed, reply.status, w.kind)
	require.NotContains(p.t, reply.body, "result")
}

func (p *shareProbe) raceNext(a, b reviewWrite) [2]reviewResponse {
	p.t.Helper()
	tickets := [2]reviewJSON{p.signed(a), p.signed(b)}
	start, done := make(chan struct{}), make(chan struct{}, 2)
	var results [2]reviewResponse
	for n, w := range []reviewWrite{a, b} {
		go func() {
			<-start
			results[n] = p.commitAt(n, w, tickets[n])
			done <- struct{}{}
		}()
	}
	close(start)
	<-done
	<-done
	wins := 0
	for _, res := range results {
		require.Contains(p.t, []int{200, 201, 404, 409}, res.status)
		if res.status < 300 {
			wins++
		}
	}
	require.Equal(p.t, 1, wins)
	return results
}

func (p *shareProbe) sweep() {
	p.t.Helper()
	require.NoError(p.t, collaboration.NewHandler(p.pool, p.cfg, nil).Tick(p.t.Context()))
}

func (p *shareProbe) downRejected(file string) {
	p.t.Helper()
	content, err := os.ReadFile("../../migrations/" + file + ".down.sql")
	require.NoError(p.t, err)
	conn, err := p.pool.Acquire(p.t.Context())
	require.NoError(p.t, err)
	defer conn.Release()
	defer conn.Exec(context.Background(), "ROLLBACK")
	_, err = conn.Exec(p.t.Context(), string(content), pgx.QueryExecModeSimpleProtocol)
	var pe *pgconn.PgError
	require.ErrorAs(p.t, err, &pe)
	require.Equal(p.t, "55000", pe.Code)
}
