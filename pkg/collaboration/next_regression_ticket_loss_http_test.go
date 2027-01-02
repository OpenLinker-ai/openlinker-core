package collaboration_test

import (
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func regressionLossProxy(t *testing.T, p *checkProbe, n int, reached chan struct{}, release <-chan struct{}, drop bool) func(int) {
	t.Helper()
	base := p.api[n]
	require.True(t, strings.HasPrefix(base.URL, "http://127.0.0.1:"))
	status := make(chan int, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || !strings.HasPrefix(r.URL.Path, "/api/v1/collaboration/next/") {
			w.WriteHeader(400)
			return
		}
		if reached != nil {
			close(reached)
			select {
			case <-release:
			case <-time.After(10 * time.Second):
				w.WriteHeader(504)
				return
			}
		}
		req, err := http.NewRequestWithContext(r.Context(), r.Method, base.URL+r.URL.RequestURI(), r.Body)
		if err != nil {
			w.WriteHeader(500)
			return
		}
		req.Header = r.Header.Clone()
		req.ContentLength = r.ContentLength
		res, err := base.Client().Do(req)
		if err != nil {
			w.WriteHeader(502)
			return
		}
		defer res.Body.Close()
		if drop {
			n, err := io.Copy(io.Discard, res.Body)
			if err != nil || n == 0 {
				w.WriteHeader(502)
				return
			}
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				w.WriteHeader(502)
				return
			}
			status <- res.StatusCode
			_ = conn.Close()
			return
		}
		for key, values := range res.Header {
			for _, v := range values {
				w.Header().Add(key, v)
			}
		}
		w.WriteHeader(res.StatusCode)
		_, _ = io.Copy(w, res.Body)
		status <- res.StatusCode
	}))
	t.Cleanup(server.Close)
	server.Client().Timeout = 15 * time.Second
	p.api[n] = server
	return func(want int) {
		t.Helper()
		p.api[n] = base
		server.Close()
		require.Len(t, status, 1)
		require.Equal(t, want, <-status)
	}
}

func regressionDropReply(t *testing.T, p *checkProbe, n int, path, key, condition string, body reviewJSON, want int) {
	t.Helper()
	closeProxy := regressionLossProxy(t, p, n, nil, nil, true)
	result := p.wire(n, p.who, path, key, condition, body)
	closeProxy(want)
	require.Zero(t, result.status)
	require.Nil(t, result.body)
}

func TestNextRegressionLostOperationsHTTP(t *testing.T) {
	p := newCheckProbe(t, false)
	p.requiredSetup()
	start := p.execStart()
	intent := func() reviewJSON {
		return reviewJSON{"schema": 2, "kind": start.kind, "intent_id": p.windows[start.who] + "." + uuid.NewString(), "target": start.target, "condition": start.condition, "input": start.input}
	}
	lookup := func(body reviewJSON) string { return "/operations?intent_id=" + body["intent_id"].(string) }
	seal := func(body reviewJSON) reviewJSON { return reviewJSON{"intent_id": body["intent_id"]} }
	check := func(body reviewJSON, state string) reviewJSON {
		t.Helper()
		v := p.read(start.who, lookup(body), 200)
		require.Equal(t, state, v["state"])
		require.NotContains(t, v, "key")
		return v
	}
	issue := func(n int, body reviewJSON, want int) reviewJSON {
		t.Helper()
		return p.check("issue", p.wire(n, start.who, "/operations", "", "", body), want)
	}
	path := "/operations/settle-intent"
	pre := intent()
	reached, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	advance := func() { once.Do(func() { close(release) }) }
	defer advance()
	proxy := regressionLossProxy(t, p, 0, reached, release, false)
	delayed := make(chan reviewResponse, 1)
	go func() { delayed <- p.wire(0, start.who, "/operations", "", "", pre) }()
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("issue request not observed")
	}
	p.check("in flight", p.wire(1, start.who, lookup(pre), "", "", nil), 404)
	regressionDropReply(t, p, 1, path, "", "", seal(pre), 200)
	again := p.check("repeat settle", p.wire(1, start.who, path, "", "", seal(pre)), 200)
	require.Equal(t, "closed_unused", again["state"])
	require.NotContains(t, again, "key")
	advance()
	p.check("delayed issue", <-delayed, 409)
	proxy(409)
	require.Equal(t, again, check(pre, "closed_unused"))
	p.count(0, "SELECT count(*) FROM work_regression_runs WHERE group_id=$1", p.group)
	t.Log("preissue lookup=404 lost_settle=200 late_issue=409 closed_unused runs=0")

	lost := intent()
	regressionDropReply(t, p, 0, "/operations", "", "", lost, 201)
	before := check(lost, "open")
	ref := "/operations/" + before["op_ref"].(string)
	require.Equal(t, before, issue(1, lost, 200))
	p.read("R1", ref, 404)
	p.read("R1", lookup(lost), 404)
	p.check("empty intent", p.wire(0, start.who, path, "", "", reviewJSON{}), 400)
	v := p.check("settle receipt", p.wire(1, start.who, ref+"/settle", "", "", reviewJSON{}), 200)
	require.Equal(t, check(lost, "closed_unused"), v)
	require.Equal(t, v, issue(0, lost, 200))
	p.count(0, "SELECT count(*) FROM work_regression_runs WHERE group_id=$1", p.group)
	t.Log("lost_issue=201 repeat=200 key_returned=false peer_lookup=404 missing_intent=400 closed_unused runs=0")

	closed := intent()
	old := issue(0, closed, 201)
	p.check("settle intent", p.wire(1, start.who, path, "", "", seal(closed)), 200)
	p.commit(start, old, 409)
	check(closed, "closed_unused")
	expired := intent()
	expiredTicket := issue(0, expired, 201)
	p.exec("UPDATE work_next_operations SET admit_until=clock_timestamp() WHERE op_ref=$1", expiredTicket["op_ref"])
	p.commit(start, expiredTicket, 410)
	check(expired, "closed_unused")
	p.count(0, "SELECT count(*) FROM work_regression_runs WHERE group_id=$1", p.group)
	t.Log("sealed_execution=409 expired_execution=410 runs=0")
	p.exec("UPDATE work_next_operations SET retain_until=admit_until WHERE op_ref=$1", expiredTicket["op_ref"])
	require.NoError(t, p.lab.worker.Tick(t.Context()))
	p.count(0, "SELECT count(*) FROM work_next_operations WHERE op_ref=$1", expiredTicket["op_ref"])
	p.read(start.who, lookup(expired), 404)
	p.read(start.who, "/operations/"+expiredTicket["op_ref"].(string), 404)
	p.commit(start, expiredTicket, 404)
	p.count(0, "SELECT count(*) FROM work_regression_runs WHERE group_id=$1", p.group)
	t.Log("retention_tick=removed lookup_by_intent=404 lookup_by_ref=404 execution_by_key=404 runs=0")

	body := intent()
	ticket := issue(1, body, 201)
	changed := maps.Clone(body)
	wrong := maps.Clone(start.input)
	wrong["preview_ref"] = uuid.NewString()
	changed["input"] = wrong
	issue(0, changed, 409)
	p.check("wrong payload", p.wire(1, start.who, start.path, ticket["key"].(string), start.condition, wrong), 409)
	p.check("missing key", p.wire(0, start.who, start.path, "", start.condition, start.input), 400)
	check(body, "open")
	p.count(0, "SELECT count(*) FROM work_regression_runs WHERE group_id=$1", p.group)
	regressionDropReply(t, p, 1, start.path, ticket["key"].(string), start.condition, start.input, 201)
	first := check(body, "committed")
	run := first["result"].(reviewJSON)["run_ref"].(string)
	require.Equal(t, first, issue(0, body, 200))
	require.Equal(t, first, p.check("late seal", p.wire(0, start.who, path, "", "", seal(body)), 200))
	require.Equal(t, run, p.commit(start, ticket, 200)["run_ref"])
	p.reconcile()
	p.lab.succeed()
	p.reconcile()
	p.count(1, "SELECT count(*) FROM work_regression_runs WHERE group_id=$1 AND id=$2 AND status='verified' AND cleared_at IS NOT NULL AND applicable", p.group, run)
	p.count(1, "SELECT count(*) FROM work_dispatch_permits WHERE group_id=$1", p.group)
	p.count(1, "SELECT count(*) FROM work_regression_budgets WHERE group_id=$1 AND used=1 AND reserved=0", p.group)
	require.Equal(t, 1, p.lab.count("/v1/create-or-get"))
	t.Log("intent_conflict=409 key_conflict=409 no_key=400 lost_start=201 replay=200 committed=1 permit=1 created=1 verified=1 used=1")
}
