package runtime_test

import (
	"bytes"
	"context"
	"debug/buildinfo"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

type batchConnection struct{}

func batchBuildMode(t *testing.T, binary, name string) string {
	t.Helper()
	build, err := buildinfo.ReadFile(binary)
	require.NoError(t, err)
	role := map[string]string{"NODE": "openlinker-agent-node", "PLUGIN": "openlinker-plugin"}[name]
	require.Equal(t, "github.com/OpenLinker-ai/"+role, build.Main.Path)
	required := map[string]bool{"github.com/OpenLinker-ai/openlinker-go": true}
	if name == "PLUGIN" {
		required["github.com/OpenLinker-ai/openlinker-agent-node"] = true
	}
	mode := "workspace"
	if os.Getenv("GOWORK") == "off" {
		mode = "isolated"
	}
	for _, dep := range build.Deps {
		if !required[dep.Path] {
			continue
		}
		require.Nil(t, dep.Replace)
		if mode == "isolated" {
			require.NotEqual(t, "(devel)", dep.Version)
			require.NotEmpty(t, dep.Version)
			require.NotEmpty(t, dep.Sum)
		} else {
			require.Equal(t, "(devel)", dep.Version)
		}
		t.Logf("mode=%s host=%s dependency=%s version=%s", mode, role, dep.Path, dep.Version)
		delete(required, dep.Path)
	}
	require.Empty(t, required)
	return mode
}

type batchDisruption struct {
	waiting              chan struct{}
	waitOnce             sync.Once
	waits                atomic.Int64
	plugin               bool
	stops                []batchHostExit
	f                    *batchFixture
	transport            string
	sockets              sync.WaitGroup
	mu                   sync.Mutex
	ws, dropped          net.Conn
	recovered            bool
	revoking             atomic.Bool
	blocked, interrupted atomic.Int32
}

func (d *batchDisruption) attach(platform *httptest.Server) {
	d.waiting = make(chan struct{})
	platform.Config.ConnContext = func(ctx context.Context, c net.Conn) context.Context {
		return context.WithValue(ctx, batchConnection{}, c)
	}
	platform.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/delegation-batches") && !d.revoking.Load() {
			data, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
			_ = r.Body.Close()
			var action struct {
				Action string `json:"action"`
			}
			if err != nil || json.Unmarshal(data, &action) != nil {
				w.WriteHeader(400)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(data))
			if action.Action == "wait_delegated_batch" {
				d.waits.Add(1)
				d.waitOnce.Do(func() { close(d.waiting) })
			}
		}
		ws := r.URL.Path == batchMachinePath+"ws"
		if ws {
			d.sockets.Add(1)
			defer d.sockets.Done()
		}
		if r.Header.Get(runtime.RuntimeNodeIDHeader) == d.f.children[0].node.String() && !d.revoking.Load() {
			conn := r.Context().Value(batchConnection{}).(net.Conn)
			if ws {
				d.mu.Lock()
				d.ws = conn
				if d.dropped != nil && d.dropped != conn {
					d.recovered = true
				}
				d.mu.Unlock()
			} else if d.transport == "pull" && strings.HasSuffix(r.URL.Path, "/result") {
				d.mu.Lock()
				if d.dropped == nil {
					d.dropped = conn
					d.mu.Unlock()
					_ = conn.Close()
					return
				}
				if d.dropped != conn {
					d.recovered = true
				}
				d.mu.Unlock()
			}
		}
		d.f.echo.ServeHTTP(w, r)
	})
}

func (d *batchDisruption) disconnect() {
	if d.transport != "ws" {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.ws != nil && d.dropped == nil {
		d.dropped = d.ws
		_ = d.ws.Close()
	}
}

func (d *batchDisruption) reconnected() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.dropped != nil && d.recovered
}

func (d *batchDisruption) stop(ctx context.Context) bool {
	if !d.revoking.Load() {
		return false
	}
	d.blocked.Add(1)
	select {
	case <-ctx.Done():
		d.interrupted.Add(1)
	case <-time.After(40 * time.Second):
		d.f.t.Error("host kept revoked work alive")
	}
	return true
}

func (d *batchDisruption) revoke(t *testing.T, binary, platform string) {
	t.Helper()
	d.revoking.Store(true)
	g := *d.f
	g.parent = g.worker()
	g.makePlan()
	for _, child := range g.children {
		g.enableTarget(child)
	}
	d.stops = append(d.stops, g.parent.startHost(binary, platform, "", d.transport, "parent", false, d.plugin))
	require.Eventually(t, func() bool {
		return g.number("SELECT count(*) FROM runtime_sessions WHERE node_id=$1 AND status='active' AND features @> ARRAY['delegation_batch.v1','delegation_join_pending.v1']", g.parent.node) == 1
	}, 30*time.Second, 100*time.Millisecond)
	receipt := g.post("authorized-runs", g.launchBody(g.approve()), 202)
	require.Eventually(t, func() bool { return d.blocked.Load() == 2 }, 20*time.Second, 50*time.Millisecond)
	require.Equal(t, 2, g.number("SELECT count(*) FROM runtime_delegation_capacity WHERE parent_run_id=$1 AND active AND child_run_id IS NOT NULL", receipt["run_id"]))
	require.Zero(t, d.interrupted.Load())
	revoke := "delegation-authorizations/" + receipt["authorization_ref"].(string) + "/revoke"
	require.Equal(t, "revoked", g.post(revoke, batchBody{}, 200)["state"])
	require.Eventually(t, func() bool {
		return d.interrupted.Load() == 2 && g.number(`SELECT count(*) FROM runtime_delegation_capacity c
            JOIN runs r ON r.id=c.child_run_id JOIN runtime_delegation_slots s USING(work_ref,batch_ref)
            JOIN run_cancellations k ON k.run_id=r.id AND k.id=r.cancel_request_id
            WHERE c.parent_run_id=$1 AND c.active AND c.released_at IS NULL AND c.consumed_units=1 AND c.returned_units=0
            AND r.status='canceled' AND r.cancel_state='failed' AND k.state='failed' AND k.error_code='STOP_UNCONFIRMED'
            AND s.state='unknown' AND s.finished_at IS NULL`, receipt["run_id"]) == 2
	}, 30*time.Second, 100*time.Millisecond)
	require.Equal(t, int32(2), d.blocked.Load())
	require.Equal(t, true, g.receipt()["pending_stop"])
	require.Equal(t, 2, g.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
	require.Zero(t, g.number("SELECT count(*) FROM runs WHERE id=$1 AND status='success'", receipt["run_id"]))
	t.Logf("remote cancellation acknowledged as STOP_UNCONFIRMED children=2 disconnected=%d held=2", d.interrupted.Load())
	require.Equal(t, 4, g.number("SELECT count(*) FROM run_delegations"))
}

func (d *batchDisruption) evidence(t *testing.T, parent any, mode string, anchor, final batchClockProbe, work []batchWorkInterval) {
	t.Helper()
	f, transport, plan := d.f, d.transport, d.f.nativeHost
	id, name, parallel := plan.measurementID(mode), plan.product, plan.parallel
	slots := make([]batchBody, 2)
	t.Logf("attempt_clock_error_us=%d", (anchor.uncertainty(final) + time.Microsecond - 1).Microseconds())
	for _, segment := range work {
		i := segment.slot
		require.Nil(t, slots[i])
		var accepted, finished time.Time
		var reserved, consumed, refunded int64
		var state string
		err := f.pool.QueryRow(t.Context(), `SELECT a.accepted_at,a.finished_at,c.cost_units,c.consumed_units,c.returned_units,s.state
        FROM runtime_delegation_slots s JOIN runtime_delegation_capacity c USING(work_ref,batch_ref)
        JOIN run_attempts a ON a.run_id=c.child_run_id
        WHERE s.ordinal=$1 AND c.parent_run_id=$2 AND c.actor_id=$3 AND a.node_id=$4
        AND NOT c.active AND c.released_at IS NOT NULL AND a.result_id IS NOT NULL`,
			i+1, parent, f.actor, f.children[i].node).Scan(&accepted, &finished, &reserved, &consumed, &refunded, &state)
		require.NoError(t, err)
		require.Equal(t, "succeeded", state)
		require.Equal(t, int64(1), reserved)
		require.Equal(t, reserved, consumed)
		require.Zero(t, refunded)
		begin, end, start, stop, valid := anchor.measure(final, segment, accepted, finished)
		require.True(t, valid, "attempt coverage not proven start_margin=%s finish_margin=%s error=%s", start-begin, end-stop, anchor.uncertainty(final))
		require.GreaterOrEqual(t, start, begin)
		require.LessOrEqual(t, stop, end)
		alias := id*10 + i + 1
		slots[i] = batchBody{"slot": i + 1, "actor": id, "instance": alias, "attempt": alias, "state": state,
			"start_us": begin.Microseconds(), "finish_us": end.Microseconds(), "comparable": true,
			"reserved": reserved, "consumed": consumed, "refunded": refunded, "spans": []batchBody{
				{"kind": "work", "start_us": start.Microseconds(), "end_us": stop.Microseconds(), "error_us": batchClockBound.Microseconds()},
			}}
	}
	revoked := d.interrupted.Load() == 2 && f.number(`SELECT count(*) FROM runtime_delegation_authorizations a
		JOIN runtime_delegation_batches b USING(preview_ref)
		JOIN runtime_delegation_capacity c ON c.batch_ref=b.batch_ref JOIN runtime_delegation_slots s ON s.work_ref=c.work_ref
		WHERE a.actor_id=$1 AND a.state='revoked' AND b.seal_reason='revoked' AND c.active AND s.state='unknown'`, f.actor) == 2
	require.True(t, revoked)
	require.Positive(t, d.waits.Load())
	t.Logf("successful attempts=%d parent_wait_calls=%d verified_stop_pending=2", len(slots), d.waits.Load())
	require.False(t, t.Failed())
	data, err := json.Marshal(batchBody{"id": id, "mode": mode, "consumer": strings.ToLower(name), "transport": transport,
		"parent_provider": plan.parent, "child_provider": plan.child,
		"workload": batchWorkSize, "parallelism": parallel, "verified": !t.Failed(), "reconnected": d.reconnected(), "revoked": revoked, "slots": slots})
	require.NoError(t, err)
	t.Logf("batch_measurement=%s", data)
}
