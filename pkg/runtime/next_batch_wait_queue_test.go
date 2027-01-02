package runtime_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/coreapi"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
)

func batchQueuePeer(f *batchFixture) *batchFixture {
	return batchQueuePeerAs(f, false)
}

func batchQueuePeerAs(f *batchFixture, same bool) *batchFixture {
	t := f.t
	t.Helper()
	cfg := f.pool.Config()
	cfg.MaxConns = 2
	cfg.MinConns = 0
	p, err := pgxpool.NewWithConfig(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(p.Close)
	e := echo.New()
	e.HTTPErrorHandler = func(err error, c echo.Context) { _ = httpx.SendError(c, err) }
	ctx, stop := context.WithCancel(t.Context())
	stop()
	base := *f
	base.presenceHarness = &presenceHarness{t: t, echo: e, pool: p, cfg: f.cfg}
	base.services = coreapi.Register(ctx, e, p, f.cfg, coreapi.Options{CoreInstanceID: uuid.New()})
	return batchPeer(&base, same)
}

func batchQueueWait(g *batchFixture, first batchBody, timeout int) (context.CancelFunc, <-chan *httptest.ResponseRecorder) {
	t := g.t
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	call := g.parent.toolCall("wait_delegated_batch", batchBody{"batch_ref": first["batch_ref"], "after_seq": first["next_seq"], "timeout_ms": timeout})
	raw, err := json.Marshal(call.body)
	require.NoError(t, err)
	req := httptest.NewRequestWithContext(ctx, call.method, call.path, bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+call.token)
	for k, v := range call.headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	result := make(chan *httptest.ResponseRecorder, 1)
	end := make(chan struct{})
	go func() {
		defer close(end)
		g.echo.ServeHTTP(rec, req)
		result <- rec
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-end:
		case <-time.After(3 * time.Second):
			t.Error("wait retained its connection")
		}
	})
	return cancel, result
}

func batchQueueFixture(t *testing.T) (*batchFixture, *batchFixture, batchBody) {
	return batchQueueOrder(t, false)
}

func batchQueueOrder(t *testing.T, same bool) (*batchFixture, *batchFixture, batchBody) {
	t.Helper()
	f := newBatchFixture(t)
	f.exec("UPDATE runtime_delegation_policy SET global_slots=2,user_slots=2")
	w := f.worker()
	w.connect(batchFeatures(true)...)
	f.children = append(f.children, w)
	f.enableTarget(w)
	f.makePlan()
	for _, body := range []batchBody{f.plan, f.machine} {
		body["min_parallel"] = 1
	}
	g := batchQueuePeerAs(f, same)
	if same {
		g.begin()
	}
	f.begin()
	prior := f.delegate()
	for i := range 2 {
		require.Equal(t, "running", batchSlot(prior, i)["state"])
		f.children[i].accept("child")
	}
	if !same {
		g.begin()
	}
	view := g.delegate()
	require.Equal(t, "reserved", view["state"])
	return f, g, view
}

func batchObserveWaiter(t *testing.T, f *batchFixture, ref any, n int) {
	t.Helper()
	require.Eventually(t, func() bool {
		return f.number("SELECT count(*) FROM runtime_delegation_waiters WHERE batch_ref=$1 AND expires_at>clock_timestamp()", ref) == n
	}, 2*time.Second, 10*time.Millisecond)
}

func TestNextBatchKeepWaitingFirstWave(t *testing.T) {
	checkWaitingFirstWave(t, false)
}

func TestNextBatchEarlierStrictWave(t *testing.T) {
	checkWaitingFirstWave(t, true)
}

func checkWaitingFirstWave(t *testing.T, same bool) {
	f, g, view := batchQueueOrder(t, same)
	cancel, waiting := batchQueueWait(g, view, 5000)
	defer cancel()
	batchObserveWaiter(t, f, view["batch_ref"], 1)
	f.children[0].finish(f.children[0].result(true), 200)
	f.reconcile()
	for range 4 {
		next := f.delegate()
		require.Equal(t, "reserved", batchSlot(next, 2)["state"], "a later group preempted the strict two-slot wave")
		require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
		time.Sleep(130 * time.Millisecond)
	}
	f.children[1].finish(f.children[1].result(true), 200)
	f.reconcile()
	rec := <-waiting
	current := g.checkTool(rec, 200)
	require.Equal(t, "admitted", batchSlot(current, 0)["state"])
	require.Equal(t, "admitted", batchSlot(current, 1)["state"])
	require.Equal(t, 0, f.number("SELECT count(*) FROM runtime_delegation_waiters"))
	running := g.delegate()
	for i, w := range g.children {
		require.Equal(t, "running", batchSlot(running, i)["state"])
		w.accept("child")
		w.finish(w.result(true), 200)
	}
	g.reconcile()
	require.Equal(t, "running", batchSlot(f.delegate(), 2)["state"])
}

func TestNextBatchWaiterLifetime(t *testing.T) {
	for _, reason := range []string{"cancel", "pilot", "disconnect", "timeout", "expired_registration"} {
		t.Run(reason, func(t *testing.T) {
			f, g, view := batchQueueFixture(t)
			timeout := 5000
			if reason == "timeout" {
				timeout = 550
			}
			cancel, waiting := batchQueueWait(g, view, timeout)
			defer cancel()
			batchObserveWaiter(t, f, view["batch_ref"], 1)
			switch reason {
			case "pilot":
				f.exec("UPDATE runtime_delegation_pilots SET enabled=false WHERE user_id=$1", g.actor)
				f.children[0].finish(f.children[0].result(true), 200)
				require.Equal(t, "running", batchSlot(f.delegate(), 2)["state"])
				g.checkTool(<-waiting, 409)
			case "timeout":
				require.Equal(t, "reserved", g.checkTool(<-waiting, 200)["state"])
			case "cancel":
				other, done := batchQueueWait(g, view, 5000)
				defer other()
				batchObserveWaiter(t, f, view["batch_ref"], 2)
				cancel()
				<-waiting
				batchObserveWaiter(t, f, view["batch_ref"], 1)
				other()
				<-done
			case "disconnect":
				a, err := g.pool.Acquire(t.Context())
				require.NoError(t, err)
				b, err := g.pool.Acquire(t.Context())
				if err != nil {
					a.Release()
					t.Fatal(err)
				}
				cancel()
				select {
				case <-waiting:
				case <-time.After(time.Second):
					t.Error("a full pool prevented cancellation")
				}
				a.Release()
				b.Release()
				time.Sleep(1100 * time.Millisecond)
			case "expired_registration":
				cancel()
				<-waiting
				f.exec("INSERT INTO runtime_delegation_waiters(wait_ref,batch_ref,attachment_id,checked_at,expires_at) VALUES ($1,$2,$3,clock_timestamp()-interval '2 seconds',clock_timestamp()-interval '1800 milliseconds')", uuid.New(), view["batch_ref"], g.parent.attachment)
			}
			if reason != "pilot" {
				f.children[0].finish(f.children[0].result(true), 200)
				require.Equal(t, "running", batchSlot(f.delegate(), 2)["state"])
			}
			f.reconcile()
			require.Zero(t, f.number("SELECT count(*) FROM runtime_delegation_waiters"))
			require.Eventually(t, func() bool { return g.pool.Stat().AcquiredConns() == 0 }, time.Second, 10*time.Millisecond)
		})
	}
}

func TestNextBatchIdlePermitNeedsFreshInput(t *testing.T) {
	f := newBatchFixture(t)
	f.exec("UPDATE runtime_delegation_policy SET global_slots=1,user_slots=1")
	g := batchQueuePeer(f)
	for _, p := range []*batchFixture{f, g} {
		for _, body := range []batchBody{p.plan, p.machine} {
			body["min_parallel"], body["max_parallel"] = 1, 1
		}
		p.begin()
	}
	view := f.delegate()
	f.children[0].accept("child")
	f.children[0].finish(f.children[0].result(true), 200)
	f.reconcile()
	query := func(v batchBody, ms int) batchBody {
		return f.parent.tool("wait_delegated_batch", batchBody{"batch_ref": v["batch_ref"], "after_seq": v["next_seq"], "timeout_ms": ms}, 200)
	}
	offered := query(view, 1500)
	require.Equal(t, "admitted", batchSlot(offered, 1)["state"])
	require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active AND child_run_id IS NULL"))
	empty := query(offered, 12500)
	require.Equal(t, "reserved", batchSlot(empty, 1)["state"])
	require.NotEqual(t, offered["next_seq"], empty["next_seq"])
	require.Zero(t, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
	for range 3 {
		empty = query(empty, 100)
	}
	require.Equal(t, "reserved", batchSlot(empty, 1)["state"])
	require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_slots WHERE needs_input AND state='reserved' AND fence>0 AND permit_until IS NULL"))
	wrong := make(batchBody)
	for k, v := range f.machine {
		wrong[k] = v
	}
	wrong["request_key"] = uuid.NewString()
	f.parent.tool("delegate_batch", wrong, 409)
	require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_slots WHERE needs_input"))
	require.Equal(t, "running", batchSlot(g.delegate(), 0)["state"])
	g.children[0].accept("child")
	require.Equal(t, "reserved", batchSlot(f.delegate(), 1)["state"])
	require.Zero(t, f.number("SELECT count(*) FROM runtime_delegation_slots WHERE needs_input"))
	g.children[0].finish(g.children[0].result(true), 200)
	g.reconcile()
	offered = query(empty, 1500)
	require.Equal(t, "admitted", batchSlot(offered, 1)["state"])
	require.Equal(t, "running", batchSlot(f.delegate(), 1)["state"])
	require.Equal(t, 2, f.number("SELECT count(*) FROM run_delegations WHERE parent_run_id=$1", f.parent.offer.AttemptIdentity.RunID))
	f.children[1].accept("child")
	f.children[1].finish(f.children[1].result(true), 200)
	f.reconcile()
	require.Equal(t, "succeeded", f.poll(view)["state"])
}
