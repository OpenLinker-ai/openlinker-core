package collaboration

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

type deskFlowProbeKey struct{}

type deskBlockedFlows struct {
	active       atomic.Bool
	sent, denied atomic.Int32
	ready        chan int32
	release      chan struct{}
}

func (s *deskBlockedFlows) TraceQueryStart(ctx context.Context, conn *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if !s.active.Load() || !strings.Contains(q.SQL, "JOIN work_stages ") || !strings.Contains(q.SQL, "FROM current_terms ") {
		return ctx
	}
	s.sent.Add(1)
	select {
	case s.ready <- int32(conn.PgConn().PID()):
	case <-ctx.Done():
		return ctx
	}
	select {
	case <-s.release:
	case <-ctx.Done():
		return ctx
	}
	return context.WithValue(ctx, deskFlowProbeKey{}, new(sync.Once))
}

func (s *deskBlockedFlows) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryEndData) {
	var conflict *pgconn.PgError
	if sent, ok := ctx.Value(deskFlowProbeKey{}).(*sync.Once); ok && errors.As(q.Err, &conflict) && conflict.Code == "55P03" {
		sent.Do(func() { s.denied.Add(1) })
	}
}

func (s *deskBlockedFlows) TraceBatchStart(ctx context.Context, conn *pgx.Conn, d pgx.TraceBatchStartData) context.Context {
	for _, q := range d.Batch.QueuedQueries {
		ctx = s.TraceQueryStart(ctx, conn, pgx.TraceQueryStartData{SQL: q.SQL, Args: q.Arguments})
	}
	return ctx
}

func (*deskBlockedFlows) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}

func (s *deskBlockedFlows) TraceBatchEnd(ctx context.Context, conn *pgx.Conn, d pgx.TraceBatchEndData) {
	s.TraceQueryEnd(ctx, conn, pgx.TraceQueryEndData{Err: d.Err})
}

func TestNextDeskBlockedFlowsAreIndependentHTTP(t *testing.T) {
	ctx := t.Context()
	wait := &deskBlockedFlows{ready: make(chan int32, 16), release: make(chan struct{})}
	d := newDeskLoadProbe(t, wait)
	n := min(6, int(d.p.Config().MaxConns))
	require.Greater(t, n, 1)
	actors := d.seedLoad(n)
	owner, err := d.p.Begin(ctx)
	require.NoError(t, err)
	defer owner.Rollback(context.Background())
	monitor, err := d.p.Acquire(ctx)
	require.NoError(t, err)
	defer monitor.Release()
	const blocked = `SELECT count(DISTINCT pid) FROM pg_locks
 WHERE locktype='relation' AND relation='public.work_stages'::regclass AND NOT granted
 AND mode='AccessShareLock' AND pid=ANY($1::integer[])`
	var queued int
	require.NoError(t, monitor.QueryRow(ctx, blocked, []int32{}).Scan(&queued))
	_, err = owner.Exec(ctx, "SET LOCAL lock_timeout='1s'; LOCK TABLE work_stages IN ACCESS EXCLUSIVE MODE")
	require.NoError(t, err)
	release := sync.OnceFunc(func() { close(wait.release) })
	defer release()
	type reply struct {
		i int
		r deskWire
	}
	replies := make(chan reply, n)
	wait.active.Store(true)
	for i, name := range actors {
		go func() {
			replies <- reply{i, d.request(i%2, name, "/desk", "", "", nil)}
		}()
	}
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	pids := []int32{}
	for range n {
		select {
		case pid := <-wait.ready:
			require.NotContains(t, pids, pid)
			pids = append(pids, pid)
		case <-timer.C:
			t.Fatalf("concurrent transactions=%d expected=%d", len(pids), n)
		}
	}
	release()
	peak := 0
	until := time.Now().Add(250 * time.Millisecond)
	for time.Now().Before(until) && peak < n && wait.denied.Load() < int32(n) {
		require.NoError(t, monitor.QueryRow(ctx, blocked, pids).Scan(&queued))
		peak = max(peak, queued)
		if peak < n {
			time.Sleep(time.Millisecond)
		}
	}
	seen := make(map[int]string, n)
	for range n {
		x := <-replies
		page := d.check("/desk", x.r, 200)
		require.Equal(t, false, page["complete"])
		require.Nil(t, page["counts"])
		require.Nil(t, page["lane_counts"])
		unknown := []string{}
		for _, v := range list(page, "coverage") {
			if v.(M)["state"] != "ready" {
				unknown = append(unknown, str(v.(M), "source"))
			}
		}
		require.Equal(t, []string{"flows"}, unknown)
		rows := deskTestRows(page)
		require.NotEmpty(t, rows)
		seen[x.i] = str(rows[0], "action_ref")
	}
	wait.active.Store(false)
	t.Logf("distinct transactions=%d maximum blocked together=%d queries=%d lock timeouts=%d", len(pids), peak, wait.sent.Load(), wait.denied.Load())
	require.Greater(t, peak, 1)
	require.EqualValues(t, n, wait.sent.Load())
	require.EqualValues(t, n, wait.denied.Load())
	require.Len(t, seen, n)
	for i, ref := range seen {
		q := "/desk/actions/" + ref
		result := d.check(q, d.request((i+1)%2, actors[i], q, "", "", nil), 200)
		require.Equal(t, ref, result["action_ref"])
	}
	require.NoError(t, owner.Rollback(ctx))
	for _, name := range actors {
		page := d.read(name, "/desk")
		require.Equal(t, true, page["complete"])
		require.EqualValues(t, 200, obj(page, "counts")["actions"])
	}
}
