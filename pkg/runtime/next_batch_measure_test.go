package runtime_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type batchWorkGate struct {
	mu     sync.Mutex
	need   int
	seen   [2]bool
	ready  chan struct{}
	failed bool
}

func newBatchWorkGate(parallel int) *batchWorkGate {
	return &batchWorkGate{need: parallel, ready: make(chan struct{})}
}

func (g *batchWorkGate) enter(ctx context.Context, slot int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	g.mu.Lock()
	if g.failed || slot < 0 || slot >= len(g.seen) || g.seen[slot] {
		g.mu.Unlock()
		return errors.New("invalid batch arrival")
	}
	g.seen[slot] = true
	if g.need == 1 {
		g.mu.Unlock()
		return nil
	}
	if g.seen[0] && g.seen[1] {
		close(g.ready)
	}
	g.mu.Unlock()
	select {
	case <-g.ready:
		return ctx.Err()
	case <-ctx.Done():
		g.mu.Lock()
		g.failed = true
		g.mu.Unlock()
		return ctx.Err()
	}
}

type batchClockProbe struct {
	before, server, after time.Time
}

func (f *batchFixture) measureClock(t *testing.T) batchClockProbe {
	t.Helper()
	var best batchClockProbe
	for range 4 {
		s := batchClockProbe{before: time.Now()}
		err := f.pool.QueryRow(t.Context(), "SELECT clock_timestamp()").Scan(&s.server)
		s.after = time.Now()
		require.NoError(t, err)
		if best.before.IsZero() || s.after.Sub(s.before) < best.after.Sub(best.before) {
			best = s
		}
	}
	return best
}

func (s batchClockProbe) midpoint() time.Time {
	return s.before.Add(s.after.Sub(s.before) / 2)
}

func (a batchClockProbe) uncertainty(z batchClockProbe) time.Duration {
	drift := (z.server.Sub(a.server) - z.midpoint().Sub(a.midpoint())).Abs()
	return drift + (a.after.Sub(a.before)+z.after.Sub(z.before))/2 + time.Microsecond
}

func (a batchClockProbe) measure(z batchClockProbe, span batchWorkInterval, accepted, finished time.Time) (time.Duration, time.Duration, time.Duration, time.Duration, bool) {
	begin, end := accepted.Sub(a.server), finished.Sub(a.server)
	start, stop := span.start.Sub(a.midpoint()), span.end.Sub(a.midpoint())
	u := a.uncertainty(z)
	ok := !a.server.IsZero() && !z.server.IsZero() && !a.before.IsZero() && !z.before.IsZero() &&
		!a.after.Before(a.before) && !z.after.Before(z.before) && z.before.After(a.after) &&
		z.server.After(a.server) && begin >= 0 && end > begin && !finished.After(z.server) &&
		span.start.After(a.after) && span.end.Before(z.before) && stop > start && start-begin >= u && end-stop >= u
	return begin, end, start, stop, ok
}
