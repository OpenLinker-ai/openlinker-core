package runtime_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNextBatchWorkBarrier(t *testing.T) {
	for _, n := range []int{1, 2} {
		g := newBatchWorkGate(n)
		wait, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		first := make(chan error, 1)
		go func() { first <- g.enter(wait, 0) }()
		if n == 1 {
			require.NoError(t, <-first)
			require.NoError(t, g.enter(wait, 1))
		} else {
			select {
			case <-first:
				t.Fatal("solo admission")
			case <-time.After(20 * time.Millisecond):
			}
			require.NoError(t, g.enter(wait, 1))
			require.NoError(t, <-first)
		}
		require.Error(t, g.enter(wait, 0))
		require.Error(t, g.enter(wait, 2))
	}
	g := newBatchWorkGate(2)
	solo, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, g.enter(solo, 1), context.DeadlineExceeded)
	require.Error(t, g.enter(t.Context(), 0))
	canceled, stop := context.WithCancel(t.Context())
	stop()
	require.ErrorIs(t, newBatchWorkGate(1).enter(canceled, 1), context.Canceled)
}

func TestNextBatchClockAlignment(t *testing.T) {
	for _, offset := range []time.Duration{0, 22 * time.Hour, -9 * time.Minute} {
		host := time.Now()
		remote := host.Round(0).Add(offset)
		a := batchClockProbe{host.Add(-200 * time.Microsecond), remote, host.Add(200 * time.Microsecond)}
		z := batchClockProbe{host.Add(5*time.Second - 400*time.Microsecond), remote.Add(5 * time.Second), host.Add(5*time.Second + 400*time.Microsecond)}
		span := batchWorkInterval{host.Add(800 * time.Millisecond), host.Add(1400 * time.Millisecond), 0}
		accepted, finished := remote.Add(500*time.Millisecond), remote.Add(2*time.Second)
		begin, end, start, stop, ok := a.measure(z, span, accepted, finished)
		require.True(t, ok)
		require.Equal(t, 500*time.Millisecond, begin)
		require.Equal(t, 2*time.Second, end)
		require.Equal(t, 800*time.Millisecond, start)
		require.Equal(t, 1400*time.Millisecond, stop)
		for _, bounds := range [][2]time.Time{{accepted, accepted}, {remote.Add(900 * time.Millisecond), finished}, {remote.Add(800 * time.Millisecond), finished}, {accepted, remote.Add(1400 * time.Millisecond)}, {accepted, remote.Add(1300 * time.Millisecond)}, {remote.Add(-time.Second), finished}, {accepted, remote.Add(6 * time.Second)}} {
			_, _, _, _, valid := a.measure(z, span, bounds[0], bounds[1])
			require.False(t, valid)
		}
		for _, shift := range []time.Duration{-time.Hour, 2 * time.Second, -500 * time.Millisecond} {
			moved := z
			moved.server = moved.server.Add(shift)
			_, _, _, _, ok = a.measure(moved, span, accepted, finished)
			require.False(t, ok)
		}
		z.after, z.before = z.before, z.after
		_, _, _, _, ok = a.measure(z, span, accepted, finished)
		require.False(t, ok)
	}
}
