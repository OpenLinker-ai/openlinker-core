package collaboration

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNextGovManagedDrainAndIdentity(t *testing.T) {
	p := govSite(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	h := NewHandler(p.pool, p.cfg, nil)
	h.StartManaged(ctx)
	h.Start(ctx)
	active := func() bool {
		var ok bool
		require.NoError(t, p.pool.QueryRow(t.Context(), "SELECT retired_at IS NULL FROM work_next_instances WHERE instance_id=$1", h.NextInstanceID()).Scan(&ok))
		return ok
	}
	other := NewHandler(p.pool, p.cfg, nil).WithNextInstance(h.NextInstanceID())
	require.Error(t, other.nextEnlist(t.Context()))
	early, finish := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer finish()
	require.ErrorIs(t, h.Retire(early), context.DeadlineExceeded)
	require.True(t, active())
	cancel()
	require.Eventually(t, func() bool {
		select {
		case <-h.life.drained:
			return true
		default:
			return false
		}
	}, time.Second, 10*time.Millisecond)
	require.True(t, active())
	require.NoError(t, h.Retire(t.Context()))
	require.False(t, active())
	require.NoError(t, h.Retire(t.Context()))
	var peers int
	require.NoError(t, p.pool.QueryRow(t.Context(), "SELECT count(*) FROM work_next_instances WHERE retired_at IS NULL").Scan(&peers))
	require.Equal(t, len(p.api), peers)
}
