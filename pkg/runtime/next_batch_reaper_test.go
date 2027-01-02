package runtime

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestNextBatchPendingReaperKeepsLeaseCandidate(t *testing.T) {
	tx := newSessionTransactionFake(newSessionFixture())
	tx.session.Status = "draining"
	tx.session.Capacity = 0
	tx.session.Inflight = 1
	repo := &sessionRepositoryFake{tx: tx, reapCandidateNow: tx.session.HeartbeatAt.Add(time.Minute)}
	leases := &runtimeSessionLeaseEvidenceFake{expired: []uuid.UUID{tx.session.RuntimeSessionID}, absenceReady: true}
	reaper := newRuntimeSessionReaperWithLeases(repo, 10*time.Second, leases)
	n, err := reaper.ReapStaleSessions(t.Context(), 1)
	require.NoError(t, err)
	require.Zero(t, n)
	require.Equal(t, "draining", tx.session.Status)
	require.EqualValues(t, 1, tx.session.Inflight)
	require.Empty(t, leases.forgotten)
	require.Len(t, leases.scheduled, 1)
	require.Positive(t, leases.scheduled[0])
	tx.session.Inflight = 0
	n, err = reaper.ReapStaleSessions(t.Context(), 1)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, []uuid.UUID{tx.session.RuntimeSessionID}, leases.forgotten)
}
