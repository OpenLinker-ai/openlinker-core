package collaboration

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestFlowDeliveryAlwaysChecksEveryOccupiedState(t *testing.T) {
	for _, state := range []string{"planning", "waiting_decision", "ready_for_executor", "launching", "running", "paused", "needs_replan", "reconciling", "stopping", "", "invalid"} {
		require.False(t, flowTerminal(state), state)
	}
	for _, state := range []string{"completed", "stopped", "failed_final"} {
		require.True(t, flowTerminal(state), state)
	}
}

func TestFlowDeadlinesAreHalfOpenAndIndependent(t *testing.T) {
	at := time.Date(2026, 12, 27, 4, 0, 0, 999000, time.UTC)
	answer := flowCutoff(at, 48*time.Hour, nil)
	require.Equal(t, at.Add(48*time.Hour), answer)
	accepted := answer.Add(-time.Microsecond)
	confirm := flowCutoff(accepted, 24*time.Hour, nil)
	require.Equal(t, accepted.Add(24*time.Hour), confirm)
	require.True(t, flowCanAnswer(accepted, answer))
	require.False(t, flowCanAnswer(answer, answer))
	require.Equal(t, "ready", flowRelease(answer, confirm, false, true, true, false))
	require.Equal(t, "paused", flowRelease(answer, confirm, true, true, true, false))
	require.Equal(t, "expired", flowRelease(confirm, confirm, true, true, true, false))
	require.Equal(t, "expired", flowRelease(confirm.Add(time.Microsecond), confirm, false, true, true, false))
	require.Equal(t, "ready", flowRelease(confirm.Add(-time.Microsecond), confirm, false, true, true, false))
	require.Equal(t, "needs_replan", flowRelease(accepted, confirm, false, false, true, false))
	require.Equal(t, "closed", flowRelease(accepted, confirm, false, true, false, false))
	require.Equal(t, "reconciling", flowRelease(accepted, confirm, false, true, false, true))
	material := at.Add(4 * time.Hour)
	require.Equal(t, material, flowCutoff(at, 48*time.Hour, &material))
	require.Equal(t, material, flowCutoff(at, 24*time.Hour, &material))
	require.Equal(t, at.Add(24*time.Hour), flowCutoff(at, 24*time.Hour, &answer))
}

func TestFlowStopObservationsNeverInferAbsence(t *testing.T) {
	for _, tc := range []struct {
		base, engine, child, want string
		stopped, paused           bool
	}{
		{"reserved", "", "", "absent", true, false},
		{"sealed", "", "", "absent", true, false},
		{"unknown", "", "", "unknown", true, false},
		{"bound", "", "", "unknown", true, false},
		{"unknown", "running", "", "requested", true, false},
		{"bound", "running", "", "running", false, false},
		{"bound", "running", "unknown", "requested", true, false},
		{"bound", "success", "pending", "stopping", true, false},
		{"bound", "success", "unknown", "unknown", true, false},
		{"bound", "success", "unknown", "unknown", false, false},
		{"bound", "success", "confirmed", "natural", true, false},
		{"bound", "success", "confirmed", "observed", false, true},
		{"bound", "success", "confirmed", "success", false, false},
		{"bound", "failed", "confirmed", "failed", false, false},
		{"bound", "failed", "pending", "waiting", false, false},
		{"bound", "canceled", "confirmed", "stopped", true, false},
		{"bound", "canceled", "unknown", "unknown", true, false},
		{"bound", "canceled", "confirmed", "failed", false, false},
		{"bound", "unsupported", "confirmed", "unknown", true, false},
	} {
		require.Equal(t, tc.want, flowObservation(tc.base, tc.engine, tc.child, tc.stopped, tc.paused), "%+v", tc)
	}
}

func TestFlowReviewScheduleAndEscalation(t *testing.T) {
	start := time.Unix(100000, 0).UTC()
	for index, want := range []time.Duration{time.Minute, 5 * time.Minute, 30 * time.Minute, 6 * time.Hour, 6 * time.Hour} {
		next, urgent := flowReviewAt(start, start, index)
		require.Equal(t, start.Add(want), next)
		require.False(t, urgent)
	}
	next, urgent := flowReviewAt(start, start.Add(23*time.Hour), 12)
	require.Equal(t, start.Add(24*time.Hour), next)
	require.False(t, urgent)
	next, urgent = flowReviewAt(start, start.Add(24*time.Hour), 13)
	require.True(t, urgent)
	require.Equal(t, start.Add(48*time.Hour), next)
}
