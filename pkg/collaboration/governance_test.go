package collaboration

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestGovernanceEvidenceBoundaries(t *testing.T) {
	now := time.Date(2026, 12, 26, 18, 0, 0, 0, time.UTC)
	slot := func(t time.Time) string { return t.Format(time.RFC3339Nano) }
	valid := M{"issued_at": slot(now.Add(-time.Minute)), "expires_at": slot(now.Add(time.Minute))}
	require.True(t, governanceWindow(valid, now))
	for _, tc := range []M{
		{"issued_at": slot(now.Add(-time.Minute)), "expires_at": slot(now)},
		{"issued_at": slot(now.Add(time.Microsecond)), "expires_at": slot(now.Add(time.Minute))},
		{"issued_at": slot(now.Add(-time.Hour)), "expires_at": slot(now.Add(time.Microsecond))},
		{"issued_at": "yesterday", "expires_at": slot(now.Add(time.Minute))},
	} {
		require.False(t, governanceWindow(tc, now))
	}
	require.True(t, governancePilotWindow(now, now.Add(5*time.Minute).UnixMicro()))
	require.False(t, governancePilotWindow(now, now.UnixMicro()))
	require.False(t, governancePilotWindow(now, now.Add(5*time.Minute+time.Microsecond).UnixMicro()))
}

func TestGovernanceControlMatrixFailClosed(t *testing.T) {
	controls := M{"a": true, "b": true}
	require.True(t, governanceChecks(controls, true, "a", "b"))
	for _, tc := range []M{nil, {}, {"a": true}, {"a": true, "b": false}, {"a": true, "b": "true"}, {"a": true, "b": true, "c": true}} {
		require.False(t, governanceChecks(tc, true, "a", "b"))
	}
	for _, tc := range []M{nil, {}, {"a": true}, {"a": nil}, {"a": "0"}, {"a": -1}, {"a": 1}} {
		require.False(t, governanceChecks(tc, false, "a"))
	}
	require.True(t, governanceChecks(M{"a": int64(0)}, false, "a"))
}
