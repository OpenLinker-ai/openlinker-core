package collaboration

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNextRegressionClockEdges(t *testing.T) {
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	for _, limit := range []time.Duration{120 * time.Second, 10 * time.Minute, 24 * time.Hour} {
		for _, delta := range []time.Duration{-time.Microsecond, 0, time.Microsecond} {
			require.Equal(t, delta < 0, checkRecent(now, now.Add(-limit-delta), limit))
		}
		require.False(t, checkRecent(now, now.Add(time.Microsecond), limit))
		require.False(t, checkRecent(now, time.Time{}, limit))
	}
	for _, delta := range []time.Duration{-time.Microsecond, 0, time.Microsecond} {
		start := now.Add(5 * time.Minute)
		input := M{"planning_ref": nil, "source_count": 1, "margin_seconds": 3600, "acknowledged": true, "windows": []M{{"start": now.Format(time.RFC3339Nano), "end": start.Add(time.Hour + delta).Format(time.RFC3339Nano)}}}
		from, until, e := checkCoordination(input, now, now, start, now.Add(48*time.Hour), 1, false)
		if delta > 0 {
			require.NoError(t, e)
			require.Equal(t, start, from)
			require.Equal(t, start.Add(time.Hour+delta), until)
		} else {
			require.Error(t, e)
		}
	}
}
