package collaboration

import (
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

func TestWorkRetentionHardBoundaries(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	add := func(days int) time.Time { return start.Add(time.Duration(days) * 24 * time.Hour) }
	deadline := add(30)
	for _, tc := range []struct {
		published               bool
		lost, close, body, hold int
		why                     string
	}{
		{false, -1, 30, 30, 395, "abandoned"},
		{false, 29, 59, 30, 424, "owner_lost"},
		{false, 30, 30, 30, 395, "abandoned"},
		{false, 31, 30, 30, 395, "abandoned"},
		{true, 29, 59, 149, 424, "owner_lost"},
	} {
		i := &item{DraftUntil: &deadline}
		if tc.published {
			i.PublishedAt = &start
		}
		if tc.lost >= 0 {
			at := add(tc.lost)
			i.FrozenAt = &at
		}
		closeAt, body, hold, why := automaticClosure(i)
		require.Equal(t, add(tc.close), closeAt)
		require.Equal(t, add(tc.body), body)
		require.Equal(t, add(tc.hold), hold)
		require.Equal(t, tc.why, why)
		require.False(t, reached(body.Add(-time.Microsecond), &body))
		require.True(t, reached(body, &body))
	}
}
func TestWorkInvalidationOrdersEqualInstants(t *testing.T) {
	t0 := time.Unix(72, 0)
	before := loss{at: t0, order: 4, slot: "L"}
	after := loss{at: t0, order: 6, slot: "O"}
	require.True(t, lossEarlier(before, after))
	after.order = 4
	require.True(t, lossEarlier(after, before))
	file := loss{at: t0.Add(-time.Microsecond), slot: "file"}
	require.True(t, lossEarlier(file, after))
}
