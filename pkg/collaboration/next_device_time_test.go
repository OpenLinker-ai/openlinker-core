package collaboration

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNextDeviceQuietWindowAndRetryBoundaries(t *testing.T) {
	for _, tt := range []struct {
		at, start, end, place string
		quiet                 bool
	}{
		{"2026-03-02T13:59:59Z", "22:00", "07:00", "Asia/Singapore", false},
		{"2026-03-02T14:00:00Z", "22:00", "07:00", "Asia/Singapore", true},
		{"2026-03-02T22:59:59Z", "22:00", "07:00", "Asia/Singapore", true},
		{"2026-03-02T23:00:00Z", "22:00", "07:00", "Asia/Singapore", false},
		{"2026-11-01T05:30:00Z", "03:00", "04:00", "America/New_York", true},
		{"2026-11-01T06:30:00Z", "03:00", "04:00", "America/New_York", true},
		{"2026-11-01T07:30:00Z", "03:00", "04:00", "America/New_York", false},
		{"2026-04-04T14:45:00Z", "03:00", "04:00", "Australia/Lord_Howe", true},
		{"2026-04-04T15:15:00Z", "03:00", "04:00", "Australia/Lord_Howe", true},
		{"2026-03-08T07:00:00Z", "01:00", "04:00", "America/New_York", true},
		{"2026-03-08T00:00:00Z", "", "", "", false},
	} {
		now, err := time.Parse(time.RFC3339, tt.at)
		require.NoError(t, err)
		v, err := deviceQuiet(now, tt.start, tt.end, tt.place)
		require.NoError(t, err)
		require.Equal(t, tt.quiet, v, tt.at)
	}
	now := time.Now().UTC()
	for _, bad := range [][3]string{{"02:00", "02:00", "UTC"}, {"9:00", "17:00", "UTC"}, {"24:00", "03:00", "UTC"}, {"08:30", "08:60", "UTC"}, {"", "03:00", "UTC"}, {"08:00", "14:00", "Local"}, {"12:00", "23:00", "America/../Los_Angeles"}, {"12:00", "23:00", "../UTC"}, {"12:00", "23:00", "Mars/Ordinary"}} {
		v, err := deviceQuiet(now, bad[0], bad[1], bad[2])
		require.Error(t, err)
		require.True(t, v)
	}
	for i, delay := range []time.Duration{time.Minute, 5 * time.Minute, 15 * time.Minute} {
		next, ok := deviceRetry(now, i+1, now.Add(time.Hour))
		require.True(t, ok)
		require.Equal(t, now.Add(delay), next)
		_, ok = deviceRetry(now, i+1, now.Add(delay))
		require.False(t, ok)
	}
	for _, attempt := range []int{-1, 0, 4, 100} {
		_, ok := deviceRetry(now, attempt, now.Add(time.Hour))
		require.False(t, ok)
	}
}
