package collaboration

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNextSnapshotUnicode17AndMasking(t *testing.T) {
	selectRange := func(a, b int) M { return M{"field": "message", "start": a, "end": b} }
	mask := func(a, b int) M { return M{"start": a, "end": b} }
	cases := []struct {
		name, raw string
		sel       M
		covering  []any
		want      string
	}{
		{"NFC and LF", "甲\r\ne\u0301👩‍💻乙", selectRange(0, 7), []any{mask(2, 3)}, "甲\n█👩‍💻乙"},
		{"adjacent masks", "甲乙丙丁戊", selectRange(1, 5), []any{mask(1, 2), mask(2, 3)}, "█丁戊"},
		{"no trim", "\t A\rB  ", selectRange(0, 7), []any{}, "\t A\nB  "},
		{"full field masked", "a b", selectRange(0, 3), []any{mask(0, 1), mask(1, 3)}, ""},
		{"only whitespace left", "a b", selectRange(0, 3), []any{mask(0, 1), mask(2, 3)}, ""},
		{"whitespace", "\t \n", selectRange(0, 3), []any{}, ""},
		{"oversized", strings.Repeat("𠮷", 4097), selectRange(0, 4097), []any{}, ""},
		{"exact limit", strings.Repeat("𠮷", 4096), selectRange(0, 4096), []any{}, strings.Repeat("𠮷", 4096)},
		{"outside selection", "abcd", selectRange(1, 4), []any{mask(0, 2)}, ""},
		{"mask outside", "abcd", selectRange(1, 3), []any{mask(2, 4)}, ""},
		{"overlap", "abcde", selectRange(0, 5), []any{mask(1, 3), mask(2, 4)}, ""},
		{"repeat", "abcd", selectRange(0, 4), []any{mask(1, 2), mask(1, 2)}, ""},
		{"reversed", "abcd", selectRange(0, 4), []any{mask(2, 3), mask(1, 2)}, ""},
		{"unknown mask key", "abc", selectRange(0, 3), []any{M{"field": "message", "start": 1, "end": 2}}, ""},
		{"empty mask", "abc", selectRange(0, 3), []any{mask(2, 2)}, ""},
		{"negative mask", "abc", selectRange(0, 3), []any{mask(-1, 2)}, ""},
		{"missing mask", "abc", selectRange(0, 3), nil, ""},
		{"invalid UTF8", string([]byte{255, 'x'}), selectRange(0, 2), []any{}, ""},
		{"wrong field", "abcd", M{"field": "evidence", "start": 0, "end": 1}, []any{}, ""},
		{"invalid range", "abcd", selectRange(1, 9007199254740991), []any{}, ""},
		{"negative range", "abcd", selectRange(-1, 4), []any{}, ""},
		{"empty range", "abcd", selectRange(0, 0), []any{}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out, ok := nextSnapshotExcerpt(tc.raw, tc.sel, tc.covering)
			require.Equal(t, tc.want != "", ok)
			require.Equal(t, tc.want, out)
		})
	}
	for _, cluster := range []string{"👍🏿", "🇸🇬", "1️⃣", "👩‍👩‍👦‍👦", "🧑🏽‍💻", "q\u0301", "क्ष", "\u0600م", "का"} {
		raw := "甲" + cluster + "乙"
		n := len([]rune(cluster))
		whole, ok := nextSnapshotExcerpt(raw, selectRange(1, 1+n), []any{})
		require.True(t, ok)
		require.Equal(t, cluster, whole)
		for i := 2; i < 1+n; i++ {
			_, ok = nextSnapshotExcerpt(raw, selectRange(0, i), []any{})
			require.False(t, ok)
			_, ok = nextSnapshotExcerpt(raw, selectRange(i, n+2), []any{})
			require.False(t, ok)
			_, ok = nextSnapshotExcerpt(raw, selectRange(0, n+2), []any{mask(i, n+1)})
			require.False(t, ok)
		}
	}
}

func TestNextSnapshotDeadlineAndEpochBoundaries(t *testing.T) {
	at := time.Date(2026, 12, 29, 12, 0, 0, 123456000, time.UTC)
	for _, limit := range []time.Duration{24 * time.Hour, 7 * 24 * time.Hour} {
		for _, dt := range []time.Duration{-time.Microsecond, 0, time.Microsecond, limit - time.Microsecond, limit, limit + time.Microsecond} {
			want := dt > 0 && dt <= limit
			expires, ok := nextSnapshotDeadline(at, at.Add(dt).Format(time.RFC3339Nano), limit)
			require.Equal(t, want, ok)
			if ok {
				require.Equal(t, at.Add(dt), expires)
			}
		}
	}
	for _, bad := range []any{"", "2026-12-29", "2026-12-29T12:00:01.1234567Z", "2026-12-29T14:00:00+01:00", false, 8} {
		_, ok := nextSnapshotDeadline(at, bad, 24*time.Hour)
		require.False(t, ok)
	}
	for _, a := range []int64{-1, 0, 1, 2} {
		for _, b := range []int64{-1, 0, 1, 2} {
			require.Equal(t, a > 0 && a == b, nextSnapshotSameEpoch(a, b))
		}
	}
}
