package runoutput

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCutErrorWithoutSpacesIsHidden(t *testing.T) {
	projection := ForNonCreator("seller-token")
	for _, length := range []int{errorMessageLimit, maxHiddenTail - 1, maxHiddenTail, maxHiddenTail + 1} {
		shown, changed := projection.StoredError(strings.Repeat("x", length))
		require.True(t, changed)
		require.Equal(t, strings.Repeat("x", max(length-maxHiddenTail, 0))+redactedText, shown)
	}
}

func TestStorageLimitsCountCharacters(t *testing.T) {
	projection := ForNonCreator("seller-token")
	short := strings.Repeat("标", 70)
	shown, changed := projection.StoredText(short, 200)
	require.False(t, changed)
	require.Equal(t, short, shown)
	_, changed = projection.StoredText(strings.Repeat("标", 200), 200)
	require.True(t, changed)
	_, changed = projection.EventPayload("run.failed", map[string]any{"error_message": strings.Repeat("错", 200)})
	require.False(t, changed)
}

func TestErrorsCutByBytesHideTheirTail(t *testing.T) {
	projection := ForNonCreator("seller-token")
	for _, spare := range []int{0, 1, 2} {
		stored := strings.Repeat("错", (errorMessageLimit-10-spare)/3) + " seller-to"
		stored = strings.Repeat("x", errorMessageLimit-spare-len(stored)) + stored
		shown, changed := projection.StoredError(stored)
		require.True(t, changed)
		require.NotContains(t, shown, "seller")
	}
	short := strings.Repeat("错", 100)
	shown, changed := projection.StoredError(short)
	require.False(t, changed)
	require.Equal(t, short, shown)
}

func TestEveryCopyOfAnErrorCutByBytesHidesItsTail(t *testing.T) {
	projection := ForNonCreator("seller-token")
	cut := (strings.Repeat("错", 163) + " seller-token")[:errorMessageLimit]
	require.Contains(t, cut, "seller-tok")
	for _, stored := range []string{cut, "MCP endpoint 返回非 JSON-RPC: " + cut, "agent endpoint 返回非 JSON: " + cut} {
		shown, changed := projection.StoredError(stored)
		require.True(t, changed)
		require.NotContains(t, shown, "seller")
		for _, event := range []string{"run.failed", "failed"} {
			payload, changed := projection.EventPayload(event, map[string]any{"error_message": stored})
			require.True(t, changed)
			require.NotContains(t, payload["error_message"], "seller", event)
		}
	}
}

func TestCutCompactJSONKeepsItsCompleteElements(t *testing.T) {
	projection := ForNonCreator("seller-token")
	rows := (`{"rows":[` + strings.Repeat(`[12,345],`, 200))[:1000-20] + `,"seller-to`
	rows = rows + strings.Repeat("k", 1000-len(rows))
	shown, changed := projection.StoredText(rows, 1000)
	require.True(t, changed)
	require.NotContains(t, shown, "seller-to")
	require.Greater(t, len(shown), 900)
	prose := strings.Repeat("x", 980) + ",seller-to"
	shown, _ = projection.StoredText(prose, len(prose))
	require.NotContains(t, shown, "seller-to")
}

func TestManyHiddenKeysAreNamedInLinearTime(t *testing.T) {
	projection := ForNonCreator("seller-token")
	keys := make([]string, 60000)
	for i := range keys {
		keys[i] = "seller-token"
	}
	keys[1] = "[redacted] (2)"
	started := time.Now()
	masked := projection.maskKeys(keys)
	require.Less(t, time.Since(started), 2*time.Second)
	require.Equal(t, []string{"[redacted]", "[redacted] (2)", "[redacted] (3)", "[redacted] (4)"}, masked[:4])
	seen := map[string]struct{}{}
	for _, key := range masked {
		seen[key] = struct{}{}
	}
	require.Len(t, seen, len(keys))
}
