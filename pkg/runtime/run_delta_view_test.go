package runtime

import (
	goruntime "runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestManyChangedPartsAreCopiedOnce(t *testing.T) {
	const count = 10000
	parts := make([]any, count)
	projection := RunProjection{deltas: map[deltaSlot]string{}}
	for i := range parts {
		parts[i] = "stored"
		projection.deltas[deltaSlot{kind: artifactDeltaEvent, sequence: 1, key: "parts", part: i}] = "shown"
	}
	payload := map[string]any{"parts": parts}
	var before, after goruntime.MemStats
	goruntime.ReadMemStats(&before)
	shown, changed := projection.showDelta(artifactDeltaEvent, 1, payload)
	goruntime.ReadMemStats(&after)
	require.True(t, changed)
	require.Equal(t, "stored", parts[count-1])
	require.Equal(t, "shown", shown["parts"].([]any)[0])
	require.Equal(t, "shown", shown["parts"].([]any)[count-1])
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(32<<20))
}
