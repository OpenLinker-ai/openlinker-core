package runoutput

import (
	"strings"
	"testing"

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
