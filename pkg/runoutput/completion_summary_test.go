package runoutput

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestCompletionSummaryIsMarkedOnlyWhenItChanged(t *testing.T) {
	creator := uuid.New()
	project := func(output, stored string) (string, bool) {
		return ProjectCompletionSummary(uuid.New(), stored, &CompletionSource{Output: []byte(output), CreatorID: &creator})
	}
	summary, changed := project(`{"summary":"done","origin":"203.0.113.7"}`, "done")
	require.Equal(t, "done", summary)
	require.False(t, changed)

	summary, changed = project(`{"summary":"sent internal-gateway-key","headers":{"Authorization":"Bearer internal-gateway-key"}}`, "sent internal-gateway-key")
	require.Equal(t, "sent [redacted]", summary)
	require.True(t, changed)
}

func TestStoredCompletionSummaryHidesValuesItRepeats(t *testing.T) {
	const stored = `{"headers":{"Authorization":"Bearer internal-gateway-key"},"debug":"sent internal-gateway-key"}`
	creator := uuid.New()
	for name, source := range map[string]*CompletionSource{
		"run is gone":     nil,
		"output is empty": {CreatorID: &creator},
	} {
		summary, changed := ProjectCompletionSummary(uuid.New(), stored, source)
		require.True(t, changed, name)
		require.NotContains(t, summary, "internal-gateway-key", name)
	}
}

func TestCutSummaryDoesNotHideTextThatOnlyLooksLikeTheCutValue(t *testing.T) {
	creator := uuid.New()
	source := &CompletionSource{Output: []byte(`{"text":"internal notes are ready, \"headers\":{\"Authorization\":\"Bearer internal-gateway-key\"}"}`), CreatorID: &creator}
	shown, changed := ProjectCompletionSummary(uuid.New(), `internal notes are ready, "headers":{"Authorization":"internal`, source)
	require.True(t, changed)
	require.Contains(t, shown, "internal notes are ready")
	require.NotContains(t, shown, "internal-gateway-key")
}

func TestUnchangedOutputKeepsItsCutSummary(t *testing.T) {
	creator := uuid.New()
	output := map[string]any{
		"schema": map[string]any{"headers": map[string]any{"Authorization": map[string]any{"type": "string"}}},
		"text2":  strings.Repeat("describes the endpoint ", 200),
	}
	raw, err := json.Marshal(output)
	require.NoError(t, err)
	stored := CompletionSummary(output)
	require.Len(t, []rune(stored), maxCompletionSummaryLength)
	shown, changed := ProjectCompletionSummary(uuid.New(), stored, &CompletionSource{Output: raw, CreatorID: &creator})
	require.Equal(t, stored, shown)
	require.False(t, changed)
}
