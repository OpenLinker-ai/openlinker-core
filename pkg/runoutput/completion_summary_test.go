package runoutput

import (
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
