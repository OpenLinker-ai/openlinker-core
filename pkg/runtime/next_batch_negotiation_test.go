package runtime

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNextBatchArtifactFeatureNegotiation(t *testing.T) {
	for _, name := range []string{"artifact_text.final_only.v1", "artifact_text.stream_only.v1", "artifact_text.both.v1"} {
		require.Equal(t, []string{"required", name}, negotiatedRuntimeFeatures([]string{"required"}, []string{name, "unknown"}))
		require.Equal(t, []string{"required"}, negotiatedRuntimeFeatures([]string{"required"}, []string{name, name}))
	}
	require.Equal(t, []string{"required"}, negotiatedRuntimeFeatures([]string{"required"}, []string{"artifact_text.final_only.v1", "artifact_text.both.v1"}))
}
