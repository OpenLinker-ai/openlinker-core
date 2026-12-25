package runtime

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runoutput"
)

func upstreamScalars() runoutput.Projection {
	return runoutput.ForNonCreator().WithRedactedValuesOf(map[string]any{
		"caller_service_id": float64(4711), "headers": map[string]any{"X-Api-Key": "k-42"},
	})
}

func TestSerializedMessageContentFollowsItsFilteredPayload(t *testing.T) {
	for name, padding := range map[string]string{"short": "x", "truncated": strings.Repeat("x", maxRunMessageContentLen)} {
		t.Run(name, func(t *testing.T) {
			payload := map[string]any{"key": "k-42", "service": float64(4711), "zz": padding}
			message := projectRunMessage(RunProjection{Output: upstreamScalars().ValuesOnly()}, RunMessageResponse{
				Role: "agent", Payload: payload, Content: messageContentFromMap(payload),
			})
			require.True(t, message.OutputRedacted)
			require.NotContains(t, message.Content, "k-42")
			require.NotContains(t, message.Content, "4711")
			require.Contains(t, message.Content, "x")
		})
	}
	message := projectRunMessage(RunProjection{Output: upstreamScalars()}, RunMessageResponse{
		Role: "agent", Payload: map[string]any{"text": "other"}, Content: "stored separately",
	})
	require.Equal(t, "stored separately", message.Content)
	require.False(t, message.OutputRedacted)
}

func TestAgentNextActionIsBuiltFromFilteredOutput(t *testing.T) {
	output := map[string]any{"next_action": map[string]any{
		"label": "Continue",
		"hint":  map[string]any{"headers": map[string]any{"Authorization": "Bearer private-key-1"}, "step": "review"},
	}}
	response := &RunResponse{Status: "success", Output: output, NextAction: nextActionForSuccess(output, "", "")}
	require.Contains(t, response.NextAction.Hint, "private-key-1")
	projected := ProjectRunResponse(RunProjection{Output: runoutput.ForNonCreator()}, response)
	encoded, err := json.Marshal(projected)
	require.NoError(t, err)
	require.NotContains(t, string(encoded), "private-key-1")
	require.Equal(t, "Continue", projected.NextAction.Label)
	require.Contains(t, projected.NextAction.Hint, "review")
	require.Contains(t, response.NextAction.Hint, "private-key-1")

	platform := &RunNextAction{Type: "retry", Label: "重试", Source: "platform"}
	projected = ProjectRunResponse(RunProjection{Output: runoutput.ForNonCreator()}, &RunResponse{Output: output, NextAction: platform})
	require.Equal(t, platform, projected.NextAction)
}

func TestArtifactSizeCannotCarryAProtectedNumber(t *testing.T) {
	size, other := int64(4711), int64(4712)
	artifact := projectRunArtifact(RunProjection{Output: upstreamScalars()}, RunArtifactResponse{FileSizeBytes: &size})
	require.Nil(t, artifact.FileSizeBytes)
	require.True(t, artifact.OutputRedacted)
	artifact = projectRunArtifact(RunProjection{Output: upstreamScalars()}, RunArtifactResponse{FileSizeBytes: &other})
	require.Equal(t, &other, artifact.FileSizeBytes)
	require.False(t, artifact.OutputRedacted)
}
