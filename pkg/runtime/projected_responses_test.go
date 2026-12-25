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

func TestSplitArtifactTextIsFilteredInEveryRepresentation(t *testing.T) {
	part := func(text string) map[string]interface{} { return map[string]interface{}{"type": "text", "text": text} }
	pieces := []string{`{"origin":`, `"203.0.113.7","note":"sel`, `ler-token","ok":true}`}
	parts, chunks := []interface{}{}, []interface{}{}
	for i, piece := range pieces {
		parts = append(parts, part(piece))
		chunks = append(chunks, map[string]interface{}{"index": float64(i), "parts": []interface{}{part(piece)}, "parts_sha256": "digest"})
	}
	content := map[string]interface{}{"parts": parts, "chunks": chunks, "text": strings.Join(pieces, ""), "last_parts_sha256": "digest"}
	projected := projectRunArtifact(RunProjection{Output: runoutput.ForNonCreator("seller-token")}, RunArtifactResponse{Content: content})
	require.True(t, projected.OutputRedacted)
	encoded, err := json.Marshal(projected)
	require.NoError(t, err)
	for _, hidden := range []string{"203.0.113.7", "sel\"", "ler-token", "digest"} {
		require.NotContains(t, string(encoded), hidden)
	}
	filtered := `{"note":"[redacted]","ok":true}`
	require.Equal(t, filtered, projected.Content["text"])
	require.Equal(t, filtered, artifactTextFromParts(projected.Content["parts"].([]interface{})))
	require.Len(t, projected.Content["chunks"], 3)
	require.Equal(t, `{"origin":`, parts[0].(map[string]interface{})["text"])

	plain := map[string]interface{}{"parts": []interface{}{part("a"), part("b")}, "text": "ab"}
	kept := projectRunArtifact(RunProjection{Output: runoutput.ForNonCreator("seller-token")}, RunArtifactResponse{Content: plain})
	require.False(t, kept.OutputRedacted)
	require.Equal(t, plain, kept.Content)
}

func TestCutErrorDoesNotRevealTheStartOfACredential(t *testing.T) {
	projection := RunProjection{Output: runoutput.ForNonCreator("seller-token")}
	for _, guess := range []string{"seller-to", "seller-xx"} {
		stored := "agent endpoint 返回非 JSON: " + strings.Repeat("x", errMsgMaxLen-len(guess)-1) + " " + guess
		require.Equal(t, strings.TrimSuffix(stored, guess)+"[redacted]", ProjectRunResponse(projection, &RunResponse{ErrorMsg: stored}).ErrorMsg)
	}
	require.Equal(t, "refused seller-to", ProjectRunResponse(projection, &RunResponse{ErrorMsg: "refused seller-to"}).ErrorMsg)
}
