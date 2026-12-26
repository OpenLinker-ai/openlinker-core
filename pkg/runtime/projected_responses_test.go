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

	split := []interface{}{part("using sel"), part("ler-token now")}
	joined := projectRunArtifact(RunProjection{Output: runoutput.ForNonCreator("seller-token")}, RunArtifactResponse{Content: map[string]interface{}{
		"parts": split, "text": "using seller-token now",
		"chunks": []interface{}{map[string]interface{}{"parts": split[:1]}, map[string]interface{}{"parts": split[1:]}},
	}})
	encoded, err = json.Marshal(joined.Content)
	require.NoError(t, err)
	require.NotContains(t, string(encoded), "ler-token")
	require.Equal(t, "using [redacted] now", artifactTextFromParts(joined.Content["parts"].([]interface{})))

	plain := map[string]interface{}{"parts": []interface{}{part("a"), part("b")}, "text": "ab"}
	kept := projectRunArtifact(RunProjection{Output: runoutput.ForNonCreator("seller-token")}, RunArtifactResponse{Content: plain})
	require.False(t, kept.OutputRedacted)
	require.Equal(t, plain, kept.Content)
	plain["chunks"] = []interface{}{map[string]interface{}{"parts": []interface{}{part("b")}}}
	kept = projectRunArtifact(RunProjection{Output: runoutput.ForNonCreator("seller-token")}, RunArtifactResponse{Content: plain})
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

func TestCutCodesAndArtifactMetadataDoNotRevealTheStartOfACredential(t *testing.T) {
	projection := RunProjection{Output: runoutput.ForNonCreator("seller-token")}
	cut := func(limit int) string { return strings.Repeat("x", limit-10) + " seller-to" }
	hidden := func(limit int) string { return strings.Repeat("x", limit-10) + " [redacted]" }
	failed := &RunResponse{Status: "failed", ErrorCode: cut(maxRuntimeResultErrorCodeLen), ErrorMsg: cut(errMsgMaxLen)}
	decorateNextAction(failed)
	projected := ProjectRunResponse(projection, failed)
	require.Equal(t, hidden(maxRuntimeResultErrorCodeLen), projected.ErrorCode)
	require.Equal(t, hidden(errMsgMaxLen), projected.ErrorMsg)
	require.Equal(t, projected.ErrorCode, projected.NextAction.AdditionalProps["error_code"])
	require.Equal(t, projected.ErrorMsg, projected.NextAction.AdditionalProps["error_message"])

	artifact := projectRunArtifact(projection, RunArtifactResponse{
		Title: cut(maxArtifactTitleLen), SourceArtifactID: cut(maxArtifactSourceIDLen), MimeType: cut(maxArtifactMimeTypeLen),
		FileURI: cut(maxArtifactFileURILen), FileName: cut(maxArtifactFileNameLen),
		Content: map[string]interface{}{
			"artifact_id": cut(maxArtifactSourceIDLen), "mime_type": cut(maxArtifactMimeTypeLen),
			"file_uri": cut(maxArtifactFileURILen), "file_name": cut(maxArtifactFileNameLen), "text": cut(500),
		},
	})
	require.True(t, artifact.OutputRedacted)
	require.Equal(t, hidden(maxArtifactTitleLen), artifact.Title)
	require.Equal(t, hidden(maxArtifactSourceIDLen), artifact.SourceArtifactID)
	require.Equal(t, hidden(maxArtifactMimeTypeLen), artifact.MimeType)
	require.Equal(t, hidden(maxArtifactFileURILen), artifact.FileURI)
	require.Equal(t, hidden(maxArtifactFileNameLen), artifact.FileName)
	require.Equal(t, map[string]interface{}{
		"artifact_id": artifact.SourceArtifactID, "mime_type": artifact.MimeType, "file_uri": artifact.FileURI,
		"file_name": artifact.FileName, "text": cut(500),
	}, artifact.Content)

	long := strings.Repeat("x", maxRunMessageContentLen-10) + " seller-token and more"
	message := projectRunMessage(projection, RunMessageResponse{Role: "agent", Content: long[:maxRunMessageContentLen], Payload: map[string]interface{}{"other": true}})
	require.Equal(t, strings.Repeat("x", maxRunMessageContentLen-10)+" [redacted]", message.Content)
}

func TestFilteredChunksDropTheDigestsOfTheOriginal(t *testing.T) {
	chunk := func(index int, text string) map[string]interface{} {
		return map[string]interface{}{
			"index": index, "parts": []interface{}{map[string]interface{}{"text": text}}, "parts_sha256": "digest", "payload_sha256": "digest",
			"declared_sha256": "digest", "checksum_status": "verified",
		}
	}
	content := func(texts ...string) map[string]interface{} {
		chunks, parts := []interface{}{}, []interface{}{}
		for i, text := range texts {
			item := chunk(i, text)
			chunks = append(chunks, item)
			parts = append(parts, item["parts"].([]interface{})...)
		}
		return map[string]interface{}{
			"chunks": chunks, "parts": parts, "text": strings.Join(texts, ""), "last_parts_sha256": "digest", "last_checksum_status": "verified",
		}
	}
	projection := RunProjection{Output: runoutput.ForNonCreator("seller-token")}
	single := projectRunArtifact(projection, RunArtifactResponse{Content: content("used seller-token")})
	encoded, err := json.Marshal(single)
	require.NoError(t, err)
	require.NotContains(t, string(encoded), "digest")
	require.NotContains(t, string(encoded), "verified")

	mixed := projectRunArtifact(projection, RunArtifactResponse{Content: content("used seller-token ", "plain")})
	chunks := mixed.Content["chunks"].([]interface{})
	require.NotContains(t, chunks[0], "parts_sha256")
	require.Equal(t, chunk(1, "plain"), chunks[1])
	require.Equal(t, "digest", mixed.Content["last_parts_sha256"])
	plain := content("plain")
	require.Equal(t, plain, projectRunArtifact(projection, RunArtifactResponse{Content: plain}).Content)
}

func TestValuesRemovedFromTheOutputAreHiddenElsewhereInIt(t *testing.T) {
	projected := ProjectRunResponse(RunProjection{Output: runoutput.ForNonCreator()}, &RunResponse{Output: map[string]interface{}{
		"headers": map[string]interface{}{"Authorization": "Bearer internal-gateway-key"}, "debug": "sent internal-gateway-key",
	}})
	require.Equal(t, map[string]interface{}{"headers": map[string]interface{}{}, "debug": "sent [redacted]"}, projected.Output)
}

func TestEmptiedFragmentStaysEmpty(t *testing.T) {
	sequence := int32(4)
	projection := RunProjection{
		Output: runoutput.ForNonCreator("seller-token"),
		deltas: map[deltaSlot]string{{kind: messageDeltaEvent, sequence: sequence, key: "text", part: -1}: ""},
	}
	payload := map[string]interface{}{"text": "ler-token"}
	message := projectRunMessage(projection, RunMessageResponse{Role: "agent", EventSequence: &sequence, Payload: payload, Content: "ler-token"})
	require.True(t, message.OutputRedacted)
	require.Equal(t, map[string]interface{}{"text": ""}, message.Payload)
	require.Empty(t, message.Content)
}

func TestLongLinksInOrdinaryOutputAreKept(t *testing.T) {
	link := "https://files.example/report?signature=" + strings.Repeat("a", maxArtifactFileURILen+100)
	artifact := projectRunArtifact(RunProjection{Output: runoutput.ForNonCreator("seller-token")}, RunArtifactResponse{
		Content: map[string]interface{}{"file_uri": link},
	})
	require.Equal(t, link, artifact.Content["file_uri"])
	require.False(t, artifact.OutputRedacted)
}

func TestReplacedArtifactChunksAreFilteredOnTheirOwn(t *testing.T) {
	streams := deltaStreams{}
	chunk := func(text string, appended bool) map[string]any {
		return map[string]any{"artifact_id": "a1", "append": appended, "parts": []any{map[string]any{"text": text}}}
	}
	streams.add(artifactDeltaEvent, 3, chunk("final seller-token", false))
	streams.add(artifactDeltaEvent, 1, chunk("draft seller-", true))
	streams.add(artifactDeltaEvent, 2, chunk("token", true))
	shown := streams.shown(runoutput.ForNonCreator("seller-token"))
	at := func(sequence int32) string {
		return shown[deltaSlot{kind: artifactDeltaEvent, sequence: sequence, key: "parts", part: 0}]
	}
	require.Equal(t, "draft [redacted]", at(1)+at(2))
	require.Equal(t, "final [redacted]", at(3))
}

func TestDeltasThatCarryASummaryAreFilteredAsOneText(t *testing.T) {
	for _, key := range []string{"summary", "query", "prompt"} {
		streams := deltaStreams{}
		streams.add(messageDeltaEvent, 1, map[string]any{key: "using seller-"})
		streams.add(messageDeltaEvent, 2, map[string]any{key: "token"})
		projection := RunProjection{Output: runoutput.ForNonCreator("seller-token")}
		projection.deltas = streams.shown(projection.Output)
		shown := ""
		for sequence, text := range map[int32]string{1: "using seller-", 2: "token"} {
			event := projectRunEvent(projection, RunEventResponse{Sequence: sequence, EventType: messageDeltaEvent, Payload: map[string]any{key: text}})
			shown += event.Payload[key].(string)
		}
		require.NotContains(t, shown, "seller-", key)
	}
}

func TestFilteredArtifactKeepsAnObjectNamedChunks(t *testing.T) {
	artifact := projectRunArtifact(RunProjection{Output: runoutput.ForNonCreator()}, RunArtifactResponse{
		Content: map[string]interface{}{"chunks": map[string]interface{}{"text": "report", "origin": "203.0.113.7"}},
	})
	require.Equal(t, map[string]interface{}{"chunks": map[string]interface{}{"text": "report"}}, artifact.Content)
}
