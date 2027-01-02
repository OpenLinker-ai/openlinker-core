package runtime

import (
	"testing"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/stretchr/testify/require"
)

func TestArtifactNextTextAndReset(t *testing.T) {
	const value = " \n前缀\t😀 {\"text\":\"raw\"} \n"
	for _, raw := range []map[string]any{
		{"artifact_id": "case", "artifact_type": "text", "visibility": "shared", "content": value},
		{"artifact_id": "case", "artifact_type": "text", "visibility": "shared", "content": map[string]any{"text": value}},
		{"artifact_id": "case", "type": "text", "visibility": "shared", "text": value},
		{"artifact_id": "case", "type": "text", "visibility": "shared", "content": value, "text": value},
	} {
		t.Run("exact", func(t *testing.T) {
			draft := artifactDraftFromMap(raw, "draft")
			require.Equal(t, map[string]any{"text": value}, draft.Content)
			require.Equal(t, "shared", draft.Visibility)
			delta := artifactDeltaDraftFromPayload(raw)
			require.Equal(t, value, artifactTextFromParts(delta.Parts))
		})
	}
	t.Run("empty-replacement", func(t *testing.T) {
		old := map[string]any{"text": "obsolete", "parts": []any{"obsolete"}}
		delta := artifactDeltaDraftFromPayload(map[string]any{"artifact_id": "reset", "artifact_type": "text", "text": "", "append": false, "last_chunk": true})
		got := mergeArtifactDeltaContent(old, delta, db.RunArtifactChunk{})
		require.Equal(t, "", artifactTextFromParts(interfaceSliceFromAny(got["parts"])))
		require.Equal(t, "", got["text"])
	})
	t.Run("json", func(t *testing.T) {
		original := map[string]any{"text": "json", "args": "owner"}
		draft := artifactDraftFromMap(map[string]any{"type": "json", "content": original}, "draft")
		require.Equal(t, original, draft.Content)
		require.Equal(t, "json", draft.ArtifactType)
		require.Equal(t, "private", draft.Visibility)
	})
}
