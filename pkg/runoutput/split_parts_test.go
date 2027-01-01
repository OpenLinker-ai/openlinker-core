package runoutput

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTokensSplitOverPartsAreHidden(t *testing.T) {
	projection := ForNonCreator("seller-token-0001")
	output := map[string]any{"artifacts": []any{map[string]any{"parts": []any{
		map[string]any{"type": "text", "text": "using seller-to"},
		map[string]any{"type": "text", "text": "ken-0001 now"},
	}}}, "plain": map[string]any{"parts": []any{"seller-to", "ken-0001"}}}
	raw, err := json.Marshal(output)
	require.NoError(t, err)
	texts := func(value any) string {
		out := ""
		for _, part := range value.([]any) {
			if object, ok := part.(map[string]any); ok {
				require.Equal(t, "text", object["type"])
				part = object["text"]
			}
			out += part.(string)
		}
		return out
	}
	check := func(shown map[string]any) {
		require.Equal(t, "using [redacted] now", texts(shown["artifacts"].([]any)[0].(map[string]any)["parts"]))
		require.Equal(t, "[redacted]", texts(shown["plain"].(map[string]any)["parts"]))
	}
	shown, changed := projection.Object(output)
	require.True(t, changed)
	check(shown)

	filtered, changed := projection.JSON(raw)
	require.True(t, changed)
	fromJSON := map[string]any{}
	require.NoError(t, json.Unmarshal(filtered, &fromJSON))
	check(fromJSON)

	embedded, changed := projection.Text(string(raw))
	require.True(t, changed)
	require.JSONEq(t, string(filtered), embedded)
	require.Contains(t, fmt.Sprint(output), "seller-to")
}

func TestOrdinaryPartsAndSchemasStayTheSame(t *testing.T) {
	output := map[string]any{
		"parts": []any{map[string]any{"text": "one "}, map[string]any{"data": 1.0}, "two"},
		"schema": map[string]any{"properties": map[string]any{
			"title":          map[string]any{"type": "string", "description": "a name"},
			"seller_user_id": map[string]any{"type": "string", "description": "a name"},
		}},
	}
	projection := ForNonCreator("seller-token-0001").WithOwnOutput(output)
	shown, _ := projection.Object(output)
	require.Equal(t, output["parts"], shown["parts"])
	require.Equal(t, map[string]any{"type": "string", "description": "a name"},
		shown["schema"].(map[string]any)["properties"].(map[string]any)["title"])
}

func TestAgentStatusErrorsAreNotTreatedAsCut(t *testing.T) {
	projection := ForNonCreator("seller-token-0001")
	payload := map[string]any{"error_code": strings.Repeat("E", 130), "error_message": strings.Repeat("word ", 120) + "the-end"}
	shown, changed := projection.EventPayload("run.status.changed", payload)
	require.False(t, changed)
	require.Equal(t, payload, shown)
}
