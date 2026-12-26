package runoutput

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSecretsAreMaskedInTheirJSONEscapedForm(t *testing.T) {
	const token = `se"ll\er<token>`
	embedded, err := json.Marshal(map[string]any{"note": "used " + token})
	require.NoError(t, err)
	output, changed := ForNonCreator(token).Object(map[string]any{"body": string(embedded), "plain": token})
	require.True(t, changed)
	assert.NotContains(t, output["body"], `\er`)
	assert.Contains(t, output["body"], "[redacted]")
	assert.Equal(t, "[redacted]", output["plain"])
	assert.True(t, json.Valid([]byte(output["body"].(string))))
}

func TestRedactedValuesFollowRenamedFields(t *testing.T) {
	source := map[string]any{
		"origin":  "203.0.113.7, 198.51.100.4",
		"headers": map[string]any{"Authorization": []any{"Bearer upstream-secret-9"}, "Accept": "application/json"},
		"data":    `{"headers":{"X-Real-Ip":"192.0.2.55"},"kept":"embedded"}`,
		"marker":  "kept",
	}
	projection := ForNonCreator().WithRedactedValuesOf(source)
	output, changed := projection.Object(map[string]any{
		"city":     "203.0.113.7, 198.51.100.4",
		"first":    "from 203.0.113.7",
		"approver": "upstream-secret-9",
		"nested":   []any{map[string]any{"ip": "192.0.2.55"}},
		"accept":   "application/json",
		"marker":   "kept",
	})
	require.True(t, changed)
	encoded, err := json.Marshal(output)
	require.NoError(t, err)
	for _, leaked := range []string{"203.0.113.7", "198.51.100.4", "upstream-secret-9", "192.0.2.55"} {
		assert.NotContains(t, string(encoded), leaked)
	}
	assert.Equal(t, "application/json", output["accept"])
	assert.Equal(t, "kept", output["marker"])
}

func TestRedactedValuesIgnoreShortFragments(t *testing.T) {
	projection := ForNonCreator().WithRedactedValuesOf(map[string]any{
		"headers": map[string]any{"Cookie": "a=1", "X-Api-Key": "yes"}, "origin": "::1",
	})
	output, changed := projection.Object(map[string]any{"answer": "yes, a=1 and ::1"})
	assert.False(t, changed)
	assert.Equal(t, "yes, a=1 and ::1", output["answer"])
}

func TestInactiveProjectionCollectsNothing(t *testing.T) {
	projection := Projection{}.WithRedactedValuesOf(map[string]any{"origin": "203.0.113.7"})
	assert.False(t, projection.Active())
}

func TestProseIsMaskedWhateverTheFieldIsCalled(t *testing.T) {
	prose := `echo: {"headers":{"Authorization":"Bearer x"}}`
	masked := `echo: {"headers":{"Authorization":"[redacted]"}}`
	projection := ForNonCreator()
	for _, key := range []string{"text", "content", "message", "delta", "error_message", "summary", "query", "prompt", "answer"} {
		output, changed := projection.Object(map[string]any{key: prose, "note": "kept"})
		assert.True(t, changed, key)
		assert.Equal(t, map[string]any{key: masked, "note": "kept"}, output)
	}
	event, changed := projection.EventPayload("run.message.delta", map[string]any{"text": prose})
	assert.True(t, changed)
	assert.Equal(t, masked, event["text"])
}

func TestTokenOnlyMasksLiteralSecrets(t *testing.T) {
	projection := ForNonCreator("seller-endpoint-token")
	output, changed := projection.Token("https://files.example/a?sig=seller-endpoint-token")
	assert.True(t, changed)
	assert.Equal(t, "https://files.example/a?sig=[redacted]", output)
	output, changed = projection.Token("AGENT_TIMEOUT")
	assert.False(t, changed)
	assert.Equal(t, "AGENT_TIMEOUT", output)
}

func TestJSONFiltersStoredPayloadAndKeepsUntouchedBytes(t *testing.T) {
	projection := ForNonCreator("seller-endpoint-token")
	stored := []byte(`{"seq":12345678901234567890,"payload":{"text":"echo: {\"headers\":{\"Cookie\":\"abc\"}}","output":{"origin":"203.0.113.7","note":"seller-endpoint-token","n":1.50}}}`)
	filtered, changed := projection.JSON(stored)
	require.True(t, changed)
	assert.JSONEq(t, `{"seq":12345678901234567890,"payload":{"text":"echo: {\"headers\":{\"Cookie\":\"[redacted]\"}}","output":{"note":"[redacted]","n":1.50}}}`, string(filtered))
	assert.Contains(t, string(filtered), "12345678901234567890")

	again, changed := projection.JSON(filtered)
	assert.False(t, changed)
	assert.Equal(t, filtered, again)

	clean := []byte(`{ "a" : 1 }`)
	kept, changed := projection.JSON(clean)
	assert.False(t, changed)
	assert.Equal(t, clean, kept)

	kept, changed = Projection{}.JSON(stored)
	assert.False(t, changed)
	assert.Equal(t, stored, kept)
}
