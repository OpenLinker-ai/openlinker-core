package runoutput

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestScalarsInsideJSONStringsAreHidden(t *testing.T) {
	projection := ForNonCreator().WithRedactedValuesOf(derivedSource())
	inner := `{"key":"k-42","service":4711,"n":1.50}`
	twice, err := json.Marshal(inner)
	require.NoError(t, err)
	output, changed := projection.Object(map[string]any{"content": inner, "twice": string(twice)})
	require.True(t, changed)
	assert.Equal(t, `{"key":"[redacted]","service":"[redacted]","n":1.50}`, output["content"])
	assert.NotContains(t, output["twice"], "k-42")
	assert.NotContains(t, output["twice"], "4711")
	text, changed := projection.ValuesOnly().Text(inner)
	require.True(t, changed)
	assert.NotContains(t, text, "k-42")
	assert.NotContains(t, text, "4711")
}

func TestNumericIdentityIsHiddenWhenWrittenAsText(t *testing.T) {
	output, _ := ForNonCreator().WithRedactedValuesOf(derivedSource()).Object(map[string]any{"service": "4711", "count": "4712"})
	assert.Equal(t, map[string]any{"service": "[redacted]", "count": "4712"}, output)
}

func TestShortBearerTokensAndKeysMatchExactly(t *testing.T) {
	projection := ForNonCreator("Bearer k-42")
	output, changed := projection.Object(map[string]any{"value": "k-42", "k-42": "x", "k-421": "y"})
	require.True(t, changed)
	assert.Equal(t, map[string]any{"value": "[redacted]", "[redacted]": "x", "k-421": "y"}, output)
}

func TestOverflowKeepsNumericMasking(t *testing.T) {
	list := make([]any, 200)
	for i := range list {
		list[i] = "prefix-" + strings.Repeat("x", i+1)
	}
	source := map[string]any{"headers": map[string]any{"Cookie": list}, "caller_service_id": float64(4711)}
	base := ForNonCreator().WithRedactedValuesOf(source)
	for name, projection := range map[string]Projection{
		"together": base,
		"later":    ForNonCreator().WithRedactedValuesOf(map[string]any{"headers": source["headers"]}).WithRedactedValuesOf(map[string]any{"caller_service_id": float64(4711)}),
		"earlier":  base.WithRedactedValuesOf(map[string]any{"seller_user_id": float64(9)}),
	} {
		t.Run(name, func(t *testing.T) {
			output, _ := projection.Object(map[string]any{"service": float64(4711), "count": float64(3)})
			values := []any{}
			for _, value := range output {
				values = append(values, value)
			}
			assert.NotContains(t, values, float64(4711))
			assert.Contains(t, values, float64(3))
		})
	}
}

func TestStartedEventHostIsRemovedBeforeKeysAreMasked(t *testing.T) {
	payload := map[string]any{"endpoint_host": "seller.example", "status": "running"}
	output, changed := ForNonCreator("endpoint").EventPayload("run.started", payload)
	assert.False(t, changed)
	assert.Equal(t, map[string]any{"status": "running"}, output)
	output, _ = ForNonCreator("endpoint").EventPayload("run.started", map[string]any{"endpoint_host": "seller.example", "x": "endpoint"})
	encoded, err := json.Marshal(output)
	require.NoError(t, err)
	assert.NotContains(t, string(encoded), "seller.example")
	assert.Contains(t, payload, "endpoint_host")
	output, _ = ForNonCreator("endpoint_host").EventPayload("run.started", payload)
	assert.Equal(t, map[string]any{"status": "running"}, output)
}

func TestNumbersCanBeCheckedDirectly(t *testing.T) {
	projection := ForNonCreator().WithRedactedValuesOf(derivedSource())
	assert.True(t, projection.HidesNumber(4711))
	assert.False(t, projection.HidesNumber(4712))
	assert.False(t, Projection{}.HidesNumber(4711))
}

func TestProseCredentialsAreMaskedAtAnyDepthAndCollected(t *testing.T) {
	prose := `echo: {"headers":{"Cookie":"sid=private-session"}}`
	output, changed := ForNonCreator().Object(map[string]any{
		"text": prose, "parts": []any{map[string]any{"text": prose}, prose}, "chunks": []any{prose},
	})
	require.True(t, changed)
	encoded, err := json.Marshal(output)
	require.NoError(t, err)
	assert.NotContains(t, string(encoded), "private-session")
	assert.Contains(t, string(encoded), "echo:")
	renamed, changed := ForNonCreator().WithRedactedValuesOf(map[string]any{"log": prose}).Object(map[string]any{"note": "sid=private-session"})
	require.True(t, changed)
	assert.Equal(t, "[redacted]", renamed["note"])
}

func TestCredentialCutAtTheEndOfStoredTextIsHidden(t *testing.T) {
	projection := ForNonCreator("seller-endpoint-token").WithRedactedValuesOf(map[string]any{"origin": "203.0.113.70"})
	for input, expected := range map[string]string{
		"refused seller-endpoint-tok":    "refused [redacted]",
		"refused seller-e...":            "refused [redacted]...",
		"refused seller-endpoint-to…":    "refused [redacted]…",
		"from 203.0.113.7":               "from [redacted]",
		"refused seller":                 "refused seller",
		"seller-endpoint is documented":  "seller-endpoint is documented",
		"seller-endpoint-token seller-e": "[redacted] [redacted]",
	} {
		output, _ := projection.Text(input)
		assert.Equal(t, expected, output, input)
	}
	started := time.Now()
	long := strings.Repeat("a", 1<<20)
	output, _ := ForNonCreator(long + "a").Token(long + "b")
	assert.Equal(t, long+"b", output)
	assert.Less(t, time.Since(started), 5*time.Second)
}

func TestDigestMatchesKnownValuesInAnyCase(t *testing.T) {
	credential := strings.Repeat("AB12", 16)
	projection := ForNonCreator("Bearer " + credential)
	digest, changed := projection.Digest(strings.ToLower(credential))
	assert.True(t, changed)
	assert.Equal(t, "[redacted]", digest)
	other := strings.Repeat("cd34", 16)
	digest, changed = projection.Digest(other)
	assert.False(t, changed)
	assert.Equal(t, other, digest)
	digest, changed = Projection{}.Digest(credential)
	assert.False(t, changed)
	assert.Equal(t, credential, digest)
}
