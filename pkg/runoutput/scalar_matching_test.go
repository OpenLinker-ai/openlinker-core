package runoutput

import (
	"encoding/json"
	"strings"
	"testing"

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

func TestTailOfCutTextIsHiddenWithoutRevealingWhetherItMatches(t *testing.T) {
	projection := ForNonCreator("Bearer sample-value")
	for _, short := range []string{"Bearer s", "Bearer x", "refused sample-val", "sample-v..."} {
		output, changed := projection.StoredError(short)
		assert.False(t, changed, short)
		assert.Equal(t, short, output)
	}
	for _, limit := range []int{120, 200, 500, 1000, 10000} {
		for _, guess := range []string{"sample-val", "sample-xyz"} {
			text := strings.Repeat("数", limit-len(guess)-1) + " " + guess
			output, changed := projection.StoredText(text, limit)
			assert.True(t, changed)
			assert.Equal(t, strings.TrimSuffix(text, guess)+"[redacted]", output)
			unspaced := strings.Repeat("数", limit-len(guess)) + guess
			output, _ = projection.StoredText(unspaced, limit)
			assert.Equal(t, strings.TrimSuffix(unspaced, guess)+"[redacted]", output)
		}
	}
	prefixed := "agent endpoint: " + strings.Repeat("x", 489) + " sample-val"
	output, _ := projection.StoredError(prefixed)
	assert.Equal(t, strings.TrimSuffix(prefixed, "sample-val")+"[redacted]", output)
	unknown, _ := ForNonCreator().StoredError(prefixed)
	assert.Equal(t, prefixed, unknown)
	minified, _ := projection.StoredText(strings.Repeat("x", 10000), 10000)
	assert.Equal(t, strings.Repeat("x", 10000-4096)+"[redacted]", minified)
}

func TestOutputOfTheStoredLengthIsNotTreatedAsCut(t *testing.T) {
	projection := ForNonCreator("Bearer sample-value")
	for _, limit := range []int{120, 200, 500, 1000, 10000} {
		object := map[string]any{"image": strings.Repeat("QUJD", limit/4), "list": []any{strings.Repeat("字", limit)}}
		output, changed := projection.Object(object)
		assert.False(t, changed, limit)
		assert.Equal(t, object, output)
	}
}

func TestCutErrorFieldsOfPlatformEventsHideTheirTail(t *testing.T) {
	projection := ForNonCreator("sample-secret-value")
	payload := map[string]any{
		"error_code": strings.Repeat("E", 110) + " sample-se", "error_message": strings.Repeat("m", 490) + " sample-se",
		"duration_ms": 5,
	}
	output, changed := projection.EventPayload("run.failed", payload)
	assert.True(t, changed)
	assert.Equal(t, strings.Repeat("E", 110)+" [redacted]", output["error_code"])
	assert.Equal(t, strings.Repeat("m", 490)+" [redacted]", output["error_message"])
	delta := map[string]any{"error_message": strings.Repeat("m", 490) + " ordinary-"}
	output, changed = projection.EventPayload("run.message.delta", delta)
	assert.False(t, changed)
	assert.Equal(t, delta, output)
}

func TestPiecesOfOneTextHideAValueSplitBetweenThem(t *testing.T) {
	projection := ForNonCreator("sample-secret-value")
	for _, tc := range []struct{ pieces, expected []string }{
		{[]string{"plain ", "text"}, []string{"plain ", "text"}},
		{[]string{"a ", "use sample-", "secret", "-value now", " z"}, []string{"a ", "use [redacted]", "", " now", " z"}},
		{[]string{"用sample-", "secret-value。"}, []string{"用[redacted]", "。"}},
		{[]string{"sample-secret-value ", "and more"}, []string{"[redacted] ", "and more"}},
	} {
		assert.Equal(t, tc.expected, projection.Pieces(tc.pieces))
	}
	letters := strings.Split("x sample-secret-value y", "")
	assert.Equal(t, "x [redacted] y", strings.Join(projection.Pieces(letters), ""))
	assert.Equal(t, letters, Projection{}.Pieces(letters))
	split := ForNonCreator().Pieces([]string{`{"ori`, `gin":"203.0.`, `113.7","ok":true}`})
	assert.Equal(t, `{"ok":true}`, strings.Join(split, ""))
}

func TestConfiguredCredentialIsRemovedBeforeProseRulesSplitIt(t *testing.T) {
	for _, credential := range []string{"Token private-value-123", `pa"ss private-value-123`, "a,b;private-value-123"} {
		projection := ForNonCreator(credential)
		for _, text := range []string{
			"X-OpenLinker-Token: " + credential, "seller_user_id=" + credential, `log "x-openlinker-token":"` + credential + `" end`,
		} {
			output, changed := projection.Text(text)
			assert.True(t, changed)
			assert.NotContains(t, output, "private-value-123", text)
			object, _ := projection.Object(map[string]any{"nested": []any{text}})
			assert.NotContains(t, object["nested"].([]any)[0], "private-value-123", text)
			raw, err := json.Marshal(map[string]any{"text": text})
			require.NoError(t, err)
			filtered, _ := projection.JSON(raw)
			assert.NotContains(t, string(filtered), "private-value-123", text)
		}
	}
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
