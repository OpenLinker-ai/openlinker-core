package runoutput

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func derivedSource() map[string]any {
	return map[string]any{
		"origin":            "::1",
		"caller_service_id": float64(4711),
		"seller_user_id":    json.Number("90071992547409931"),
		"headers": map[string]any{
			"X-Openlinker-User-Id": "7f0c1d52-0000-4000-8000-000000000001",
			"X-Api-Key":            "k-42",
			"X-Real-Ip":            "198.51.100.4",
			"Accept":               "application/json",
			"request":              map[string]any{"Cookie": "nested-cookie"},
		},
	}
}

func TestEveryRemovedScalarIsHiddenAfterRenaming(t *testing.T) {
	projection := ForNonCreator().WithRedactedValuesOf(derivedSource())
	renamed := map[string]any{
		"where": "::1", "service": float64(4711), "seller": json.Number("90071992547409931"),
		"user": "id 7f0c1d52-0000-4000-8000-000000000001", "key": "k-42", "nested": "nested-cookie",
		"accept": "application/json", "count": float64(4712), "note": "k-42 is a model name",
	}
	output, changed := projection.Object(renamed)
	require.True(t, changed)
	for _, key := range []string{"where", "service", "seller", "key", "nested"} {
		assert.Equal(t, "[redacted]", output[key], key)
	}
	assert.Equal(t, "id [redacted]", output["user"])
	assert.Equal(t, "application/json", output["accept"])
	assert.Equal(t, float64(4712), output["count"])
	assert.Equal(t, "k-42 is a model name", output["note"], "short values only match exactly")

	raw, err := json.Marshal(renamed)
	require.NoError(t, err)
	filtered, changed := projection.JSON(raw)
	require.True(t, changed)
	var decoded map[string]any
	require.NoError(t, json.Unmarshal(filtered, &decoded))
	for _, key := range []string{"where", "service", "seller", "key", "nested"} {
		assert.Equal(t, "[redacted]", decoded[key], key)
	}
	assert.Equal(t, float64(4712), decoded["count"])
}

func TestObjectKeysHoldingRemovedValuesAreHidden(t *testing.T) {
	projection := ForNonCreator("seller-endpoint-token").WithRedactedValuesOf(derivedSource())
	grouped := map[string]any{"visits": map[string]any{
		"198.51.100.4": float64(1), "seller-endpoint-token": float64(2), "::1": float64(3), "[redacted]": float64(4), "city": float64(5),
	}}
	for name, project := range map[string]func() map[string]any{
		"object": func() map[string]any {
			output, changed := projection.Object(grouped)
			require.True(t, changed)
			return output
		},
		"json": func() map[string]any {
			raw, err := json.Marshal(grouped)
			require.NoError(t, err)
			filtered, changed := projection.JSON(raw)
			require.True(t, changed)
			var output map[string]any
			require.NoError(t, json.Unmarshal(filtered, &output))
			return output
		},
	} {
		t.Run(name, func(t *testing.T) {
			visits := project()["visits"].(map[string]any)
			require.Len(t, visits, 5, "masked keys must not overwrite each other")
			assert.Equal(t, float64(4), visits["[redacted]"])
			assert.Equal(t, float64(5), visits["city"])
			for key := range visits {
				assert.NotContains(t, key, "198.51.100.4")
				assert.NotContains(t, key, "seller-endpoint-token")
				assert.NotContains(t, key, "::1")
			}
		})
	}
}

func TestOverlappingValuesLeaveNoRemainder(t *testing.T) {
	projection := ForNonCreator("app=abcdefgh", "abcdefghijklmnop")
	output, changed := projection.Token("id app=abcdefghijklmnop end")
	assert.True(t, changed)
	assert.Equal(t, "id [redacted] end", output)
}

func TestLargeHeaderListsAreFilteredQuickly(t *testing.T) {
	values := func(count int) map[string]any {
		list := make([]any, count)
		for i := range list {
			list[i] = fmt.Sprintf("cookie-value-%07d", i)
		}
		return map[string]any{"headers": map[string]any{"Cookie": list}}
	}
	text := strings.Repeat("cookie-value-0000007 and business text ", 2000)
	started := time.Now()
	output, changed := ForNonCreator().WithRedactedValuesOf(values(500)).Object(map[string]any{"text": text})
	require.True(t, changed)
	assert.NotContains(t, output["text"], "cookie-value-0000007")
	assert.Contains(t, output["text"], "business text")

	output, changed = ForNonCreator().WithRedactedValuesOf(values(100000)).Object(map[string]any{"text": text, "count": float64(3)})
	require.True(t, changed)
	assert.NotContains(t, output["text"], "cookie-value-0000007")
	assert.Contains(t, output["text"], "business text")
	assert.Equal(t, float64(3), output["count"])
	assert.Less(t, time.Since(started), 10*time.Second)
}

func TestUnmatchableValueSetsHideText(t *testing.T) {
	list := make([]any, 200)
	for i := range list {
		list[i] = "prefix-" + strings.Repeat("x", i+1)
	}
	output, changed := ForNonCreator().WithRedactedValuesOf(map[string]any{"headers": map[string]any{"Cookie": list}}).
		Object(map[string]any{"text": "business text", "count": float64(3)})
	require.True(t, changed)
	encoded, err := json.Marshal(output)
	require.NoError(t, err)
	assert.NotContains(t, string(encoded), "business text")
	assert.Contains(t, string(encoded), "3")
}

func TestValuesFromListedHeadersAreHiddenElsewhere(t *testing.T) {
	for name, headers := range map[string]any{
		"pairs":    []any{[]any{"Authorization", "Bearer internal-gateway-key"}, []any{"Accept", "text/plain"}},
		"entries":  []any{map[string]any{"name": "X-Api-Key", "value": "internal-gateway-key"}},
		"embedded": `[["X-Api-Key","internal-gateway-key"]]`,
	} {
		output := map[string]any{"headers": headers, "debug": "sent internal-gateway-key as text/plain"}
		shown, changed := ForNonCreator().WithOwnOutput(output).Object(output)
		require.True(t, changed, name)
		require.Equal(t, "sent [redacted] as text/plain", shown["debug"], name)
	}
}
