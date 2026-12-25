package workflow

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

type mappingV2GoldenFile struct {
	Mapping json.RawMessage `json:"mapping"`
	Cases   []struct {
		Name          string                            `json:"name"`
		Input         map[string]interface{}            `json:"input"`
		Outputs       map[string]map[string]interface{} `json:"outputs"`
		Expect        json.RawMessage                   `json:"expect"`
		ErrorContains []string                          `json:"error_contains"`
	} `json:"cases"`
}

func TestWorkflowMappingV2GoldenCases(t *testing.T) {
	raw, err := os.ReadFile("testdata/mapping_v2_golden.json")
	require.NoError(t, err)
	var golden mappingV2GoldenFile
	require.NoError(t, json.Unmarshal(raw, &golden))
	mapping, err := parseWorkflowMappingV2(mustJSON(t, string(golden.Mapping)), false)
	require.NoError(t, err)
	output, err := parseWorkflowMappingV2(mustJSON(t, string(golden.Mapping)), true)
	require.NoError(t, err)
	require.NotEmpty(t, golden.Cases)
	for _, c := range golden.Cases {
		t.Run(c.Name, func(t *testing.T) {
			for _, m := range []*workflowMappingV2{mapping, output} {
				got, err := m.evaluate(workflowMappingContext{input: c.Input, outputs: c.Outputs})
				if len(c.ErrorContains) > 0 {
					require.Error(t, err)
					for _, part := range c.ErrorContains {
						require.ErrorContains(t, err, part)
					}
					continue
				}
				require.NoError(t, err)
				encoded, err := json.Marshal(got)
				require.NoError(t, err)
				require.JSONEq(t, string(c.Expect), string(encoded))
			}
		})
	}
}
