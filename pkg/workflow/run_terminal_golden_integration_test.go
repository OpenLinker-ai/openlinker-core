package workflow_test

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	runtimemod "github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workflow"
)

type runTerminalGoldenCase struct {
	Name  string `json:"name"`
	Nodes []struct {
		Key    string                 `json:"key"`
		Config map[string]interface{} `json:"config"`
	} `json:"nodes"`
	Edges         []map[string]interface{}   `json:"edges"`
	OutputMapping map[string]interface{}     `json:"output_mapping"`
	Agent         map[string]json.RawMessage `json:"agent"`
	Expect        struct {
		Status        string            `json:"status"`
		Output        json.RawMessage   `json:"output"`
		ErrorContains []string          `json:"error_contains"`
		ErrorExcludes []string          `json:"error_excludes"`
		States        map[string]string `json:"states"`
	} `json:"expect"`
}

func TestWorkflowRunTerminalGoldenCases(t *testing.T) {
	raw, err := os.ReadFile("testdata/run_terminal_golden.json")
	require.NoError(t, err)
	var cases []runTerminalGoldenCase
	require.NoError(t, json.Unmarshal(raw, &cases))
	require.NotEmpty(t, cases)
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			f := newEngineFixture(t, func(_ int64, w http.ResponseWriter, r *http.Request) {
				var req runtimemod.AgentRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				key, _ := req.Input["node_key"].(string)
				answer, ok := c.Agent[key]
				if string(answer) == `"fail"` {
					http.Error(w, "node failed", http.StatusInternalServerError)
					return
				}
				output := map[string]interface{}{}
				if ok {
					require.NoError(t, json.Unmarshal(answer, &output))
				}
				writeAgentOutput(w, output)
			})
			nodes := make([]workflow.WorkflowNodeRequest, 0, len(c.Nodes))
			for _, node := range c.Nodes {
				nodes = append(nodes, workflow.WorkflowNodeRequest{Key: node.Key, Config: node.Config})
			}
			var output map[string]interface{}
			if c.OutputMapping != nil {
				output = c.OutputMapping
			}
			workflowID := createV2Workflow(t, f, nodes, c.Edges, output)
			ctx := context.Background()
			_, runErr := f.svc.RunWorkflow(ctx, f.ownerID, workflowID, &workflow.RunWorkflowRequest{})
			var runID uuid.UUID
			require.NoError(t, f.pool.QueryRow(ctx, `SELECT id FROM workflow_runs WHERE workflow_id = $1`, workflowID).Scan(&runID))
			run, err := f.svc.GetWorkflowRun(ctx, f.ownerID, runID)
			require.NoError(t, err)

			require.Equal(t, c.Expect.Status, run.Status, run.Error)
			if c.Expect.Status == "success" {
				require.NoError(t, runErr)
			} else {
				require.Error(t, runErr)
			}
			var storedOutput []byte
			require.NoError(t, f.pool.QueryRow(ctx, `SELECT output FROM workflow_runs WHERE id = $1`, runID).Scan(&storedOutput))
			if string(c.Expect.Output) == "null" {
				require.True(t, storedOutput == nil || string(storedOutput) == "null", string(storedOutput))
			} else {
				require.JSONEq(t, string(c.Expect.Output), string(storedOutput))
			}
			for _, part := range c.Expect.ErrorContains {
				require.Contains(t, run.Error, part)
			}
			for _, part := range c.Expect.ErrorExcludes {
				require.NotContains(t, run.Error, part)
			}
			rows, err := f.pool.Query(ctx, `SELECT node_key, state FROM workflow_run_nodes WHERE workflow_run_id = $1`, runID)
			require.NoError(t, err)
			defer rows.Close()
			states := map[string]string{}
			for rows.Next() {
				var key, state string
				require.NoError(t, rows.Scan(&key, &state))
				states[key] = state
			}
			require.NoError(t, rows.Err())
			require.Equal(t, c.Expect.States, states)
		})
	}
}
