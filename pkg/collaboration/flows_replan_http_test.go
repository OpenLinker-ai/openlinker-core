package collaboration_test

import (
	"encoding/json"
	"testing"

	"github.com/OpenLinker-ai/openlinker-core/pkg/workflow"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestFlowHTTPReplanShowsOnlyOwnedStructuralChanges(t *testing.T) {
	p := newFlowProbe(t)
	original := p.start(2)
	require.NotContains(t, flowStageAt(original, 0), "definition_changes")
	actor, wf, agent := uuid.MustParse(p.users["L"]), uuid.MustParse(p.wf), uuid.MustParse(p.agent)
	originalNode := workflow.WorkflowNodeRequest{Key: "worker", Title: "Worker", AgentID: agent}
	replacement := workflow.WorkflowNodeRequest{Key: "worker", Title: "Sensitive stage", AgentID: agent, Config: map[string]any{"delivery": "must-not-echo"}}
	update := func(v int32, req *workflow.UpdateWorkflowRequest) string {
		t.Helper()
		response, err := p.engine.UpdateWorkflow(p.ctx, actor, wf, v, req)
		require.NoError(t, err)
		return response.VersionID
	}
	second := update(1, &workflow.UpdateWorkflowRequest{Name: "Private name", Description: "Private notes", Nodes: []workflow.WorkflowNodeRequest{replacement, {Key: "publish", Title: "Do not expose", AgentID: agent}}})
	p.write(p.confirm(original, 0), 409)
	d := p.detail()
	require.Equal(t, "needs_replan", d["status"])
	for _, who := range []string{"O", "R1"} {
		view := p.get(who, p.root()+"/flows/"+p.flow, 200)
		require.NotContains(t, view, "stages")
		require.NotContains(t, view, "definition_changes")
	}
	p.get("outsider", p.root()+"/flows/"+p.flow, 404)
	require.NotContains(t, p.get("L", p.root()+"/flows", 200)["items"].([]any)[0].(flowJSON), "stages")
	for i := range 2 {
		stage := flowStageAt(d, i)
		require.Equal(t, p.definition, stage["definition_id"])
		require.EqualValues(t, 2, stage["current_version"])
		change := stage["definition_changes"]
		require.Equal(t, flowJSON{"current_definition_id": second, "current_version": float64(2), "fields": []any{"name", "description", "edges"},
			"added": []any{"publish"}, "removed": []any{}, "modified": []any{flowJSON{"key": "worker", "fields": []any{"title", "config"}}}}, change)
		wire, err := json.Marshal(change)
		require.NoError(t, err)
		for _, secret := range []string{p.agent, "Private name", "Private notes", "Sensitive stage", "Do not expose", "must-not-echo"} {
			require.NotContains(t, string(wire), secret)
		}
	}
	third := update(2, &workflow.UpdateWorkflowRequest{Name: "Individual workflow", Nodes: []workflow.WorkflowNodeRequest{originalNode}})
	change := flowStageAt(p.detail(), 0)["definition_changes"]
	require.Equal(t, flowJSON{"current_definition_id": third, "current_version": float64(3), "fields": []any{}, "added": []any{}, "removed": []any{}, "modified": []any{}}, change)
	fourth := update(3, &workflow.UpdateWorkflowRequest{Name: "Individual workflow", Nodes: []workflow.WorkflowNodeRequest{{Key: "other", AgentID: agent}}})
	change = flowStageAt(p.detail(), 0)["definition_changes"]
	require.Equal(t, flowJSON{"current_definition_id": fourth, "current_version": float64(4), "fields": []any{}, "added": []any{"other"}, "removed": []any{"worker"}, "modified": []any{}}, change)
	p.count(0, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", p.wf)
	_, err := p.engine.SetWorkflowArchived(p.ctx, actor, wf, true)
	require.NoError(t, err)
	archived := flowStageAt(p.detail(), 0)
	require.Nil(t, archived["current_version"])
	require.NotContains(t, archived, "definition_changes")
}
