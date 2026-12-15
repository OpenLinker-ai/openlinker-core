package workflow

import (
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
)

func TestCompareIdenticalRunsListsNoChangedStepsAsEmptyArray(t *testing.T) {
	workflowID := uuid.New()
	base := db.WorkflowRun{ID: uuid.New(), WorkflowID: workflowID, Status: "failed"}
	candidate := db.WorkflowRun{ID: uuid.New(), WorkflowID: workflowID, Status: "failed"}
	resp := compareWorkflowRuns(base, candidate, nil, nil)
	encoded, err := json.Marshal(resp)
	require.NoError(t, err)
	var decoded map[string]any
	require.NoError(t, json.Unmarshal(encoded, &decoded))
	require.Equal(t, []any{}, decoded["changed_node_keys"])
	require.Equal(t, []any{}, decoded["steps"])
}
