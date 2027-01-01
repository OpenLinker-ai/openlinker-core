package workflow

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestUnfinishedForeignStepIsNotASource(t *testing.T) {
	start := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	steps := []WorkflowRunStepResponse{
		{NodeKey: "mine", AgentID: "own", startedAt: start, finishedAt: start.Add(time.Second)},
		{NodeKey: "theirs", AgentID: "foreign", startedAt: start.Add(time.Second)},
		{NodeKey: "last", AgentID: "own", startedAt: start.Add(3 * time.Second)},
	}
	agents := map[string]workflowStepAgent{"own": {}, "foreign": {foreign: true}}
	input, _ := newWorkflowRunView(steps, agents).stepProjections(0)
	require.False(t, input.Active())
	steps[1].finishedAt = start.Add(2 * time.Second)
	view := newWorkflowRunView(steps, agents)
	input, _ = view.stepProjections(0)
	require.False(t, input.Active())
	input, _ = view.stepProjections(2)
	require.True(t, input.Active())
}

func TestSynchronousFailureShowsOnlyTheProjectedError(t *testing.T) {
	for name, tc := range map[string]struct {
		view     *WorkflowRunResponse
		expected string
	}{
		"projected":            {&WorkflowRunResponse{Error: "refused [redacted]", OutputRedacted: true}, "workflow 执行失败: refused [redacted]"},
		"replaced by a cancel": {&WorkflowRunResponse{Error: "canceled by user"}, "workflow 执行失败: canceled by user"},
		"no recorded error":    {&WorkflowRunResponse{Status: "canceled"}, "workflow 执行失败"},
		"no view":              {nil, "workflow 执行失败"},
	} {
		t.Run(name, func(t *testing.T) {
			err := newWorkflowRunFailedError("refused upstream-seller-token", tc.view)
			require.Contains(t, err.Error(), "upstream-seller-token")
			require.Contains(t, workflowExecutionError(err).Error(), tc.expected)
			require.NotContains(t, workflowExecutionError(err).Error(), "upstream-seller-token")
		})
	}
}
