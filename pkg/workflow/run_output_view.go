package workflow

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog/log"

	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runoutput"
)

// projectWorkflowRun 就地过滤 resp，只用于返回给查看者的副本。
// 节点之间传递的是库内原值，这里不影响执行。步骤输入和汇总输出可能含任一上游节点的内容，
// 只要有一个节点的 Agent 不属于查看者就要过滤；查看者自己的节点没有收到他方内容时保留原输出。
func (s *Service) projectWorkflowRun(ctx context.Context, viewerID uuid.UUID, resp *WorkflowRunResponse) error {
	if resp == nil {
		return nil
	}
	foreignTokens := []string{}
	foreignOutputs := []map[string]interface{}{}
	foreignAgents := map[string]bool{}
	for _, step := range resp.Steps {
		foreign, seen := foreignAgents[step.AgentID]
		if !seen {
			foreign = true
			if agentID, err := uuid.Parse(step.AgentID); err == nil {
				agent, err := s.queries.GetAgentByID(ctx, agentID)
				switch {
				case err == nil:
					foreign = runoutput.ForViewer(viewerID, agent.CreatorID, agent.EndpointAuthHeader).Active()
					if foreign && agent.EndpointAuthHeader != nil {
						foreignTokens = append(foreignTokens, *agent.EndpointAuthHeader)
					}
				case !errors.Is(err, pgx.ErrNoRows):
					log.Error().Err(err).Str("agent_id", step.AgentID).Msg("workflow.projectWorkflowRun: GetAgentByID")
					return httpx.Internal("查询 workflow_run 失败")
				}
			}
			foreignAgents[step.AgentID] = foreign
		}
		if foreign {
			foreignOutputs = append(foreignOutputs, step.Output)
		}
	}
	if len(foreignOutputs) == 0 && len(resp.Steps) > 0 {
		return nil
	}
	combined := runoutput.ForNonCreator(foreignTokens...).WithRedactedValuesOf(foreignOutputs...)
	for i := range resp.Steps {
		step := &resp.Steps[i]
		var inputChanged, outputChanged, errorChanged bool
		step.Input, inputChanged = combined.Object(step.Input)
		projection := combined
		if !foreignAgents[step.AgentID] && !inputChanged {
			projection = combined.ValuesOnly()
		}
		step.Output, outputChanged = projection.Object(step.Output)
		step.Error, errorChanged = projection.Text(step.Error)
		step.OutputRedacted = inputChanged || outputChanged || errorChanged
	}
	var outputChanged, errorChanged, workerErrorChanged bool
	resp.Output, outputChanged = combined.Object(resp.Output)
	resp.Error, errorChanged = combined.Text(resp.Error)
	resp.LastWorkerError, workerErrorChanged = combined.Text(resp.LastWorkerError)
	resp.OutputRedacted = outputChanged || errorChanged || workerErrorChanged
	return nil
}
