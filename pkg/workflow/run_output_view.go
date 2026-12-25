package workflow

import (
	"context"
	"errors"
	"maps"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog/log"

	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runoutput"
)

// projectWorkflowRun 就地过滤 resp，只用于返回给查看者的副本。
// 节点之间传递的是库内原值，这里不影响执行。步骤输入和汇总输出可能含任一上游节点的内容，
// 只要有一个节点的 Agent 不属于查看者就要过滤；查看者自己的节点只遮盖来自他方的值，自己产生的字段保留。
func (s *Service) projectWorkflowRun(ctx context.Context, viewerID uuid.UUID, resp *WorkflowRunResponse) error {
	if resp == nil {
		return nil
	}
	foreignTokens := []string{}
	foreignOutputs := []map[string]interface{}{}
	foreignAgents := map[string]bool{}
	foreignNodes := map[string]bool{}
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
		foreignNodes[step.NodeKey] = foreignNodes[step.NodeKey] || foreign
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
		if !foreignAgents[step.AgentID] {
			projection = combined.ValuesOnly()
		}
		step.Output, outputChanged = projection.Object(step.Output)
		step.Error, errorChanged = projection.Text(step.Error)
		step.OutputRedacted = inputChanged || outputChanged || errorChanged
	}
	var outputChanged, errorChanged, workerErrorChanged bool
	resp.Output, outputChanged = projectAggregateOutput(combined, foreignNodes, resp.Output)
	resp.Error, errorChanged = combined.Text(resp.Error)
	resp.LastWorkerError, workerErrorChanged = combined.Text(resp.LastWorkerError)
	resp.OutputRedacted = outputChanged || errorChanged || workerErrorChanged
	return nil
}

func projectAggregateOutput(combined runoutput.Projection, foreignNodes map[string]bool, output map[string]interface{}) (map[string]interface{}, bool) {
	sinks := aggregateTerminalNodes(output["terminal_nodes"])
	if len(sinks) == 0 {
		return combined.Object(output)
	}
	forNode := func(nodeKey string) runoutput.Projection {
		if foreign, known := foreignNodes[nodeKey]; known && !foreign {
			return combined.ValuesOnly()
		}
		return combined
	}
	remainder := combined
	nodeMaps := []string{"workflow_outputs", "terminal_outputs"}
	if len(sinks) == 1 {
		remainder = forNode(sinks[0])
		nodeMaps = nodeMaps[:1]
	}
	rest := maps.Clone(output)
	delete(rest, "terminal_nodes")
	perNode := map[string]map[string]interface{}{}
	changed := false
	for _, key := range nodeMaps {
		nodes, ok := output[key].(map[string]interface{})
		if !ok {
			continue
		}
		delete(rest, key)
		perNode[key] = make(map[string]interface{}, len(nodes))
		for nodeKey, value := range nodes {
			wrapped, nodeChanged := forNode(nodeKey).Object(map[string]interface{}{"output": value})
			perNode[key][nodeKey] = wrapped["output"]
			changed = changed || nodeChanged
		}
	}
	out, restChanged := remainder.Object(rest)
	out = maps.Clone(out)
	for key, value := range perNode {
		out[key] = value
	}
	out["terminal_nodes"] = output["terminal_nodes"]
	return out, changed || restChanged
}

func aggregateTerminalNodes(value interface{}) []string {
	switch typed := value.(type) {
	case []string:
		return typed
	case []interface{}:
		out := make([]string, 0, len(typed))
		for _, item := range typed {
			nodeKey, ok := item.(string)
			if !ok {
				return nil
			}
			out = append(out, nodeKey)
		}
		return out
	default:
		return nil
	}
}
