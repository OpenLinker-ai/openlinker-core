package workflow

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog/log"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runoutput"
)

// projectWorkflowRun 就地过滤 resp，只用于返回给查看者的副本。
// 节点之间传递的是库内原值，这里不影响执行。每个节点只按它开始前已完成的他方节点过滤；
// 查看者自己的节点只遮盖来自他方的值，自己产生的字段保留。
func (s *Service) projectWorkflowRun(ctx context.Context, viewerID uuid.UUID, resp *WorkflowRunResponse) error {
	return projectWorkflowRun(ctx, s.queries, viewerID, resp)
}

func ProjectWorkStageOutput(ctx context.Context, tx pgx.Tx, viewerID, runID uuid.UUID, output map[string]any) (map[string]any, error) {
	q := db.New(tx)
	steps, err := q.ListWorkflowRunSteps(ctx, runID)
	if err != nil {
		return nil, err
	}
	view := WorkflowRunResponse{Output: output}
	for _, step := range steps {
		entry := workflowRunStepToResponse(step)
		if len(step.Output) > 0 {
			decoder := json.NewDecoder(bytes.NewReader(step.Output))
			decoder.UseNumber()
			if err := decoder.Decode(&entry.Output); err != nil {
				return nil, err
			}
		}
		view.Steps = append(view.Steps, entry)
	}
	if err := projectWorkflowRun(ctx, q, viewerID, &view); err != nil {
		return nil, err
	}
	return view.Output, nil
}

func projectWorkflowRun(ctx context.Context, queries *db.Queries, viewerID uuid.UUID, resp *WorkflowRunResponse) error {
	if resp == nil {
		return nil
	}
	agents := map[string]workflowStepAgent{}
	for _, step := range resp.Steps {
		if _, seen := agents[step.AgentID]; seen {
			continue
		}
		agent := workflowStepAgent{foreign: true}
		if agentID, err := uuid.Parse(step.AgentID); err == nil {
			row, err := queries.GetAgentByID(ctx, agentID)
			switch {
			case err == nil:
				agent.foreign = runoutput.ForViewer(viewerID, row.CreatorID, row.EndpointAuthHeader).Active()
				if agent.foreign && row.EndpointAuthHeader != nil {
					agent.tokens = []string{*row.EndpointAuthHeader}
				}
			case !errors.Is(err, pgx.ErrNoRows):
				log.Error().Err(err).Str("agent_id", step.AgentID).Msg("workflow.projectWorkflowRun: GetAgentByID")
				return httpx.Internal("查询 workflow_run 失败")
			}
		}
		agents[step.AgentID] = agent
	}
	view := newWorkflowRunView(resp.Steps, agents)
	if len(view.foreign) == 0 && len(resp.Steps) > 0 {
		return nil
	}
	projected := make([]WorkflowRunStepResponse, len(resp.Steps))
	for i, step := range resp.Steps {
		input, output := view.stepProjections(i)
		var inputChanged, outputChanged, errorChanged bool
		step.Input, inputChanged = input.Object(step.Input)
		step.Output, outputChanged = output.Object(step.Output)
		step.Error, errorChanged = storedError(output, step.Error)
		step.OutputRedacted = inputChanged || outputChanged || errorChanged
		projected[i] = step
	}
	combined := view.projection(view.foreign)
	var outputChanged, errorChanged, workerErrorChanged bool
	resp.Output, outputChanged = projectAggregateOutput(combined, resp.Steps, projected, resp.Output)
	resp.Error, errorChanged = storedError(combined, resp.Error)
	resp.LastWorkerError, workerErrorChanged = storedError(combined, resp.LastWorkerError)
	resp.OutputRedacted = outputChanged || errorChanged || workerErrorChanged
	resp.Steps = projected
	return nil
}

// showWorkflowRunAsViewed 把行内容换成查看者能看到的内容，比较时不会因为被隐藏的值不同而报告差异。
func (s *Service) showWorkflowRunAsViewed(ctx context.Context, viewerID uuid.UUID, run *db.WorkflowRun, steps []db.WorkflowRunStep) error {
	view := workflowRunToResponse(*run, steps)
	if err := s.projectWorkflowRun(ctx, viewerID, &view); err != nil {
		return err
	}
	output, err := json.Marshal(view.Output)
	if err != nil {
		return httpx.Internal("查询 workflow_run 失败")
	}
	run.Output = output
	for i := range steps {
		if steps[i].Output, err = json.Marshal(view.Steps[i].Output); err != nil {
			return httpx.Internal("查询 workflow_run 失败")
		}
		steps[i].ErrorMessage = &view.Steps[i].Error
	}
	return nil
}

const maxStoredErrorBytes = 1000

func storedError(projection runoutput.Projection, text string) (string, bool) {
	if len(text) < maxStoredErrorBytes {
		return projection.StoredError(text)
	}
	return projection.StoredText(text, 0)
}

type workflowStepAgent struct {
	foreign bool
	tokens  []string
}

type workflowRunView struct {
	steps   []WorkflowRunStepResponse
	agents  map[string]workflowStepAgent
	foreign []int
}

func newWorkflowRunView(steps []WorkflowRunStepResponse, agents map[string]workflowStepAgent) workflowRunView {
	view := workflowRunView{steps: steps, agents: agents}
	for i, step := range steps {
		if agents[step.AgentID].foreign {
			view.foreign = append(view.foreign, i)
		}
	}
	return view
}

func (v workflowRunView) stepProjections(index int) (input, output runoutput.Projection) {
	step := v.steps[index]
	upstream := []int{}
	for _, i := range v.foreign {
		if i != index && v.steps[i].finishedBefore(step) {
			upstream = append(upstream, i)
		}
	}
	if len(upstream) > 0 {
		input = v.projection(upstream).ValuesOnly()
	}
	if v.agents[step.AgentID].foreign {
		return input, v.projection(append(upstream, index))
	}
	return input, input
}

func (v workflowRunView) projection(sources []int) runoutput.Projection {
	tokens := []string{}
	outputs := make([]map[string]interface{}, 0, len(sources))
	for _, i := range sources {
		tokens = append(tokens, v.agents[v.steps[i].AgentID].tokens...)
		outputs = append(outputs, v.steps[i].Output)
	}
	return runoutput.ForNonCreator(tokens...).WithRedactedValuesOf(outputs...)
}

func (step WorkflowRunStepResponse) finishedBefore(next WorkflowRunStepResponse) bool {
	return !step.finishedAt.IsZero() && !step.finishedAt.After(next.startedAt)
}

// projectAggregateOutput 只在汇总内容与各节点输出完全一致时按节点过滤；
// 自定义 output_mapping 可以生成任意同名字段，一律按全部他方节点过滤。
func projectAggregateOutput(
	combined runoutput.Projection,
	stored, projected []WorkflowRunStepResponse,
	output map[string]interface{},
) (map[string]interface{}, bool) {
	sinks, ok := aggregateTerminalNodes(output["terminal_nodes"])
	included, listed := output["workflow_outputs"].(map[string]interface{})
	if !ok || !listed {
		return combined.Object(output)
	}
	storedOutputs, projectedOutputs := map[string]map[string]interface{}{}, map[string]map[string]interface{}{}
	for i, step := range stored {
		if _, wanted := included[step.NodeKey]; wanted {
			storedOutputs[step.NodeKey] = step.Output
			projectedOutputs[step.NodeKey] = projected[i].Output
		}
	}
	for _, sink := range sinks {
		if _, known := storedOutputs[sink]; !known {
			return combined.Object(output)
		}
	}
	aggregate := func(outputs map[string]map[string]interface{}) map[string]interface{} {
		result := workflowFinalOutput(outputs, sinks)
		result["terminal_nodes"] = output["terminal_nodes"]
		return result
	}
	if !reflect.DeepEqual(output, aggregate(storedOutputs)) {
		return combined.Object(output)
	}
	result := aggregate(projectedOutputs)
	return result, !reflect.DeepEqual(result, output)
}

func aggregateTerminalNodes(value interface{}) ([]string, bool) {
	items, ok := value.([]interface{})
	if !ok {
		return nil, false
	}
	out := make([]string, 0, len(items))
	for _, item := range items {
		nodeKey, ok := item.(string)
		if !ok {
			return nil, false
		}
		out = append(out, nodeKey)
	}
	return out, len(out) > 0
}
