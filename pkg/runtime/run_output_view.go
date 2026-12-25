package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog/log"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runoutput"
)

// RunProjectionQueries 是确定一次读取如何过滤所需的查询。
type RunProjectionQueries interface {
	GetAgentByID(context.Context, uuid.UUID) (db.Agent, error)
	ListForeignWorkflowSources(context.Context, db.ListForeignWorkflowSourcesParams) ([]db.ListForeignWorkflowSourcesRow, error)
}

// RunProjection 分别给出输出和输入的过滤方式。
// 输入通常由查看者自己提供，只有工作流把其他创作者的输出传给这个 Run 时才需要过滤。
type RunProjection struct {
	Output runoutput.Projection
	Input  runoutput.Projection
}

// RunOutputProjection 给出 viewerID 读取该 Run 时要用的过滤方式。
// Agent 已不存在时无法确认创作者，按非创作者处理；查询失败时不返回原文。
func (s *Service) RunOutputProjection(ctx context.Context, viewerID, runID, agentID uuid.UUID) (RunProjection, error) {
	return s.runOutputProjection(ctx, s.queries, viewerID, runID, agentID)
}

func (s *Service) runOutputProjection(
	ctx context.Context,
	queries RunProjectionQueries,
	viewerID, runID, agentID uuid.UUID,
) (RunProjection, error) {
	projection, err := RunProjectionForViewer(ctx, queries, viewerID, runID, agentID)
	if err != nil {
		log.Error().Err(err).Str("run_id", runID.String()).Str("agent_id", agentID.String()).Msg("runtime.runOutputProjection")
		return RunProjection{}, httpx.Internal("查询调用记录失败")
	}
	return projection, nil
}

// RunProjectionForViewer 供读取接口和对外投递共用同一套判断。
func RunProjectionForViewer(ctx context.Context, queries RunProjectionQueries, viewerID, runID, agentID uuid.UUID) (RunProjection, error) {
	projection := RunProjection{Output: runoutput.ForNonCreator()}
	tokens := []string{}
	agent, err := queries.GetAgentByID(ctx, agentID)
	switch {
	case err == nil:
		projection.Output = runoutput.ForViewer(viewerID, agent.CreatorID, agent.EndpointAuthHeader)
		if projection.Output.Active() && agent.EndpointAuthHeader != nil {
			tokens = append(tokens, *agent.EndpointAuthHeader)
		}
	case !errors.Is(err, pgx.ErrNoRows):
		return RunProjection{}, fmt.Errorf("get agent for run projection: %w", err)
	}
	sources, err := queries.ListForeignWorkflowSources(ctx, db.ListForeignWorkflowSourcesParams{RunID: runID, ViewerID: viewerID})
	if err != nil {
		return RunProjection{}, fmt.Errorf("list workflow sources for run projection: %w", err)
	}
	if len(sources) == 0 {
		return projection, nil
	}
	received := runSources{tokens: tokens}
	passedIn := runSources{}
	for _, source := range sources {
		output := map[string]any{}
		if err := json.Unmarshal(source.Output, &output); err != nil {
			return RunProjection{}, fmt.Errorf("decode workflow source output: %w", err)
		}
		received.add(source.EndpointAuthHeader, output)
		// 会话历史由 Core 附带，不在这个 Run 的输入里。
		if !source.FromHistory {
			passedIn.add(source.EndpointAuthHeader, output)
		}
	}
	if len(passedIn.outputs) > 0 {
		projection.Input = passedIn.projection()
	}
	if projection.Output.Active() {
		projection.Output = received.projection()
	} else {
		projection.Output = received.projection().ValuesOnly()
	}
	return projection, nil
}

type runSources struct {
	tokens  []string
	outputs []map[string]any
}

func (s *runSources) add(token *string, output map[string]any) {
	if token != nil {
		s.tokens = append(s.tokens, *token)
	}
	s.outputs = append(s.outputs, output)
}

func (s *runSources) projection() runoutput.Projection {
	return runoutput.ForNonCreator(s.tokens...).WithRedactedValuesOf(s.outputs...)
}

// runRecordProjection 用于事件、产物和消息。一个值可能被拆进几条记录，单看任何一条都认不出来，
// 所以再加上这个 Run 拼好的输出和产物里会被剔除的值。
func (s *Service) runRecordProjection(ctx context.Context, viewerID uuid.UUID, run db.Run) (RunProjection, error) {
	projection, err := s.runOutputProjection(ctx, s.queries, viewerID, run.ID, run.AgentID)
	if err != nil || !projection.Output.Active() {
		return projection, err
	}
	artifacts, err := s.queries.ListRunArtifactsByRun(ctx, run.ID)
	if err != nil {
		log.Error().Err(err).Str("run_id", run.ID.String()).Msg("runtime.runRecordProjection: ListRunArtifactsByRun")
		return RunProjection{}, httpx.Internal("查询运行产物失败")
	}
	assembled := make([]map[string]any, 0, len(artifacts)+1)
	for _, raw := range append([][]byte{run.Output}, artifactContents(artifacts)...) {
		content := map[string]any{}
		if len(raw) > 0 && json.Unmarshal(raw, &content) == nil {
			assembled = append(assembled, content)
		}
	}
	projection.Output = projection.Output.WithOwnOutput(assembled...)
	return projection, nil
}

func artifactContents(artifacts []db.RunArtifact) [][]byte {
	contents := make([][]byte, len(artifacts))
	for i, artifact := range artifacts {
		contents[i] = artifact.Content
	}
	return contents
}

// ProjectRunForViewer 过滤要返回给 viewerID 的 Run，所有把 Run 交给查看者的入口都要经过这里。
func (s *Service) ProjectRunForViewer(ctx context.Context, viewerID uuid.UUID, resp *RunResponse) (*RunResponse, error) {
	if resp == nil {
		return nil, nil
	}
	agentID, agentErr := uuid.Parse(resp.AgentID)
	runID, runErr := uuid.Parse(resp.RunID)
	if agentErr != nil || runErr != nil {
		// 不知道是哪个 Agent 就没有创作者可以比对。
		return ProjectRunResponse(RunProjection{Output: runoutput.ForNonCreator()}, resp), nil
	}
	projection, err := s.runOutputProjection(ctx, s.queries, viewerID, runID, agentID)
	if err != nil {
		return nil, err
	}
	return ProjectRunResponse(projection, resp), nil
}

// ProjectRunResponse 返回过滤后的副本。next_action 取自输出或错误信息，要一起过滤。
func ProjectRunResponse(projection RunProjection, resp *RunResponse) *RunResponse {
	if resp == nil || (!projection.Output.Active() && !projection.Input.Active()) {
		return resp
	}
	out := *resp
	var inputChanged, outputChanged, codeChanged, errorChanged bool
	out.Input, inputChanged = projection.Input.Object(resp.Input)
	out.Output, outputChanged = projection.Output.Object(resp.Output)
	out.ErrorCode, codeChanged = projection.Output.Token(resp.ErrorCode)
	out.ErrorMsg, errorChanged = projection.Output.StoredError(resp.ErrorMsg)
	out.OutputRedacted = inputChanged || outputChanged || codeChanged || errorChanged
	if resp.NextAction != nil {
		action := *resp.NextAction
		if action.Source == nextActionSourceAgent {
			action = *nextActionForSuccess(out.Output, resp.ParentRunID, resp.BillingMode)
		}
		action.Label, _ = projection.Output.Text(action.Label)
		action.Hint, _ = projection.Output.Text(action.Hint)
		action.Href, _ = projection.Output.Text(action.Href)
		action.Type, _ = projection.Output.Token(action.Type)
		action.Method, _ = projection.Output.Token(action.Method)
		action.ResourceType, _ = projection.Output.Token(action.ResourceType)
		action.ResourceID, _ = projection.Output.Token(action.ResourceID)
		action.Source, _ = projection.Output.Token(action.Source)
		action.AdditionalProps, _ = projection.Output.Object(action.AdditionalProps)
		out.NextAction = &action
	}
	return &out
}

func projectRunEvent(projection RunProjection, event RunEventResponse) RunEventResponse {
	event.Payload, event.OutputRedacted = projection.Output.EventPayload(event.EventType, event.Payload)
	return event
}

func projectRunArtifact(projection RunProjection, artifact RunArtifactResponse) RunArtifactResponse {
	content, changed := projection.Output.Object(artifact.Content)
	artifact.Content = joinedArtifactContent(artifact.Content, content)
	title, titleChanged := projection.Output.Text(artifact.Title)
	artifact.Title = title
	changed = changed || titleChanged
	for _, field := range []*string{
		&artifact.ArtifactType, &artifact.SourceArtifactID, &artifact.MimeType, &artifact.FileURI, &artifact.FileName,
	} {
		masked, fieldChanged := projection.Output.Token(*field)
		*field = masked
		changed = changed || fieldChanged
	}
	digest, digestChanged := projection.Output.Digest(artifact.FileSHA256)
	artifact.FileSHA256 = digest
	changed = changed || digestChanged
	if artifact.FileSizeBytes != nil && projection.Output.HidesNumber(*artifact.FileSizeBytes) {
		artifact.FileSizeBytes = nil
		changed = true
	}
	artifact.OutputRedacted = changed
	return artifact
}

func projectRunMessage(projection RunProjection, message RunMessageResponse) RunMessageResponse {
	side := projection.Output
	if message.Role == "user" {
		side = projection.Input
	}
	var payloadChanged, contentChanged bool
	stored := message.Payload
	message.Payload, payloadChanged = side.Object(stored)
	// 由负载生成的正文按过滤后的负载重新生成，截断不会留下无法识别的残段。
	if payloadChanged && message.Content == messageContentFromMap(stored) {
		message.Content = messageContentFromMap(message.Payload)
	}
	message.Content, contentChanged = side.Text(message.Content)
	message.OutputRedacted = payloadChanged || contentChanged
	return message
}

// delegatedRunProjection 把调用方 Agent 的创建者当作查看者：Worker 属于他，子 Agent 的令牌不属于他。
// 任一 Agent 已不存在时无法确认是同一创建者，按非创建者处理。
func delegatedRunProjection(callerCreatorID, targetCreatorID *uuid.UUID, targetEndpointToken *string) runoutput.Projection {
	var viewerID, creatorID uuid.UUID
	if callerCreatorID != nil {
		viewerID = *callerCreatorID
	}
	if targetCreatorID != nil {
		creatorID = *targetCreatorID
	}
	return runoutput.ForViewer(viewerID, creatorID, targetEndpointToken)
}

const delegatedEnvelopeBytes = 16 << 10

// 遮盖后的文字可能比原值长；放不进响应上限时只返回这个占位对象。
var oversizedDelegatedOutput = json.RawMessage(`{"output_redacted":true}`)

// projectDelegatedRun 过滤后返回内容是否有变化。未变化的输出保留原始字节，数字的写法不受影响。
func projectDelegatedRun(view *DelegatedRunView, projection runoutput.Projection) (bool, error) {
	if !projection.Active() {
		return false, nil
	}
	var outputChanged bool
	if len(view.Output) > 0 {
		var output map[string]any
		decoder := json.NewDecoder(bytes.NewReader(view.Output))
		decoder.UseNumber()
		if err := decoder.Decode(&output); err != nil {
			return false, err
		}
		projected, changed := projection.Object(output)
		if changed {
			raw, err := json.Marshal(projected)
			if err != nil {
				return false, err
			}
			if len(raw) > len(view.Output) && int64(len(raw)) > MaxRuntimeMessageBytes-delegatedEnvelopeBytes {
				raw = oversizedDelegatedOutput
			}
			view.Output = raw
			outputChanged = true
		}
	}
	var codeChanged, errorChanged bool
	view.ErrorCode, codeChanged = projection.Token(view.ErrorCode)
	view.ErrorMessage, errorChanged = projection.StoredError(view.ErrorMessage)
	return outputChanged || codeChanged || errorChanged, nil
}

// joinedArtifactContent 处理被拆进多个片段的文本：合并后才命中规则时，各片段改为展示合并后的过滤结果。
func joinedArtifactContent(stored, filtered map[string]interface{}) map[string]interface{} {
	text, _ := filtered["text"].(string)
	storedText, _ := stored["text"].(string)
	parts := interfaceSliceFromAny(filtered["parts"])
	if storedText == "" || storedText != artifactTextFromParts(interfaceSliceFromAny(stored["parts"])) || text == artifactTextFromParts(parts) {
		return filtered
	}
	out := maps.Clone(filtered)
	out["parts"], _ = partsShowing(parts, text)
	chunks := interfaceSliceFromAny(filtered["chunks"])
	rewritten := make([]interface{}, len(chunks))
	for i, item := range chunks {
		rewritten[i] = item
		chunk, ok := item.(map[string]interface{})
		if !ok {
			continue
		}
		chunk = maps.Clone(chunk)
		chunk["parts"], text = partsShowing(interfaceSliceFromAny(chunk["parts"]), text)
		for _, digest := range []string{"parts_sha256", "payload_sha256", "declared_sha256"} {
			delete(chunk, digest)
		}
		rewritten[i] = chunk
	}
	if _, ok := filtered["chunks"]; ok {
		out["chunks"] = rewritten
	}
	delete(out, "last_parts_sha256")
	return out
}

func partsShowing(parts []interface{}, text string) ([]interface{}, string) {
	out := make([]interface{}, len(parts))
	for i, part := range parts {
		out[i] = part
		switch typed := part.(type) {
		case string:
			out[i], text = text, ""
		case map[string]interface{}:
			if _, ok := typed["text"].(string); ok {
				shown := maps.Clone(typed)
				shown["text"], text = text, ""
				out[i] = shown
			}
		}
	}
	return out, text
}
