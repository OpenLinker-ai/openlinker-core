package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"strings"
	"unicode/utf8"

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
	deltas map[deltaSlot]string
}

// Event 过滤一条事件的负载。
func (p RunProjection) Event(sequence int32, eventType string, payload map[string]any) (map[string]any, bool) {
	filtered, changed := p.Output.EventPayload(eventType, payload)
	filtered, assembled := p.showDelta(eventType, sequence, filtered)
	if (changed || assembled) && eventType == artifactDeltaEvent {
		filtered = withoutDigests(filtered)
	}
	return filtered, changed || assembled
}

// RunOutputProjection 给出 viewerID 读取该 Run 时要用的过滤方式，不含这个 Run 自己产生的内容。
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
		projection.Input = passedIn.projection().ValuesOnly()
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

// RunRecordQueries 另外需要读取这个 Run 的产物、消息和流式片段。
type RunRecordQueries interface {
	RunProjectionQueries
	ListRunProjectionRecords(context.Context, uuid.UUID) ([]db.ListRunProjectionRecordsRow, error)
}

// RunRecordProjection 用于读取和投递一个 Run 的任何内容。在一处被剔除的值，在这个 Run 的其他位置也要遮盖；
// 被拆进几条流式片段的值要在 Run 结束后按拼好的文本遮盖。
func RunRecordProjection(ctx context.Context, queries RunRecordQueries, viewerID uuid.UUID, run db.Run) (RunProjection, error) {
	projection, err := RunProjectionForViewer(ctx, queries, viewerID, run.ID, run.AgentID)
	if err != nil || !projection.Output.Active() {
		return projection, err
	}
	records, err := queries.ListRunProjectionRecords(ctx, run.ID)
	if err != nil {
		return RunProjection{}, fmt.Errorf("list run records for projection: %w", err)
	}
	streams := deltaStreams{}
	produced := make([]map[string]any, 0, len(records)+1)
	finished := isTerminalRunStatus(run.Status)
	for _, record := range append(records, db.ListRunProjectionRecordsRow{Payload: run.Output}) {
		content := map[string]any{}
		if len(record.Payload) == 0 || json.Unmarshal(record.Payload, &content) != nil {
			continue
		}
		produced = append(produced, content)
		if finished && record.Sequence != nil && record.Kind != statusChangedEvent {
			streams.add(record.Kind, *record.Sequence, content)
		}
	}
	for _, text := range streams.texts() {
		produced = append(produced, map[string]any{"text": text})
	}
	projection.Output = projection.Output.WithOwnOutput(produced...)
	projection.deltas = streams.shown(projection.Output)
	return projection, nil
}

// RunRecordProjection 给出 viewerID 读取该 Run 任何内容时要用的过滤方式，run 只需要标识和状态。
func (s *Service) RunRecordProjection(ctx context.Context, viewerID uuid.UUID, run db.Run) (RunProjection, error) {
	return s.runRecordProjection(ctx, viewerID, run)
}

func (s *Service) runRecordProjection(ctx context.Context, viewerID uuid.UUID, run db.Run) (RunProjection, error) {
	projection, err := RunRecordProjection(ctx, s.queries, viewerID, run)
	if err != nil {
		log.Error().Err(err).Str("run_id", run.ID.String()).Str("agent_id", run.AgentID.String()).Msg("runtime.runRecordProjection")
		return RunProjection{}, httpx.Internal("查询调用记录失败")
	}
	return projection, nil
}

func (s *Service) projectionAfterRead(ctx context.Context, viewerID uuid.UUID, run db.Run) (RunProjection, error) {
	if !isTerminalRunStatus(run.Status) {
		current, err := s.queries.GetRunByID(ctx, run.ID)
		if err != nil {
			log.Error().Err(err).Str("run_id", run.ID.String()).Msg("runtime.projectionAfterRead")
			return RunProjection{}, httpx.Internal("查询调用记录失败")
		}
		run = current
	}
	return s.runRecordProjection(ctx, viewerID, run)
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
	projection, err := s.runRecordProjection(ctx, viewerID, db.Run{ID: runID, AgentID: agentID, Status: resp.Status})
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
	projection.Output = projection.Output.WithOwnOutput(resp.Output)
	out := *resp
	var inputChanged, outputChanged, codeChanged, errorChanged bool
	out.Input, inputChanged = projection.Input.Object(resp.Input)
	out.Output, outputChanged = projection.Output.Object(resp.Output)
	out.ErrorCode, codeChanged = projection.Output.StoredCode(resp.ErrorCode)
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
		action.AdditionalProps, _ = projection.Output.EventPayload(resp.Status, action.AdditionalProps)
		out.NextAction = &action
	}
	return &out
}

func projectRunEvent(projection RunProjection, event RunEventResponse) RunEventResponse {
	event.Payload, event.OutputRedacted = projection.Event(event.Sequence, event.EventType, event.Payload)
	return event
}

func (p RunProjection) ArtifactTitle(title string) string {
	shown, _ := p.Output.StoredText(title, maxArtifactTitleLen)
	return shown
}

func projectRunArtifact(projection RunProjection, artifact RunArtifactResponse) RunArtifactResponse {
	output := projection.Output
	content, _ := output.Object(artifact.Content)
	content = joinedArtifactContent(artifact.Content, content)
	for key, limit := range map[string]int{
		"artifact_id": maxArtifactSourceIDLen, "mime_type": maxArtifactMimeTypeLen,
		"file_uri": maxArtifactFileURILen, "file_name": maxArtifactFileNameLen,
	} {
		stored, isText := artifact.Content[key].(string)
		filtered, kept := content[key].(string)
		if utf8.RuneCountInString(stored) > limit {
			continue
		}
		if hidden := output.HideCutTail(filtered, stored, limit); isText && kept && hidden != filtered {
			content = maps.Clone(content)
			content[key] = hidden
		}
	}
	content = withoutStaleDigests(artifact.Content, content)
	changed := !reflect.DeepEqual(content, artifact.Content)
	artifact.Content = content
	title := projection.ArtifactTitle(artifact.Title)
	changed = changed || title != artifact.Title
	artifact.Title = title
	for _, field := range []struct {
		value *string
		limit int
	}{
		{&artifact.ArtifactType, 0},
		{&artifact.SourceArtifactID, maxArtifactSourceIDLen}, {&artifact.MimeType, maxArtifactMimeTypeLen},
		{&artifact.FileURI, maxArtifactFileURILen}, {&artifact.FileName, maxArtifactFileNameLen},
	} {
		masked, fieldChanged := output.Token(*field.value)
		if field.limit > 0 {
			masked, fieldChanged = output.StoredToken(*field.value, field.limit)
		}
		*field.value = masked
		changed = changed || fieldChanged
	}
	digest, digestChanged := output.Digest(artifact.FileSHA256)
	artifact.FileSHA256 = digest
	changed = changed || digestChanged
	if artifact.FileSizeBytes != nil && output.HidesNumber(*artifact.FileSizeBytes) {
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
	if message.EventSequence != nil && message.Role != "user" {
		var assembled bool
		message.Payload, assembled = projection.showDelta(messageDeltaEvent, *message.EventSequence, message.Payload)
		payloadChanged = payloadChanged || assembled
	}
	// 由负载生成的正文按过滤后的负载重新生成，截断不会留下无法识别的残段。
	if side.Active() && message.Content == messageContentFromMap(stored) {
		if payloadChanged {
			message.Content = filteredMessageContent(stored, message.Payload)
		}
	} else {
		message.Content, contentChanged = side.StoredText(message.Content, maxRunMessageContentLen)
	}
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
	projection = projection.WithOwnOutput(map[string]any{"text": view.ErrorMessage})
	var outputChanged bool
	if len(view.Output) > 0 {
		var output map[string]any
		decoder := json.NewDecoder(bytes.NewReader(view.Output))
		decoder.UseNumber()
		if err := decoder.Decode(&output); err != nil {
			return false, err
		}
		projection = projection.WithOwnOutput(output)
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
	view.ErrorCode, codeChanged = projection.StoredCode(view.ErrorCode)
	view.ErrorMessage, errorChanged = projection.StoredError(view.ErrorMessage)
	return outputChanged || codeChanged || errorChanged, nil
}

func filteredMessageContent(stored, filtered map[string]interface{}) string {
	if key := messageContentKey(stored); key != "" {
		if text, ok := filtered[key].(string); ok {
			return truncateRunMessageContent(strings.TrimSpace(text))
		}
	}
	return messageContentFromMap(filtered)
}

// joinedArtifactContent 处理被拆进多个片段的文本：合并后才命中规则时，各片段改为展示合并后的过滤结果。
func joinedArtifactContent(stored, filtered map[string]interface{}) map[string]interface{} {
	text, _ := filtered["text"].(string)
	storedText, _ := stored["text"].(string)
	parts := interfaceSliceFromAny(filtered["parts"])
	if storedText == "" || storedText != artifactTextFromParts(interfaceSliceFromAny(stored["parts"])) {
		return filtered
	}
	chunks, _ := filtered["chunks"].([]interface{})
	if text == artifactTextFromParts(parts) && (chunksText(stored) != storedText || text == chunksText(filtered)) {
		return filtered
	}
	out := maps.Clone(filtered)
	out["parts"], _ = partsShowing(parts, text)
	rewritten := make([]interface{}, len(chunks))
	for i, item := range chunks {
		rewritten[i] = item
		chunk, ok := item.(map[string]interface{})
		if !ok {
			continue
		}
		chunk = maps.Clone(chunk)
		chunk["parts"], text = partsShowing(interfaceSliceFromAny(chunk["parts"]), text)
		rewritten[i] = chunk
	}
	if chunks != nil {
		out["chunks"] = rewritten
	}
	return out
}

func chunksText(content map[string]interface{}) string {
	chunks, _ := content["chunks"].([]interface{})
	parts := []interface{}{}
	for _, item := range chunks {
		if chunk, ok := item.(map[string]interface{}); ok {
			parts = append(parts, interfaceSliceFromAny(chunk["parts"])...)
		}
	}
	return artifactTextFromParts(parts)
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
