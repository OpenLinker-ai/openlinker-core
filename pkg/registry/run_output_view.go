package registry

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog/log"

	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runoutput"
)

// proxyRunProjection 给出请求者读取 local_agent_id 的 Proxy Run 时要用的过滤方式。
// Agent 已不存在时按非创建者处理；查询失败时不返回原文。
func (s *Service) proxyRunProjection(ctx context.Context, requestingUserID uuid.UUID, localAgentID string) (runoutput.Projection, error) {
	agentID, err := uuid.Parse(localAgentID)
	if err != nil {
		return runoutput.ForNonCreator(), nil
	}
	agent, err := s.q.GetAgentByID(ctx, agentID)
	if errors.Is(err, pgx.ErrNoRows) {
		return runoutput.ForNonCreator(), nil
	}
	if err != nil {
		log.Error().Err(err).Str("agent_id", agentID.String()).Msg("registry.proxyRunProjection")
		return runoutput.Projection{}, httpx.Internal("查询 Proxy Run 失败")
	}
	return runoutput.ForViewer(requestingUserID, agent.CreatorID, agent.EndpointAuthHeader), nil
}

func (s *Service) projectProxyRunForRequester(ctx context.Context, requestingUserID uuid.UUID, resp ProxyRunResponse) (*ProxyRunResponse, error) {
	// 刚创建的 Run 没有可过滤的内容；此时查询失败不能让调用方以为没有创建成功。
	if resp.Output == nil && resp.OutputSummary == "" && resp.ErrorCode == "" && resp.ErrorMessage == "" {
		return &resp, nil
	}
	projection, err := s.proxyRunProjection(ctx, requestingUserID, resp.LocalAgentID)
	if err != nil {
		return nil, err
	}
	projected := projectProxyRun(projection, resp)
	return &projected, nil
}

func projectProxyRun(projection runoutput.Projection, resp ProxyRunResponse) ProxyRunResponse {
	projection = projection.WithOwnOutput(resp.Output, map[string]any{"text": resp.OutputSummary}, map[string]any{"text": resp.ErrorMessage})
	var outputChanged, summaryChanged, codeChanged, errorChanged bool
	resp.Output, outputChanged = projection.Object(resp.Output)
	resp.OutputSummary, summaryChanged = projection.StoredText(resp.OutputSummary, maxOutputSummaryLength)
	resp.ErrorCode, codeChanged = cutAtLimits(projection, projection.Token, resp.ErrorCode, 80)
	resp.ErrorMessage, errorChanged = cutAtLimits(projection, projection.Text, resp.ErrorMessage, 300, 500, 1000)
	// 远端 Registry 可能已经过滤过。
	resp.OutputRedacted = resp.OutputRedacted || outputChanged || summaryChanged || codeChanged || errorChanged
	return resp
}

func cutAtLimits(projection runoutput.Projection, project func(string) (string, bool), stored string, limits ...int) (string, bool) {
	filtered, _ := project(stored)
	_, body, _ := strings.Cut(stored, ": ")
	for _, text := range []string{stored, body} {
		if slices.ContainsFunc(limits, func(limit int) bool {
			return utf8.RuneCountInString(text) == limit || (len(text) <= limit && len(text) > limit-utf8.UTFMax)
		}) {
			filtered = projection.HideCutTail(filtered, stored, 0)
			break
		}
	}
	return filtered, filtered != stored
}

// projectProxyRunArtifacts 过滤一个 Proxy Run 的全部产物。在输出或任一产物里被剔除的值，在其他产物里也要遮盖。
func projectProxyRunArtifacts(projection runoutput.Projection, output []byte, artifacts []ProxyRunArtifactResponse, texts ...string) []ProxyRunArtifactResponse {
	produced := make([]map[string]any, 0, len(artifacts)+1)
	var runOutput map[string]any
	if json.Unmarshal(output, &runOutput) == nil {
		produced = append(produced, runOutput)
	}
	for _, artifact := range artifacts {
		produced = append(produced, artifact.Content, map[string]any{"text": artifact.Title})
	}
	for _, text := range texts {
		produced = append(produced, map[string]any{"text": text})
	}
	projection = projection.WithOwnOutput(produced...)
	out := make([]ProxyRunArtifactResponse, len(artifacts))
	for i, artifact := range artifacts {
		out[i] = projectProxyRunArtifact(projection, artifact)
	}
	return out
}

func projectProxyRunArtifact(projection runoutput.Projection, artifact ProxyRunArtifactResponse) ProxyRunArtifactResponse {
	artifact.Content, artifact.OutputRedacted = projection.Object(artifact.Content)
	for _, field := range []struct {
		value   *string
		limit   int
		project func(string) (string, bool)
	}{
		{&artifact.Title, maxArtifactTitleLength, projection.Text},
		{&artifact.ArtifactType, maxArtifactTypeLength, projection.Token},
		{&artifact.SourceArtifactID, maxArtifactSourceIDLength, projection.Token},
		{&artifact.MimeType, maxArtifactMimeTypeLength, projection.Token},
		{&artifact.FileURI, maxArtifactFileURILength, projection.Token},
		{&artifact.FileName, maxArtifactFileNameLength, projection.Token},
	} {
		stored := *field.value
		filtered, _ := field.project(stored)
		*field.value = projection.HideCutTail(filtered, stored, field.limit)
		artifact.OutputRedacted = artifact.OutputRedacted || *field.value != stored
	}
	digest, digestChanged := projection.Digest(artifact.FileSHA256)
	artifact.FileSHA256 = digest
	artifact.OutputRedacted = artifact.OutputRedacted || digestChanged
	if artifact.FileSizeBytes != nil && projection.HidesNumber(*artifact.FileSizeBytes) {
		artifact.FileSizeBytes = nil
		artifact.OutputRedacted = true
	}
	return artifact
}
