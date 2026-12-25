package agent

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog/log"

	"github.com/OpenLinker-ai/openlinker-core/pkg/agentpresence"
	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
)

const (
	DefaultOfflineWaitSeconds int32 = 600
	MinOfflineWaitSeconds     int32 = 60
	MaxOfflineWaitSeconds     int32 = 86400
)

type connectionStateTarget struct {
	agentID        uuid.UUID
	connectionMode string
	assign         func(string)
}

func attachConnectionStates(ctx context.Context, queries *db.Queries, targets []connectionStateTarget) {
	agentIDs := make([]uuid.UUID, 0, len(targets))
	for _, target := range targets {
		if isQueuedRuntimeConnectionMode(target.connectionMode) {
			agentIDs = append(agentIDs, target.agentID)
		}
	}
	if len(agentIDs) == 0 {
		return
	}
	states, err := agentpresence.States(ctx, queries, agentIDs)
	if err != nil {
		log.Warn().Err(err).Int("agents", len(agentIDs)).Msg("agent.attachConnectionStates")
		return
	}
	for _, target := range targets {
		if state, ok := states[target.agentID]; ok && isQueuedRuntimeConnectionMode(target.connectionMode) {
			target.assign(state)
		}
	}
}

func (s *MarketService) SetAgentPresenceEnabled(enabled bool) {
	s.agentPresenceEnabled = enabled
}

func (s *Service) agentPresenceEnabled() bool {
	return s.cfg.AgentPresenceOn()
}

func (s *Service) GetOwnerSettings(ctx context.Context, agentID, creatorID uuid.UUID) (*OwnerSettingsResponse, error) {
	if err := s.ensureAgentOwner(ctx, agentID, creatorID); err != nil {
		return nil, err
	}
	response := &OwnerSettingsResponse{AgentID: agentID.String()}
	if !s.agentPresenceEnabled() {
		return response, nil
	}
	seconds := DefaultOfflineWaitSeconds
	settings, err := s.queries.GetAgentOwnerSettings(ctx, agentID)
	switch {
	case err == nil:
		seconds = settings.OfflineWaitSeconds
	case !errors.Is(err, pgx.ErrNoRows):
		log.Error().Err(err).Str("agent_id", agentID.String()).Msg("agent.GetOwnerSettings")
		return nil, httpx.Internal("查询 Agent 设置失败")
	}
	response.OfflineWaitSeconds = &seconds
	return response, nil
}

func (s *Service) UpdateOwnerSettings(ctx context.Context, agentID, creatorID uuid.UUID, req *UpdateOwnerSettingsRequest) (*OwnerSettingsResponse, error) {
	if err := s.ensureAgentOwner(ctx, agentID, creatorID); err != nil {
		return nil, err
	}
	if req == nil || req.OfflineWaitSeconds == nil {
		return nil, httpx.Unprocessable("没有可更新的设置")
	}
	if !s.agentPresenceEnabled() {
		return nil, httpx.Forbidden("此站点未启用离线等待时长设置")
	}
	seconds := *req.OfflineWaitSeconds
	if seconds < MinOfflineWaitSeconds || seconds > MaxOfflineWaitSeconds {
		return nil, httpx.Unprocessable("offline_wait_seconds 必须在 60 到 86400 之间")
	}
	settings, err := s.queries.UpsertAgentOfflineWaitSeconds(ctx, db.UpsertAgentOfflineWaitSecondsParams{
		AgentID: agentID, OfflineWaitSeconds: seconds, CreatorID: creatorID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, httpx.NotFound("Agent 不存在")
	}
	if err != nil {
		log.Error().Err(err).Str("agent_id", agentID.String()).Msg("agent.UpdateOwnerSettings")
		return nil, httpx.Internal("保存 Agent 设置失败")
	}
	stored := settings.OfflineWaitSeconds
	return &OwnerSettingsResponse{AgentID: agentID.String(), OfflineWaitSeconds: &stored}, nil
}
