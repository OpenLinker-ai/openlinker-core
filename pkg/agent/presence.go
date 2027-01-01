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
	if s.cfg.AgentSharingOn() {
		var enabled bool
		err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM agent_owner_settings WHERE agent_id=$1 AND invitations_enabled)`, agentID).Scan(&enabled)
		if err != nil {
			return nil, httpx.Internal("查询协作设置失败")
		}
		response.InvitationsEnabled = &enabled
	}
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
	if req == nil || (req.OfflineWaitSeconds == nil && req.InvitationsEnabled == nil) {
		return nil, httpx.Unprocessable("没有可更新的设置")
	}
	if req.OfflineWaitSeconds != nil {
		if !s.agentPresenceEnabled() {
			return nil, httpx.Forbidden("此站点未启用离线等待时长设置")
		}
		if *req.OfflineWaitSeconds < MinOfflineWaitSeconds || *req.OfflineWaitSeconds > MaxOfflineWaitSeconds {
			return nil, httpx.Unprocessable("offline_wait_seconds 必须在 60 到 86400 之间")
		}
	}
	if req.RisksConfirmed != nil && (req.InvitationsEnabled == nil || !*req.InvitationsEnabled) {
		return nil, httpx.Unprocessable("只在开启邀请时确认风险")
	}
	if req.InvitationsEnabled != nil {
		if !s.cfg.AgentSharingOn() {
			return nil, httpx.Unprocessable("请求包含此站点不支持的设置")
		}
		if *req.InvitationsEnabled {
			if s.cfg.AgentSharingMode != "on" {
				return nil, httpx.Conflict("此站点已暂停新增协作授权")
			}
			if req.RisksConfirmed == nil || !*req.RisksConfirmed {
				return nil, httpx.Unprocessable("开启邀请前请确认运行风险")
			}
		}
	}
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if req.InvitationsEnabled != nil {
			var allowed bool
			err := tx.QueryRow(ctx, `SELECT a.lifecycle_status='active' AND NOT a.browser_execution_profile
                AND NOT EXISTS (SELECT 1 FROM runtime_agent_execution_profiles p WHERE p.agent_id=a.id AND p.execution_profile='browser')
                FROM agents a WHERE a.id=$1 AND a.creator_id=$2 FOR SHARE`, agentID, creatorID).Scan(&allowed)
			if err != nil {
				return err
			}
			if *req.InvitationsEnabled && !allowed {
				return httpx.Conflict("此 Agent 暂不支持协作邀请")
			}
			if _, err = tx.Exec(ctx, `INSERT INTO agent_owner_settings AS s(agent_id,invitations_enabled,risks_confirmed_by,risks_confirmed_at)
                VALUES ($1,$2,CASE WHEN $2 THEN $3::uuid END,CASE WHEN $2 THEN clock_timestamp() END)
                ON CONFLICT(agent_id) DO UPDATE SET invitations_enabled=EXCLUDED.invitations_enabled,
                    risks_confirmed_by=COALESCE(EXCLUDED.risks_confirmed_by,s.risks_confirmed_by),
                    risks_confirmed_at=COALESCE(EXCLUDED.risks_confirmed_at,s.risks_confirmed_at),updated_at=clock_timestamp()`, agentID, *req.InvitationsEnabled, creatorID); err != nil {
				return err
			}
		}
		if req.OfflineWaitSeconds != nil {
			_, err := s.queries.WithTx(tx).UpsertAgentOfflineWaitSeconds(ctx, db.UpsertAgentOfflineWaitSecondsParams{
				AgentID: agentID, OfflineWaitSeconds: *req.OfflineWaitSeconds, CreatorID: creatorID,
			})
			return err
		}
		return nil
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, httpx.NotFound("Agent 不存在")
	}
	if err != nil {
		var failure *httpx.HTTPError
		if errors.As(err, &failure) {
			return nil, failure
		}
		log.Error().Err(err).Str("agent_id", agentID.String()).Msg("agent.UpdateOwnerSettings")
		return nil, httpx.Internal("保存 Agent 设置失败")
	}
	return s.GetOwnerSettings(ctx, agentID, creatorID)
}
