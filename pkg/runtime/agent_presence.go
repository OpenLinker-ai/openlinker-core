package runtime

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/OpenLinker-ai/openlinker-core/pkg/agentgrant"
	"github.com/OpenLinker-ai/openlinker-core/pkg/agentpresence"
	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/notification"
)

const (
	RunWaitingReasonMissingFeature = agentgrant.MissingFeature
	RunWaitingReasonOffline        = "offline"
	RunWaitingReasonFull           = "full"
	RunWaitingReasonDraining       = "draining"

	runWaitingReasonPayloadKey = agentpresence.WaitingReasonKey

	defaultOfflineWaitWindow     = 10 * time.Minute
	offlineWaitRunWindowHeadroom = 50 * time.Minute
)

type runWaitingFacts struct {
	sessions agentpresence.Summary
}

type runWaitingReasonRule func(runWaitingFacts) (reason string, decided bool)

var runWaitingReasonRules = []runWaitingReasonRule{
	runWaitingReasonWhenOffline,
	runWaitingReasonFromCapacity,
}

func runWaitingReasonWhenOffline(facts runWaitingFacts) (string, bool) {
	if !facts.sessions.Online() {
		return RunWaitingReasonOffline, true
	}
	return "", false
}

func runWaitingReasonFromCapacity(facts runWaitingFacts) (string, bool) {
	switch facts.sessions.State() {
	case agentpresence.StateFull:
		return RunWaitingReasonFull, true
	case agentpresence.StateDraining:
		return RunWaitingReasonDraining, true
	default:
		return "", true
	}
}

func decideRunWaitingReason(facts runWaitingFacts) string {
	for _, rule := range runWaitingReasonRules {
		if reason, decided := rule(facts); decided {
			return reason
		}
	}
	return ""
}

var runWaitingReasonsNotifyingOwner = map[string]bool{
	RunWaitingReasonOffline:        true,
	RunWaitingReasonMissingFeature: true,
}

func (s *Service) agentPresenceEnabled() bool {
	return s != nil && s.cfg.AgentPresenceOn()
}

func (s *Service) offlineWaitWindows(ctx context.Context, agentID uuid.UUID) (time.Duration, time.Duration, error) {
	wait := defaultOfflineWaitWindow
	settings, err := s.queries.GetAgentOwnerSettings(ctx, agentID)
	switch {
	case err == nil:
		wait = time.Duration(settings.OfflineWaitSeconds) * time.Second
	case !errors.Is(err, pgx.ErrNoRows):
		return 0, 0, err
	}
	return wait, wait + offlineWaitRunWindowHeadroom, nil
}

func recordRunWaitingNotification(ctx context.Context, queries *db.Queries, agent db.Agent, callerID uuid.UUID, reason string) error {
	if !runWaitingReasonsNotifyingOwner[reason] || agent.CreatorID == callerID {
		return nil
	}
	occurrence := notification.AgentRunWaiting(agent.CreatorID, agent.ID, reason)
	if reason == RunWaitingReasonMissingFeature {
		occurrence.Payload["required_feature"] = agentgrant.Feature
	}
	return notification.Record(ctx, queries, occurrence)
}

func (s *Service) attachRunWaitingReason(ctx context.Context, runID uuid.UUID, resp *RunResponse) {
	if resp == nil || !(s.agentPresenceEnabled() || s.cfg.AgentSharingOn()) || !isQueuedRuntimeMode(resp.AgentConnectionMode) {
		return
	}
	reason, err := s.queries.GetRunWaitingReason(ctx, runID)
	if err != nil {
		return
	}
	if s.waitingReasonVisible(reason) {
		resp.WaitingReason = reason
	}
}

func (s *Service) waitingReasonVisible(reason string) bool {
	if reason == RunWaitingReasonMissingFeature {
		return s.cfg.AgentSharingOn()
	}
	return s.agentPresenceEnabled()
}

func (s *Service) runEventResponse(event db.RunEvent) RunEventResponse {
	response := runEventToResponse(event)
	reason, _ := response.Payload[runWaitingReasonPayloadKey].(string)
	visible := s.waitingReasonVisible(reason)
	agentpresence.HideWaitingReason(visible, response.EventType, response.Payload)
	return response
}

func (s *Service) collaborationAvailability(ctx context.Context, id uuid.UUID) (bool, string, error) {
	rows, err := s.queries.ListAgentConnectionSummaries(ctx, []uuid.UUID{id})
	if err != nil {
		return false, "", err
	}
	if len(rows) == 0 {
		return false, RunWaitingReasonOffline, nil
	}
	state := agentgrant.ConnectionState(rows[0], true)
	if state == agentpresence.StateAvailable {
		return true, "", nil
	}
	return state != agentpresence.StateOffline, state, nil
}
