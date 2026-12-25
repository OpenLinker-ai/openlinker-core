package runtime

import (
	"context"

	"github.com/google/uuid"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
)

const RuntimeSessionIsolationFeature = "session_isolation.v1"

const (
	SessionIsolationReported      = "reported"
	SessionIsolationNotReported   = "not_reported"
	SessionIsolationUnknown       = "unknown"
	SessionIsolationNotApplicable = "not_applicable"
)

func SessionIsolationStatus(connectionMode string, activeSessions, reportingSessions int32) string {
	switch {
	case connectionMode != "runtime":
		return SessionIsolationNotApplicable
	case activeSessions == 0:
		return SessionIsolationUnknown
	case reportingSessions == activeSessions:
		return SessionIsolationReported
	default:
		return SessionIsolationNotReported
	}
}

func AgentSessionIsolation(ctx context.Context, queries *db.Queries, agentID uuid.UUID, connectionMode string) (string, error) {
	if connectionMode != "runtime" {
		return SessionIsolationNotApplicable, nil
	}
	statuses, err := SessionIsolationOfAgents(ctx, queries, []uuid.UUID{agentID})
	return statuses[0], err
}

func SessionIsolationOfAgents(ctx context.Context, queries *db.Queries, agentIDs []uuid.UUID) ([]string, error) {
	statuses := make([]string, len(agentIDs))
	for i := range statuses {
		statuses[i] = SessionIsolationUnknown
	}
	if len(agentIDs) == 0 {
		return statuses, nil
	}
	counts, err := queries.ListAgentSessionFeatureCounts(ctx, db.ListAgentSessionFeatureCountsParams{
		AgentIDs: agentIDs, Feature: RuntimeSessionIsolationFeature,
	})
	if err != nil {
		return statuses, err
	}
	known := make(map[uuid.UUID]string, len(counts))
	for _, agent := range counts {
		known[agent.AgentID] = SessionIsolationStatus(agent.ConnectionMode, agent.ActiveSessions, agent.ReportingSessions)
	}
	for i, agentID := range agentIDs {
		if status, found := known[agentID]; found {
			statuses[i] = status
		}
	}
	return statuses, nil
}

func CombineSessionIsolation(statuses []string) string {
	counts := map[string]int{}
	for _, status := range statuses {
		counts[status]++
	}
	total := len(statuses)
	reported, silent, own := counts[SessionIsolationReported], counts[SessionIsolationNotReported], counts[SessionIsolationNotApplicable]
	switch {
	case total == 0:
		return SessionIsolationUnknown
	case reported == total:
		return SessionIsolationReported
	case own == total:
		return SessionIsolationNotApplicable
	case silent+own > 0:
		return SessionIsolationNotReported
	default:
		return SessionIsolationUnknown
	}
}
