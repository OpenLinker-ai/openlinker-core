package agentpresence

import (
	"context"

	"github.com/google/uuid"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
)

const (
	StateAvailable = "available"
	StateFull      = "full"
	StateDraining  = "draining"
	StateOffline   = "offline"
)

type Summary struct {
	AttachedSessions  int32
	AcceptingSessions int32
	FreeSessions      int32
}

func (s Summary) Online() bool {
	return s.AttachedSessions > 0
}

func (s Summary) State() string {
	switch {
	case s.AttachedSessions <= 0:
		return StateOffline
	case s.FreeSessions > 0:
		return StateAvailable
	case s.AcceptingSessions > 0:
		return StateFull
	default:
		return StateDraining
	}
}

type summaryQuerier interface {
	ListAgentConnectionSummaries(context.Context, []uuid.UUID) ([]db.AgentConnectionSummary, error)
}

func Summaries(ctx context.Context, queries summaryQuerier, agentIDs []uuid.UUID) (map[uuid.UUID]Summary, error) {
	out := make(map[uuid.UUID]Summary, len(agentIDs))
	if len(agentIDs) == 0 {
		return out, nil
	}
	rows, err := queries.ListAgentConnectionSummaries(ctx, agentIDs)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		out[row.AgentID] = Summary{
			AttachedSessions:  row.AttachedSessions,
			AcceptingSessions: row.AcceptingSessions,
			FreeSessions:      row.FreeSessions,
		}
	}
	return out, nil
}

func SummaryFor(ctx context.Context, queries summaryQuerier, agentID uuid.UUID) (Summary, error) {
	summaries, err := Summaries(ctx, queries, []uuid.UUID{agentID})
	if err != nil {
		return Summary{}, err
	}
	return summaries[agentID], nil
}

func States(ctx context.Context, queries summaryQuerier, agentIDs []uuid.UUID) (map[uuid.UUID]string, error) {
	summaries, err := Summaries(ctx, queries, agentIDs)
	if err != nil {
		return nil, err
	}
	states := make(map[uuid.UUID]string, len(agentIDs))
	for _, agentID := range agentIDs {
		states[agentID] = summaries[agentID].State()
	}
	return states, nil
}
