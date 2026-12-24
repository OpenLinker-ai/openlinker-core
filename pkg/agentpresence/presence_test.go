package agentpresence

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
)

type fakeSummaries struct {
	rows  []db.AgentConnectionSummary
	err   error
	calls int
	asked []uuid.UUID
}

func (f *fakeSummaries) ListAgentConnectionSummaries(_ context.Context, agentIDs []uuid.UUID) ([]db.AgentConnectionSummary, error) {
	f.calls++
	f.asked = append([]uuid.UUID(nil), agentIDs...)
	return f.rows, f.err
}

func TestSummaryState(t *testing.T) {
	for _, tc := range []struct {
		name    string
		summary Summary
		state   string
		online  bool
	}{
		{"no session", Summary{}, StateOffline, false},
		{"free slot", Summary{AttachedSessions: 2, AcceptingSessions: 2, FreeSessions: 1}, StateAvailable, true},
		{"accepting without a free slot", Summary{AttachedSessions: 2, AcceptingSessions: 1}, StateFull, true},
		{"only draining", Summary{AttachedSessions: 3}, StateDraining, true},
		{"negative counts are offline", Summary{AttachedSessions: -1, FreeSessions: 1}, StateOffline, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.summary.State(); got != tc.state {
				t.Fatalf("state = %q, want %q", got, tc.state)
			}
			if got := tc.summary.Online(); got != tc.online {
				t.Fatalf("online = %t, want %t", got, tc.online)
			}
		})
	}
}

func TestStatesReadsOnePageInOneStatement(t *testing.T) {
	first, second, absent := uuid.New(), uuid.New(), uuid.New()
	fake := &fakeSummaries{rows: []db.AgentConnectionSummary{
		{AgentID: first, AttachedSessions: 1, AcceptingSessions: 1, FreeSessions: 1},
		{AgentID: second, AttachedSessions: 1},
	}}
	states, err := States(context.Background(), fake, []uuid.UUID{first, second, absent})
	if err != nil {
		t.Fatal(err)
	}
	if fake.calls != 1 || len(fake.asked) != 3 {
		t.Fatalf("calls = %d asked = %v, want one statement for the whole page", fake.calls, fake.asked)
	}
	if states[first] != StateAvailable || states[second] != StateDraining || states[absent] != StateOffline {
		t.Fatalf("states = %v", states)
	}
}

func TestStatesSkipsTheDatabaseForAnEmptyPage(t *testing.T) {
	fake := &fakeSummaries{}
	states, err := States(context.Background(), fake, nil)
	if err != nil || len(states) != 0 || fake.calls != 0 {
		t.Fatalf("states = %v err = %v calls = %d", states, err, fake.calls)
	}
}

func TestStatesReturnsTheQueryError(t *testing.T) {
	want := errors.New("database unavailable")
	if _, err := States(context.Background(), &fakeSummaries{err: want}, []uuid.UUID{uuid.New()}); !errors.Is(err, want) {
		t.Fatalf("err = %v, want %v", err, want)
	}
	if _, err := SummaryFor(context.Background(), &fakeSummaries{err: want}, uuid.New()); !errors.Is(err, want) {
		t.Fatalf("err = %v, want %v", err, want)
	}
}
