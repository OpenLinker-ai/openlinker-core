package db

import (
	"context"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestHasActiveRuntimeSessionForAgentUsesDurableSupportedTruth(t *testing.T) {
	agentID := uuid.New()
	dbtx := &signalQueryDBTX{row: signalQueryRow{values: []any{true}}}
	active, err := New(dbtx).HasActiveRuntimeSessionForAgent(context.Background(), agentID)
	if err != nil || !active {
		t.Fatalf("HasActiveRuntimeSessionForAgent = %v, %v", active, err)
	}
	requireSignalQueryName(t, dbtx.queryRowSQL, "HasActiveRuntimeSessionForAgent")
	if !reflect.DeepEqual(dbtx.queryRowArgs, []any{agentID}) {
		t.Fatalf("HasActiveRuntimeSessionForAgent args = %#v", dbtx.queryRowArgs)
	}
	for _, guard := range []string{
		"s.status IN ('active', 'draining')",
		"n.status IN ('active', 'draining')",
		"n.revoked_at IS NULL",
		"t.status = 'active_runtime'",
		"t.revoked_at IS NULL",
		"t.scopes @> ARRAY['agent:pull']::text[]",
		"t.expires_at > clock_timestamp()",
		"wire.support_tier IN ('current', 'previous')",
		"n.runtime_contract_digest = s.runtime_contract_digest",
		"'persistent_spool'",
		"attachment.detached_at IS NULL",
	} {
		if !strings.Contains(dbtx.queryRowSQL, guard) {
			t.Fatalf("HasActiveRuntimeSessionForAgent missing guard %q:\n%s", guard, dbtx.queryRowSQL)
		}
	}
	for _, obsoleteGuard := range []string{"s.heartbeat_at >=", "n.last_seen_at >="} {
		if strings.Contains(dbtx.queryRowSQL, obsoleteGuard) {
			t.Fatalf("HasActiveRuntimeSessionForAgent retains replaced database heartbeat guard %q:\n%s", obsoleteGuard, dbtx.queryRowSQL)
		}
	}
}

func TestAgentSessionFeatureCountsShareTheDurableTruth(t *testing.T) {
	agentIDs := []uuid.UUID{uuid.New(), uuid.New()}
	unavailable := errors.New("database is away")
	dbtx := &signalQueryDBTX{queryFailure: unavailable}
	counts, err := New(dbtx).ListAgentSessionFeatureCounts(context.Background(), ListAgentSessionFeatureCountsParams{
		AgentIDs: agentIDs, Feature: "session_isolation.v1",
	})
	if !errors.Is(err, unavailable) || counts != nil {
		t.Fatalf("ListAgentSessionFeatureCounts = %#v, %v", counts, err)
	}
	requireSignalQueryName(t, dbtx.querySQL, "ListAgentSessionFeatureCounts")
	if !reflect.DeepEqual(dbtx.queryArgs, []any{agentIDs, "session_isolation.v1"}) {
		t.Fatalf("ListAgentSessionFeatureCounts args = %#v", dbtx.queryArgs)
	}
	source, err := os.ReadFile("../queries/runtime_nodes.sql")
	if err != nil {
		t.Fatal(err)
	}
	normalize := func(statement string) string {
		return strings.Join(strings.Fields(statement), "")
	}
	documented := func(name string) string {
		_, rest, found := strings.Cut(string(source), "-- name: "+name+"\n")
		if !found {
			t.Fatalf("no query %s", name)
		}
		for strings.HasPrefix(rest, "--") {
			_, rest, _ = strings.Cut(rest, "\n")
		}
		statement, _, _ := strings.Cut(rest, ";")
		return normalize(statement)
	}
	implemented := func(statement string) string {
		_, body, _ := strings.Cut(statement, "\n")
		return normalize(body)
	}
	if got, want := implemented(hasActiveRuntimeSessionForAgent), documented("HasActiveRuntimeSessionForAgent :one"); got != want {
		t.Fatalf("HasActiveRuntimeSessionForAgent differs from its query file:\n%s\n%s", got, want)
	}
	if got, want := implemented(dbtx.querySQL), documented("ListAgentSessionFeatureCounts :many"); got != want {
		t.Fatalf("ListAgentSessionFeatureCounts differs from its query file:\n%s\n%s", got, want)
	}
	truth := func(statement, agent string) string {
		_, rest, found := strings.Cut(statement, "FROMruntime_sessionss")
		filter, _, closed := strings.Cut(rest, "attachment.detached_atISNULL)")
		if !found || !closed || strings.Count(filter, "s.agent_id="+agent) != 1 {
			t.Fatalf("no session filter for %s in %s", agent, statement)
		}
		return strings.Replace(filter, "s.agent_id="+agent, "s.agent_id=AGENT", 1)
	}
	one, many := truth(implemented(hasActiveRuntimeSessionForAgent), "$1"), truth(implemented(dbtx.querySQL), "a.id")
	if one != many {
		t.Fatalf("session filters differ:\n%s\n%s", many, one)
	}
}

func TestRetryRuntimeSignalSchedulesWithDatabaseClock(t *testing.T) {
	now := time.Date(2026, 7, 12, 1, 0, 0, 0, time.UTC)
	id, agentID, owner := uuid.New(), uuid.New(), uuid.New()
	lastError := "SIGNAL_PUBLISH_FAILED"
	values := []any{
		id, "run.available", agentID, (*uuid.UUID)(nil), []byte(`{}`),
		now, now.Add(time.Second), "pending", (*uuid.UUID)(nil), (*time.Time)(nil),
		(*time.Time)(nil), int32(2), &lastError,
	}
	dbtx := &signalQueryDBTX{row: signalQueryRow{values: values}}
	row, err := New(dbtx).RetryRuntimeSignal(context.Background(), RetryRuntimeSignalParams{
		ID: id, LeaseOwner: owner, RetryAfterMs: 750, LastError: "SIGNAL_PUBLISH_FAILED",
	})
	if err != nil || row.ID != id {
		t.Fatalf("RetryRuntimeSignal = %#v, %v", row, err)
	}
	requireSignalQueryName(t, dbtx.queryRowSQL, "RetryRuntimeSignal")
	if !strings.Contains(dbtx.queryRowSQL, "available_at = clock_timestamp() +") ||
		!strings.Contains(dbtx.queryRowSQL, "INTERVAL '1 millisecond'") {
		t.Fatalf("RetryRuntimeSignal does not use database clock:\n%s", dbtx.queryRowSQL)
	}
	if !reflect.DeepEqual(dbtx.queryRowArgs, []any{id, owner, int64(750), "SIGNAL_PUBLISH_FAILED"}) {
		t.Fatalf("RetryRuntimeSignal args = %#v", dbtx.queryRowArgs)
	}
}

func requireSignalQueryName(t *testing.T, sql, name string) {
	t.Helper()
	if !strings.Contains(sql, "-- name: "+name) {
		t.Fatalf("query is not %s:\n%s", name, sql)
	}
}

type signalQueryDBTX struct {
	queryRowSQL  string
	queryRowArgs []any
	row          pgx.Row
	querySQL     string
	queryArgs    []any
	queryFailure error
}

func (*signalQueryDBTX) Exec(context.Context, string, ...interface{}) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, nil
}

func (f *signalQueryDBTX) Query(_ context.Context, sql string, args ...interface{}) (pgx.Rows, error) {
	f.querySQL = sql
	f.queryArgs = append([]any(nil), args...)
	return nil, f.queryFailure
}

func (f *signalQueryDBTX) QueryRow(_ context.Context, sql string, args ...interface{}) pgx.Row {
	f.queryRowSQL = sql
	f.queryRowArgs = append([]any(nil), args...)
	return f.row
}

type signalQueryRow struct {
	values []any
}

func (r signalQueryRow) Scan(dest ...any) error {
	if len(dest) != len(r.values) {
		return pgx.ErrNoRows
	}
	for index, value := range r.values {
		target := reflect.ValueOf(dest[index])
		if target.Kind() != reflect.Pointer || target.IsNil() {
			return pgx.ErrNoRows
		}
		target = target.Elem()
		if value == nil {
			target.SetZero()
			continue
		}
		source := reflect.ValueOf(value)
		if !source.Type().AssignableTo(target.Type()) {
			return pgx.ErrNoRows
		}
		target.Set(source)
	}
	return nil
}
