package runtime

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
)

func TestSessionIsolationStatusFollowsEveryLiveSession(t *testing.T) {
	for _, test := range []struct {
		name      string
		mode      string
		active    int32
		reporting int32
		want      string
	}{
		{"own HTTP service", "direct_http", 0, 0, SessionIsolationNotApplicable},
		{"own MCP service", "mcp_server", 0, 0, SessionIsolationNotApplicable},
		{"no Node online", "runtime", 0, 0, SessionIsolationUnknown},
		{"isolated Node", "runtime", 1, 1, SessionIsolationReported},
		{"older or unisolated Node", "runtime", 1, 0, SessionIsolationNotReported},
		{"one of two Nodes", "runtime", 2, 1, SessionIsolationNotReported},
		{"both Nodes", "runtime", 2, 2, SessionIsolationReported},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, SessionIsolationStatus(test.mode, test.active, test.reporting))
		})
	}
}

func TestCombinedSessionIsolationNeedsEveryAgent(t *testing.T) {
	const reported, silent, unknown, own = SessionIsolationReported, SessionIsolationNotReported,
		SessionIsolationUnknown, SessionIsolationNotApplicable
	for _, test := range []struct {
		name     string
		statuses []string
		want     string
	}{
		{"nothing to combine", nil, unknown},
		{"every Agent", []string{reported, reported}, reported},
		{"one silent Agent", []string{reported, silent}, silent},
		{"one offline Agent", []string{reported, unknown}, unknown},
		{"silent and offline Agents", []string{unknown, silent}, silent},
		{"one Agent with its own service", []string{reported, own}, silent},
		{"only own services", []string{own, own}, own},
		{"own service and offline Agent", []string{own, unknown}, silent},
		{"unexpected value", []string{reported, "verified"}, unknown},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, CombineSessionIsolation(test.statuses))
		})
	}
}

func TestAgentSessionIsolationReadsOnlyLiveSessionsOfThatAgent(t *testing.T) {
	agentID := uuid.New()
	store := &isolationCounts{rows: []db.ListAgentSessionFeatureCountsRow{
		{AgentID: agentID, ConnectionMode: "runtime", ActiveSessions: 2, ReportingSessions: 2},
	}}
	status, err := AgentSessionIsolation(context.Background(), db.New(store), agentID, "runtime")
	require.NoError(t, err)
	require.Equal(t, SessionIsolationReported, status)
	require.Equal(t, [][]any{{[]uuid.UUID{agentID}, "session_isolation.v1"}}, store.queries)

	store = &isolationCounts{}
	status, err = AgentSessionIsolation(context.Background(), db.New(store), agentID, "direct_http")
	require.NoError(t, err)
	require.Equal(t, SessionIsolationNotApplicable, status)
	require.Empty(t, store.queries)

	store = &isolationCounts{failure: errors.New("database is away")}
	status, err = AgentSessionIsolation(context.Background(), db.New(store), agentID, "runtime")
	require.Error(t, err)
	require.Equal(t, SessionIsolationUnknown, status)
}

func TestSeveralAgentsAreReadTogether(t *testing.T) {
	isolated, silent, direct, deleted := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	agentIDs := []uuid.UUID{isolated, silent, isolated, deleted, direct}
	store := &isolationCounts{rows: []db.ListAgentSessionFeatureCountsRow{
		{AgentID: direct, ConnectionMode: "mcp_server"},
		{AgentID: silent, ConnectionMode: "runtime", ActiveSessions: 2, ReportingSessions: 1},
		{AgentID: isolated, ConnectionMode: "runtime", ActiveSessions: 1, ReportingSessions: 1},
	}}
	statuses, err := SessionIsolationOfAgents(context.Background(), db.New(store), agentIDs)
	require.NoError(t, err)
	require.Equal(t, []string{
		SessionIsolationReported, SessionIsolationNotReported, SessionIsolationReported,
		SessionIsolationUnknown, SessionIsolationNotApplicable,
	}, statuses)
	require.Equal(t, [][]any{{agentIDs, "session_isolation.v1"}}, store.queries)

	store = &isolationCounts{failure: errors.New("database is away")}
	statuses, err = SessionIsolationOfAgents(context.Background(), db.New(store), agentIDs[:2])
	require.Error(t, err)
	require.Equal(t, []string{SessionIsolationUnknown, SessionIsolationUnknown}, statuses)

	store = &isolationCounts{}
	statuses, err = SessionIsolationOfAgents(context.Background(), db.New(store), nil)
	require.NoError(t, err)
	require.Empty(t, statuses)
	require.Empty(t, store.queries)
}

func TestARegisteredNodeCannotChangeItsReportedIsolation(t *testing.T) {
	isolated := append(RuntimeRequiredFeatures(), RuntimeSessionIsolationFeature)
	for _, test := range []struct {
		name       string
		registered []string
		reported   []string
		accepted   bool
	}{
		{"stays isolated", isolated, isolated, true},
		{"stays unisolated", RuntimeRequiredFeatures(), RuntimeRequiredFeatures(), true},
		{"turns isolation off", isolated, RuntimeRequiredFeatures(), false},
		{"claims isolation later", RuntimeRequiredFeatures(), isolated, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			device := RuntimeDeviceIdentity{
				NodeID: uuid.New(), CertificateSerial: "serial", PublicKeyThumbprintSHA256: "thumbprint",
			}
			node := db.RuntimeNode{
				NodeID: device.NodeID, Status: "active",
				DeviceCertificateSerial: device.CertificateSerial, DevicePublicKeyThumbprint: device.PublicKeyThumbprintSHA256,
				NodeVersion: "openlinker-agent-node/test", ProtocolVersion: RuntimeProtocolVersion,
				RuntimeContractID: RuntimeContractID, RuntimeContractDigest: RuntimeContractDigest,
				Features: test.registered,
			}
			request := RuntimeSessionRequest{
				NodeVersion: node.NodeVersion, ProtocolVersion: node.ProtocolVersion,
				RuntimeContractID: node.RuntimeContractID, RuntimeContractDigest: node.RuntimeContractDigest,
				Features: test.reported,
			}
			for _, validate := range []func(db.RuntimeNode, RuntimeDeviceIdentity, RuntimeSessionRequest) error{
				validateRuntimeNodeForSession, validateRuntimeNodeForNegotiation,
			} {
				err := validate(node, device, request)
				if test.accepted {
					require.NoError(t, err)
					continue
				}
				var refused *RuntimeSessionError
				require.ErrorAs(t, err, &refused)
				require.Equal(t, RuntimeSessionErrorContractMismatch, refused.Code)
			}
		})
	}
}

type isolationCounts struct {
	db.DBTX
	rows    []db.ListAgentSessionFeatureCountsRow
	failure error
	queries [][]any
}

func (s *isolationCounts) Query(_ context.Context, _ string, arguments ...any) (pgx.Rows, error) {
	s.queries = append(s.queries, arguments)
	if s.failure != nil {
		return nil, s.failure
	}
	return &isolationRows{rows: s.rows}, nil
}

type isolationRows struct {
	pgx.Rows
	rows []db.ListAgentSessionFeatureCountsRow
	read int
}

func (r *isolationRows) Next() bool {
	r.read++
	return r.read <= len(r.rows)
}

func (r *isolationRows) Scan(targets ...any) error {
	row := r.rows[r.read-1]
	*targets[0].(*uuid.UUID), *targets[1].(*string) = row.AgentID, row.ConnectionMode
	*targets[2].(*int32), *targets[3].(*int32) = row.ActiveSessions, row.ReportingSessions
	return nil
}

func (*isolationRows) Close() {}

func (*isolationRows) Err() error { return nil }
