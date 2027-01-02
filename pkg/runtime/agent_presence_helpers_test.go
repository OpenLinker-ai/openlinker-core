package runtime_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/coreapi"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

const presenceJWTSecret = "synthetic-agent-presence-jwt-secret-32b"

type presenceHarness struct {
	t    *testing.T
	pool *pgxpool.Pool
	echo *echo.Echo
	cfg  *config.Config
}

func newPresenceHarness(t *testing.T, pool *pgxpool.Pool, enabled bool) *presenceHarness {
	t.Helper()
	t.Setenv("DATABASE_URL", os.Getenv("TEST_DATABASE_URL"))
	t.Setenv("JWT_SECRET", presenceJWTSecret)
	t.Setenv("AVAILABILITY_MONITOR_ENABLED", "false")
	t.Setenv("WORKFLOW_RUN_WORKER_ENABLED", "false")
	t.Setenv("REGISTRY_PROXY_RUN_WORKER_ENABLED", "false")
	t.Setenv("ALLOW_LOCAL_HTTP_ENDPOINTS", "true")
	t.Setenv("AGENT_PRESENCE_ENABLED", strconv.FormatBool(enabled))
	cfg, err := config.Load()
	require.NoError(t, err)
	cfg.FrontendURL = "https://platform.example.test"
	e := echo.New()
	e.HTTPErrorHandler = func(err error, c echo.Context) { _ = httpx.SendError(c, err) }
	workers, stop := context.WithCancel(context.Background())
	stop()
	coreapi.Register(workers, e, pool, cfg, coreapi.Options{})
	return &presenceHarness{t: t, pool: pool, echo: e, cfg: cfg}
}

func presenceJWT(t *testing.T, userID uuid.UUID) string {
	t.Helper()
	token, err := auth.GenerateToken(userID.String(), presenceJWTSecret, time.Hour)
	require.NoError(t, err)
	return token
}

type presenceCall struct {
	method  string
	path    string
	token   string
	body    any
	headers map[string]string
}

func (h *presenceHarness) do(call presenceCall) *httptest.ResponseRecorder {
	h.t.Helper()
	var reader *bytes.Reader
	switch body := call.body.(type) {
	case nil:
		reader = bytes.NewReader(nil)
	case string:
		reader = bytes.NewReader([]byte(body))
	default:
		raw, err := json.Marshal(body)
		require.NoError(h.t, err)
		reader = bytes.NewReader(raw)
	}
	req := httptest.NewRequest(call.method, call.path, reader)
	if call.body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if call.token != "" {
		req.Header.Set("Authorization", "Bearer "+call.token)
	}
	for key, value := range call.headers {
		req.Header.Set(key, value)
	}
	rec := httptest.NewRecorder()
	h.echo.ServeHTTP(rec, req)
	return rec
}

func (h *presenceHarness) get(path string, userID uuid.UUID) *httptest.ResponseRecorder {
	h.t.Helper()
	token := ""
	if userID != uuid.Nil {
		token = presenceJWT(h.t, userID)
	}
	return h.do(presenceCall{method: http.MethodGet, path: path, token: token})
}

func (h *presenceHarness) getJSON(path string, userID uuid.UUID) map[string]any {
	h.t.Helper()
	rec := h.get(path, userID)
	require.Equal(h.t, http.StatusOK, rec.Code, "%s: %s", path, rec.Body.String())
	return decodePresenceObject(h.t, rec.Body.Bytes())
}

func (h *presenceHarness) startRun(userID, agentID uuid.UUID, key string) *httptest.ResponseRecorder {
	h.t.Helper()
	return h.do(presenceCall{
		method:  http.MethodPost,
		path:    "/api/v1/runs",
		token:   presenceJWT(h.t, userID),
		body:    map[string]any{"agent_id": agentID.String(), "input": map[string]any{"text": "synthetic waiting input"}},
		headers: map[string]string{"Idempotency-Key": key},
	})
}

func (h *presenceHarness) startRunID(userID, agentID uuid.UUID, key string) uuid.UUID {
	h.t.Helper()
	rec := h.startRun(userID, agentID, key)
	require.Contains(h.t, []int{http.StatusCreated, http.StatusAccepted, http.StatusOK}, rec.Code, rec.Body.String())
	body := decodePresenceObject(h.t, rec.Body.Bytes())
	runID, err := uuid.Parse(body["run_id"].(string))
	require.NoError(h.t, err)
	return runID
}

func (h *presenceHarness) setOfflineWait(ownerID, agentID uuid.UUID, seconds int) *httptest.ResponseRecorder {
	h.t.Helper()
	return h.do(presenceCall{
		method: http.MethodPut,
		path:   "/api/v1/creator/agents/" + agentID.String() + "/owner-settings",
		token:  presenceJWT(h.t, ownerID),
		body:   map[string]any{"offline_wait_seconds": seconds},
	})
}

func decodePresenceObject(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var body map[string]any
	require.NoError(t, json.Unmarshal(raw, &body), string(raw))
	return body
}

type presenceAgent struct {
	id        uuid.UUID
	creatorID uuid.UUID
	slug      string
}

func insertPresenceAgent(t *testing.T, pool *pgxpool.Pool, creatorID uuid.UUID, visibility string) presenceAgent {
	t.Helper()
	agentID := insertAgent(t, pool, creatorID, "https://example.test/presence", 0, "approved")
	var slug string
	require.NoError(t, pool.QueryRow(context.Background(), `
UPDATE agents
SET connection_mode = 'runtime', endpoint_url = 'openlinker-runtime://' || id::text, visibility = $2
WHERE id = $1
RETURNING slug`, agentID, visibility).Scan(&slug))
	return presenceAgent{id: agentID, creatorID: creatorID, slug: slug}
}

type presenceSessionSpec struct {
	extraFeatures   []string
	sessionCapacity int
	sessionInflight int
	nodeCapacity    int
	nodeInflight    int
	sessionDraining bool
	nodeDraining    bool
	credentialTTL   time.Duration
}

type presenceSession struct {
	sessionID    uuid.UUID
	nodeID       uuid.UUID
	credentialID uuid.UUID
}

func insertPresenceSession(t *testing.T, pool *pgxpool.Pool, agent presenceAgent, spec presenceSessionSpec) presenceSession {
	t.Helper()
	ctx := context.Background()
	fixture := presenceSession{sessionID: uuid.New(), nodeID: uuid.New(), credentialID: uuid.New()}
	coreInstanceID := uuid.New()
	serial := hex.EncodeToString(fixture.nodeID[:])
	thumbprintDigest := sha256.Sum256(fixture.nodeID[:])
	thumbprint := hex.EncodeToString(thumbprintDigest[:])
	prefix := "ol_agent_" + hex.EncodeToString(fixture.credentialID[:6])
	features := append(runtime.RuntimeRequiredFeatures(), spec.extraFeatures...)
	sort.Strings(features)
	nodeStatus := "active"
	var nodeDrainingAt any
	if spec.nodeDraining {
		nodeStatus = "draining"
		nodeDrainingAt = time.Now().UTC()
	}
	sessionStatus := "active"
	sessionCapacity := spec.sessionCapacity
	var drainRequestedAt, drainDeadlineAt, drainReason, resumeCapacity any
	if spec.sessionDraining {
		sessionStatus = "draining"
		resumeCapacity = spec.sessionCapacity
		sessionCapacity = 0
		drainRequestedAt = time.Now().UTC()
		drainDeadlineAt = time.Now().UTC().Add(10 * time.Minute)
		drainReason = "synthetic_drain"
	}
	var credentialTTLMillis any
	if spec.credentialTTL > 0 {
		credentialTTLMillis = spec.credentialTTL.Milliseconds()
	}
	require.NoError(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
INSERT INTO agent_tokens (
    id, agent_id, creator_user_id, name, prefix, token_hash, scopes, status, redeemed_at, expires_at
) VALUES ($1, $2, $3, 'Presence fixture', $4, $5,
          ARRAY['agent:call', 'agent:pull']::text[], 'active_runtime', clock_timestamp(),
          clock_timestamp() + ($6::bigint * INTERVAL '1 millisecond'))`,
			fixture.credentialID, agent.id, agent.creatorID, prefix, "hash-"+fixture.credentialID.String(), credentialTTLMillis); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
INSERT INTO runtime_nodes (
    node_id, display_name, device_certificate_serial, device_public_key_thumbprint,
    node_version, protocol_version, runtime_contract_id, runtime_contract_digest,
    features, capacity, inflight, status, draining_at, last_seen_at
) VALUES ($1, 'Presence fixture', $2, $3, 'presence-v2', 2, $4, $5,
          $6, $7, $8, $9, $10, clock_timestamp())`,
			fixture.nodeID, serial, thumbprint, runtime.RuntimeContractID, runtime.RuntimeContractDigest,
			features, spec.nodeCapacity, spec.nodeInflight, nodeStatus, nodeDrainingAt); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
INSERT INTO runtime_sessions (
    runtime_session_id, node_id, agent_id, credential_id, worker_id, session_epoch,
    device_certificate_serial, node_version, protocol_version, runtime_contract_id,
    runtime_contract_digest, features, capacity, inflight, status,
    attached_core_instance_id, heartbeat_at, drain_requested_at, drain_deadline_at,
    drain_reason_code, resume_capacity
) VALUES ($1, $2, $3, $4, $5, 1, $6, 'presence-v2', 2, $7, $8, $9, $10, $11, $12,
          $13, clock_timestamp(), $14, $15, $16, $17)`,
			fixture.sessionID, fixture.nodeID, agent.id, fixture.credentialID,
			"presence-worker-"+fixture.sessionID.String()[:8], serial,
			runtime.RuntimeContractID, runtime.RuntimeContractDigest, features,
			sessionCapacity, spec.sessionInflight, sessionStatus, coreInstanceID,
			drainRequestedAt, drainDeadlineAt, drainReason, resumeCapacity); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `
INSERT INTO runtime_session_attachments (
    id, runtime_session_id, core_instance_id, attachment_kind, transport, transport_reason
) VALUES ($1, $2, $3, 'connected', 'websocket', 'explicit')`,
			uuid.New(), fixture.sessionID, coreInstanceID)
		return err
	}))
	return fixture
}

func freePresenceSession() presenceSessionSpec {
	return presenceSessionSpec{sessionCapacity: 2, sessionInflight: 1, nodeCapacity: 4, nodeInflight: 1}
}

func fullPresenceSession() presenceSessionSpec {
	return presenceSessionSpec{sessionCapacity: 1, sessionInflight: 1, nodeCapacity: 4, nodeInflight: 1}
}

func nodeFullPresenceSession() presenceSessionSpec {
	return presenceSessionSpec{sessionCapacity: 2, sessionInflight: 1, nodeCapacity: 1, nodeInflight: 1}
}

func drainingPresenceSession() presenceSessionSpec {
	return presenceSessionSpec{sessionCapacity: 2, sessionInflight: 1, nodeCapacity: 4, nodeInflight: 1, sessionDraining: true}
}

func nodeDrainingPresenceSession() presenceSessionSpec {
	return presenceSessionSpec{sessionCapacity: 2, sessionInflight: 0, nodeCapacity: 4, nodeInflight: 0, sessionDraining: true, nodeDraining: true}
}

func disconnectPresenceSession(t *testing.T, pool *pgxpool.Pool, session presenceSession) {
	t.Helper()
	ctx := context.Background()
	require.NoError(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
UPDATE runtime_session_attachments
SET detached_at = clock_timestamp(), disconnect_reason = 'test_shutdown'
WHERE runtime_session_id = $1 AND detached_at IS NULL`, session.sessionID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `
UPDATE runtime_sessions
SET status = 'offline', attached_core_instance_id = NULL, disconnected_at = clock_timestamp()
WHERE runtime_session_id = $1`, session.sessionID)
		return err
	}))
}

type presenceRunFacts struct {
	dispatchWindow time.Duration
	runWindow      time.Duration
	eventType      string
	eventPayload   map[string]any
}

func readPresenceRunFacts(t *testing.T, pool *pgxpool.Pool, runID uuid.UUID) presenceRunFacts {
	t.Helper()
	ctx := context.Background()
	var facts presenceRunFacts
	var dispatchSeconds, runSeconds float64
	require.NoError(t, pool.QueryRow(ctx, `
SELECT EXTRACT(EPOCH FROM dispatch_deadline_at - started_at)::float8,
       EXTRACT(EPOCH FROM run_deadline_at - started_at)::float8
FROM runs WHERE id = $1`, runID).Scan(&dispatchSeconds, &runSeconds))
	facts.dispatchWindow = time.Duration(dispatchSeconds * float64(time.Second))
	facts.runWindow = time.Duration(runSeconds * float64(time.Second))
	var payload []byte
	require.NoError(t, pool.QueryRow(ctx, `
SELECT event_type, payload
FROM run_events
WHERE run_id = $1 AND event_type LIKE 'run.dispatch.%'
ORDER BY sequence ASC
LIMIT 1`, runID).Scan(&facts.eventType, &payload))
	facts.eventPayload = decodePresenceObject(t, payload)
	return facts
}

func requirePresenceWindow(t *testing.T, facts presenceRunFacts, dispatch, run time.Duration) {
	t.Helper()
	require.InDelta(t, dispatch.Seconds(), facts.dispatchWindow.Seconds(), 5, "dispatch window")
	require.InDelta(t, run.Seconds(), facts.runWindow.Seconds(), 5, "run window")
	require.Greater(t, facts.runWindow, facts.dispatchWindow, "run deadline must be later than dispatch deadline")
}

func sortedPresenceKeys(values map[string]any) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

type presenceNotification struct {
	id            uuid.UUID
	userID        uuid.UUID
	kind          string
	resourceID    uuid.UUID
	count         int
	read          bool
	sourceAlertID *uuid.UUID
	payload       string
	lastOccurred  time.Time
	createdAt     time.Time
}

func listPresenceNotifications(t *testing.T, pool *pgxpool.Pool, userID uuid.UUID) []presenceNotification {
	t.Helper()
	rows, err := pool.Query(context.Background(), `
SELECT id, user_id, kind, resource_id, occurrence_count, read_at IS NOT NULL,
       source_alert_id, payload::text, last_occurred_at, created_at
FROM notifications
WHERE user_id = $1
ORDER BY created_at ASC, id ASC`, userID)
	require.NoError(t, err)
	defer rows.Close()
	var out []presenceNotification
	for rows.Next() {
		var item presenceNotification
		require.NoError(t, rows.Scan(&item.id, &item.userID, &item.kind, &item.resourceID, &item.count,
			&item.read, &item.sourceAlertID, &item.payload, &item.lastOccurred, &item.createdAt))
		out = append(out, item)
	}
	require.NoError(t, rows.Err())
	return out
}

func countPresenceRuns(t *testing.T, pool *pgxpool.Pool, userID uuid.UUID) int {
	t.Helper()
	var count int
	require.NoError(t, pool.QueryRow(context.Background(), `SELECT count(*) FROM runs WHERE user_id = $1`, userID).Scan(&count))
	return count
}

type presenceQueryCounter struct {
	count atomic.Int64
}

func (c *presenceQueryCounter) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	statement := strings.ToLower(strings.TrimSpace(data.SQL))
	if statement != "begin" && statement != "commit" && statement != "rollback" && !strings.HasPrefix(statement, "set ") {
		c.count.Add(1)
	}
	return ctx
}

func (c *presenceQueryCounter) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func newCountingPresencePool(t *testing.T) (*pgxpool.Pool, *presenceQueryCounter) {
	t.Helper()
	counter := &presenceQueryCounter{}
	poolConfig, err := pgxpool.ParseConfig(os.Getenv("TEST_DATABASE_URL"))
	require.NoError(t, err)
	poolConfig.ConnConfig.Tracer = counter
	pool, err := pgxpool.NewWithConfig(context.Background(), poolConfig)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool, counter
}
