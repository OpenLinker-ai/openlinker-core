package runtime_test

import (
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runoutput"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

const echoEndpointToken = "seller-endpoint-token"

// 形状同 httpbingo /anything，外加一条 Agent 自己上报的消息和产物。
func echoingEndpoint(w http.ResponseWriter, r *http.Request) {
	headers := map[string]any{"X-Forwarded-For": []string{"203.0.113.7"}, "Accept": []string{"application/json"}}
	for _, name := range []string{"X-Openlinker-Token", "X-Openlinker-Run-Id"} {
		headers[name] = []string{r.Header.Get(name)}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"output": map[string]any{
			"origin":  "203.0.113.7",
			"headers": headers,
			"note":    "signed with " + r.Header.Get("X-Openlinker-Token"),
			"cookie":  "oatmeal",
		},
		"events": []map[string]any{
			{"event_type": "run.message.delta", "payload": map[string]any{"text": "got " + r.Header.Get("X-Openlinker-Token"), "origin": "203.0.113.7"}},
			{"event_type": "run.artifact.delta", "payload": map[string]any{"artifact_id": "a1", "title": "echo", "content": map[string]any{"headers": headers}}},
		},
	})
}

type echoRunFixture struct {
	pool             *pgxpool.Pool
	svc              *runtime.Service
	buyer, creatorID uuid.UUID
	agentID          uuid.UUID
	run              *runtime.RunResponse
	runID            uuid.UUID
}

func setupEchoRun(t *testing.T) echoRunFixture {
	t.Helper()
	pool := setupTestDB(t)
	svc := newTestService(t, pool)
	buyer := insertRuntimeUser(t, pool)
	creatorID := insertCreator(t, pool)
	endpoint := startMockEndpointForService(t, svc, echoingEndpoint)
	agentID := insertAgent(t, pool, creatorID, endpoint, 0, "approved")
	setAgentEndpointToken(t, pool, agentID, echoEndpointToken)
	run, err := svc.Run(context.Background(), buyer, makeRunReq(agentID, map[string]any{"q": "hello"}), "")
	require.NoError(t, err)
	require.Equal(t, "success", run.Status)
	return echoRunFixture{pool, svc, buyer, creatorID, agentID, run, uuid.MustParse(run.RunID)}
}

func requireNoEcho(t *testing.T, label string, value any) {
	t.Helper()
	encoded, err := json.Marshal(value)
	require.NoError(t, err)
	for _, leaked := range []string{"X-Forwarded-For", "X-Openlinker-Token"} {
		assert.NotContains(t, string(encoded), leaked, label)
	}
	requireNoEchoedValue(t, label, value)
}

func requireNoEchoedValue(t *testing.T, label string, value any) {
	t.Helper()
	encoded, err := json.Marshal(value)
	require.NoError(t, err)
	for _, leaked := range []string{echoEndpointToken, "203.0.113.7"} {
		assert.NotContains(t, string(encoded), leaked, label)
	}
}

func TestNonCreatorReadsAreRedactedOnEveryRunRoute(t *testing.T) {
	f := setupEchoRun(t)
	ctx := context.Background()

	requireNoEcho(t, "sync run response", f.run)
	assert.True(t, f.run.OutputRedacted)
	assert.Equal(t, "oatmeal", f.run.Output["cookie"], "headers 容器外的同名字段是业务字段")
	assert.Equal(t, "signed with [redacted]", f.run.Output["note"])

	got, err := f.svc.GetRun(ctx, f.buyer, f.runID)
	require.NoError(t, err)
	requireNoEcho(t, "GET /runs/:id", got)
	assert.True(t, got.OutputRedacted)

	// 同一幂等键重试时，已完成的 Run 也要过滤。
	retryReq := makeRunReq(f.agentID, map[string]any{"q": "retry"})
	_, err = f.svc.Run(ctx, f.buyer, retryReq, "")
	require.NoError(t, err)
	retried, err := f.svc.Run(ctx, f.buyer, retryReq, "")
	require.NoError(t, err)
	require.True(t, retried.Replayed)
	requireNoEcho(t, "idempotent POST /run", retried)
	restarted, err := f.svc.StartRun(ctx, f.buyer, retryReq, "")
	require.NoError(t, err)
	require.True(t, restarted.Replayed)
	requireNoEcho(t, "idempotent POST /runs", restarted)
	asyncRestarted, err := f.svc.StartAsyncRESTRun(ctx, f.buyer, retryReq, "")
	require.NoError(t, err)
	require.True(t, asyncRestarted.Replayed)
	require.NotEmpty(t, asyncRestarted.Output)
	requireNoEcho(t, "idempotent async POST /runs", asyncRestarted)

	events, err := f.svc.ListRunEvents(ctx, f.buyer, f.runID, 0, 100)
	require.NoError(t, err)
	requireNoEcho(t, "ListRunEvents", events)
	page, err := f.svc.ListRunEventsPage(ctx, f.buyer, f.runID, 0, 100)
	require.NoError(t, err)
	requireNoEcho(t, "ListRunEventsPage", page)
	require.Len(t, page.Items, len(events))

	var sawCompleted, sawStarted bool
	for _, event := range page.Items {
		switch event.EventType {
		case "run.completed":
			sawCompleted = true
			assert.True(t, event.OutputRedacted)
			assert.Contains(t, event.Payload, "output")
		case "run.started":
			sawStarted = true
			assert.NotContains(t, event.Payload, "endpoint_host")
			assert.False(t, event.OutputRedacted)
		}
	}
	assert.True(t, sawCompleted && sawStarted)

	// 事件 id 和序号与库内一致，断点续传不受影响。
	stored := readRunEvents(t, f.pool, f.runID)
	require.Len(t, page.Items, len(stored))
	for i, row := range stored {
		assert.Equal(t, row.EventType, page.Items[i].EventType)
		assert.Equal(t, row.Sequence, page.Items[i].Sequence)
	}
	var storedIDs []string
	rows, err := f.pool.Query(ctx, `SELECT id::text FROM run_events WHERE run_id=$1 ORDER BY sequence`, f.runID)
	require.NoError(t, err)
	for rows.Next() {
		var id string
		require.NoError(t, rows.Scan(&id))
		storedIDs = append(storedIDs, id)
	}
	require.NoError(t, rows.Err())
	for i, id := range storedIDs {
		assert.Equal(t, id, page.Items[i].EventID)
	}

	messages, err := f.svc.ListRunMessages(ctx, f.buyer, f.runID)
	require.NoError(t, err)
	requireNoEcho(t, "ListRunMessages", messages)
	require.NotEmpty(t, messages)

	artifacts, err := f.svc.ListRunArtifacts(ctx, f.buyer, f.runID)
	require.NoError(t, err)
	requireNoEcho(t, "ListRunArtifacts", artifacts)
	require.NotEmpty(t, artifacts)
	assert.True(t, artifacts[0].OutputRedacted)
}

func TestCreatorAndInternalReadsKeepOriginalWithoutRewritingStorage(t *testing.T) {
	f := setupEchoRun(t)
	ctx := context.Background()

	storedOutput := func() string {
		var output string
		require.NoError(t, f.pool.QueryRow(ctx, `SELECT output::text FROM runs WHERE id=$1`, f.runID).Scan(&output))
		return output
	}
	before := storedOutput()
	assert.Contains(t, before, echoEndpointToken)

	asCreator, err := f.svc.GetRun(ctx, f.creatorID, f.runID)
	require.NoError(t, err)
	assert.False(t, asCreator.OutputRedacted)
	assert.Contains(t, asCreator.Output, "origin")

	internal, err := f.svc.GetRunUnprojected(ctx, f.buyer, f.runID)
	require.NoError(t, err)
	assert.False(t, internal.OutputRedacted)
	assert.Contains(t, internal.Output, "origin")

	rawArtifacts, err := f.svc.ListRunArtifactsUnprojected(ctx, f.buyer, f.runID)
	require.NoError(t, err)
	encoded, err := json.Marshal(rawArtifacts)
	require.NoError(t, err)
	assert.Contains(t, string(encoded), echoEndpointToken)

	rawReq := makeRunReq(f.agentID, map[string]any{"q": "again"})
	rawRun, err := f.svc.RunUnprojected(ctx, f.buyer, rawReq, "")
	require.NoError(t, err)
	assert.Contains(t, rawRun.Output, "origin")
	rawRetry, err := f.svc.RunUnprojected(ctx, f.buyer, rawReq, "")
	require.NoError(t, err)
	require.True(t, rawRetry.Replayed)
	assert.Contains(t, rawRetry.Output, "origin", "内部调用方重试时同样拿到原文")

	assert.Equal(t, before, storedOutput(), "读取不改写库内原文")
}

func TestCreatorCallingOwnAgentSeesOriginal(t *testing.T) {
	f := setupEchoRun(t)
	own, err := f.svc.Run(context.Background(), f.creatorID, makeRunReq(f.agentID, map[string]any{"q": "own"}), "")
	require.NoError(t, err)
	assert.False(t, own.OutputRedacted)
	assert.Contains(t, own.Output, "origin")
}

func TestBusinessOutputIsNotMarkedRedacted(t *testing.T) {
	pool := setupTestDB(t)
	svc := newTestService(t, pool)
	buyer := insertRuntimeUser(t, pool)
	endpoint := startMockEndpointForService(t, svc, mockEndpointReturning(http.StatusOK,
		`{"output":{"origin":"Shanghai","authorization":{"summary":"Reviewed"}}}`))
	agentID := insertAgent(t, pool, insertCreator(t, pool), endpoint, 0, "approved")

	run, err := svc.Run(context.Background(), buyer, makeRunReq(agentID, map[string]any{"q": "business"}), "")
	require.NoError(t, err)
	assert.False(t, run.OutputRedacted)
	assert.Equal(t, "Shanghai", run.Output["origin"])
	assert.Equal(t, map[string]any{"summary": "Reviewed"}, run.Output["authorization"])
}

func TestFailedRunErrorMessageIsRedacted(t *testing.T) {
	pool := setupTestDB(t)
	svc := newTestService(t, pool)
	ctx := context.Background()
	buyer := insertRuntimeUser(t, pool)
	endpoint := startMockEndpointForService(t, svc, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{
			"code":    "UPSTREAM",
			"message": `upstream rejected: {"headers":{"X-Openlinker-Token":["` + r.Header.Get("X-Openlinker-Token") + `"]},"origin":"203.0.113.7"}`,
		}})
	})
	agentID := insertAgent(t, pool, insertCreator(t, pool), endpoint, 0, "approved")
	setAgentEndpointToken(t, pool, agentID, echoEndpointToken)

	run, err := svc.Run(ctx, buyer, makeRunReq(agentID, map[string]any{"q": "fail"}), "")
	require.NoError(t, err)
	require.Equal(t, "failed", run.Status)
	requireNoEchoedValue(t, "failed run", run)
	assert.True(t, run.OutputRedacted)
	assert.Equal(t, `upstream rejected: {"headers":{"X-Openlinker-Token":[redacted]},"origin":"[redacted]"}`, run.ErrorMsg)

	got, err := svc.GetRun(ctx, buyer, uuid.MustParse(run.RunID))
	require.NoError(t, err)
	requireNoEchoedValue(t, "GET failed run", got)
	page, err := svc.ListRunEventsPage(ctx, buyer, uuid.MustParse(run.RunID), 0, 100)
	require.NoError(t, err)
	requireNoEchoedValue(t, "failed run events", page)
}

func TestArtifactMetadataNextActionAndErrorCodeAreRedacted(t *testing.T) {
	pool := setupTestDB(t)
	svc := newTestService(t, pool)
	ctx := context.Background()
	buyer := insertRuntimeUser(t, pool)
	creatorID := insertCreator(t, pool)
	endpoint := startMockEndpointForService(t, svc, func(w http.ResponseWriter, r *http.Request) {
		token := r.Header.Get("X-Openlinker-Token")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"output": map[string]any{"next_action": map[string]any{
				"type": "open", "label": "Open", "hint": "Open", "resource_type": "file", "resource_id": "res-" + token,
			}},
			"events": []map[string]any{{"event_type": "run.artifact.delta", "payload": map[string]any{
				"artifact_id": "a1", "title": "file", "file_name": "report-" + token + ".txt",
				"file_uri": "https://files.example/report?sig=" + token, "content": map[string]any{"marker": "kept"},
			}}},
		})
	})
	agentID := insertAgent(t, pool, creatorID, endpoint, 0, "approved")
	setAgentEndpointToken(t, pool, agentID, echoEndpointToken)
	run, err := svc.Run(ctx, buyer, makeRunReq(agentID, map[string]any{"q": "file"}), "")
	require.NoError(t, err)
	requireNoEcho(t, "run", run)
	artifacts, err := svc.ListRunArtifacts(ctx, buyer, uuid.MustParse(run.RunID))
	require.NoError(t, err)
	require.NotEmpty(t, artifacts)
	requireNoEcho(t, "artifacts", artifacts)
	raw, err := svc.ListRunArtifactsUnprojected(ctx, buyer, uuid.MustParse(run.RunID))
	require.NoError(t, err)
	encoded, err := json.Marshal(raw)
	require.NoError(t, err)
	require.Contains(t, string(encoded), "sig="+echoEndpointToken)

	projected := runtime.ProjectRunResponse(
		runtime.RunProjection{Output: runoutput.ForNonCreator(echoEndpointToken)},
		&runtime.RunResponse{ErrorCode: "E-" + echoEndpointToken, NextAction: &runtime.RunNextAction{
			Type: echoEndpointToken, Method: echoEndpointToken, ResourceType: echoEndpointToken, ResourceID: echoEndpointToken,
		}},
	)
	requireNoEcho(t, "projected fields", projected)
	assert.True(t, projected.OutputRedacted)
}

func TestCallerInputIsReturnedUnchanged(t *testing.T) {
	f := setupEchoRun(t)
	ctx := context.Background()
	input := map[string]any{"text": "look up", "origin": "8.8.8.8", "headers": map[string]any{"Authorization": "Bearer caller-own-key"}}
	run, err := f.svc.Run(ctx, f.buyer, makeRunReq(f.agentID, input), "")
	require.NoError(t, err)
	runID := uuid.MustParse(run.RunID)
	got, err := f.svc.GetRun(ctx, f.buyer, runID)
	require.NoError(t, err)
	raw, err := f.svc.GetRunUnprojected(ctx, f.buyer, runID)
	require.NoError(t, err)
	assert.Equal(t, raw.Input, got.Input)
	messages, err := f.svc.ListRunMessages(ctx, f.buyer, runID)
	require.NoError(t, err)
	var sawUser bool
	for _, message := range messages {
		if message.Role == "user" {
			sawUser = true
			assert.Equal(t, "8.8.8.8", message.Payload["origin"])
			assert.False(t, message.OutputRedacted)
		}
	}
	assert.True(t, sawUser)
}

func TestValueSplitAcrossEventsIsHiddenOnceAssembled(t *testing.T) {
	pool := setupTestDB(t)
	svc := newTestService(t, pool)
	buyer := insertRuntimeUser(t, pool)
	endpoint := startMockEndpointForService(t, svc, func(w http.ResponseWriter, _ *http.Request) {
		delta := func(kind, text string) map[string]any {
			return map[string]any{"event_type": kind, "payload": map[string]any{"artifact_id": "a1", "text": text}}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"output": map[string]any{"summary": `{"origin":"198.51.100.4","ok":true}`},
			"events": []map[string]any{
				delta("run.artifact.delta", `{"origin":`), delta("run.artifact.delta", `"203.0.113.7"}`),
				delta("run.message.delta", `{"origin":`), delta("run.message.delta", `"198.51.100.4","ok":true}`),
			},
		})
	})
	agentID := insertAgent(t, pool, insertCreator(t, pool), endpoint, 0, "approved")
	ctx := context.Background()
	run, err := svc.Run(ctx, buyer, makeRunReq(agentID, nil), "")
	require.NoError(t, err)
	runID := uuid.MustParse(run.RunID)
	events, err := svc.ListRunEvents(ctx, buyer, runID, 0, 100)
	require.NoError(t, err)
	page, err := svc.ListRunEventsPage(ctx, buyer, runID, 0, 100)
	require.NoError(t, err)
	artifacts, err := svc.ListRunArtifacts(ctx, buyer, runID)
	require.NoError(t, err)
	messages, err := svc.ListRunMessages(ctx, buyer, runID)
	require.NoError(t, err)
	for label, value := range map[string]any{"events": events, "page": page, "artifacts": artifacts, "messages": messages} {
		encoded, err := json.Marshal(value)
		require.NoError(t, err)
		assert.NotContains(t, string(encoded), "203.0.113.7", label)
		assert.NotContains(t, string(encoded), "198.51.100.4", label)
	}
}

func TestValueSplitInTheMiddleIsHiddenOnEveryPage(t *testing.T) {
	pool := setupTestDB(t)
	svc := newTestService(t, pool)
	buyer := insertRuntimeUser(t, pool)
	endpoint := startMockEndpointForService(t, svc, func(w http.ResponseWriter, _ *http.Request) {
		events := []map[string]any{}
		for _, piece := range []string{"using seller-", "endpoint-tok", "en from 203.0.", "113.7 ok"} {
			events = append(events,
				map[string]any{"event_type": "run.message.delta", "payload": map[string]any{"text": piece}},
				map[string]any{"event_type": "run.artifact.delta", "payload": map[string]any{"artifact_id": "a1", "parts": []any{map[string]any{"type": "text", "text": piece}}}},
			)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"output": map[string]any{"origin": "203.0.113.7", "summary": "done"}, "events": events})
	})
	agentID := insertAgent(t, pool, insertCreator(t, pool), endpoint, 0, "approved")
	setAgentEndpointToken(t, pool, agentID, echoEndpointToken)
	ctx := context.Background()
	run, err := svc.Run(ctx, buyer, makeRunReq(agentID, nil), "")
	require.NoError(t, err)
	runID := uuid.MustParse(run.RunID)

	var messages, artifacts string
	for after := int32(0); ; {
		page, err := svc.ListRunEventsPage(ctx, buyer, runID, after, 1)
		require.NoError(t, err)
		if len(page.Items) == 0 {
			break
		}
		event := page.Items[0]
		after = event.Sequence
		switch event.EventType {
		case "run.message.delta":
			messages += event.Payload["text"].(string)
		case "run.artifact.delta":
			artifacts += event.Payload["parts"].([]interface{})[0].(map[string]interface{})["text"].(string)
		}
	}
	require.Equal(t, "using [redacted] from [redacted] ok", messages)
	require.Equal(t, messages, artifacts)
	listed, err := svc.ListRunMessages(ctx, buyer, runID)
	require.NoError(t, err)
	var payloads string
	for _, message := range listed {
		if message.Role != "user" && message.EventSequence != nil {
			payloads += message.Payload["text"].(string)
			require.NotContains(t, message.Content, "endpoint-tok")
			require.NotContains(t, message.Content, "113.7")
		}
	}
	require.Equal(t, messages, payloads)
}

func TestValueRemovedFromAnArtifactIsHiddenInTheRunAndItsError(t *testing.T) {
	pool := setupTestDB(t)
	svc := newTestService(t, pool)
	buyer := insertRuntimeUser(t, pool)
	endpoint := startMockEndpointForService(t, svc, func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"output": map[string]any{"debug": "sent internal-gateway-key"},
			"events": []map[string]any{{"event_type": "run.artifact.delta", "payload": map[string]any{
				"artifact_id": "a1", "data": map[string]any{"headers": map[string]any{"Authorization": "Bearer internal-gateway-key"}},
			}}},
		})
	})
	agentID := insertAgent(t, pool, insertCreator(t, pool), endpoint, 0, "approved")
	run, err := svc.Run(context.Background(), buyer, makeRunReq(agentID, nil), "")
	require.NoError(t, err)
	got, err := svc.GetRun(context.Background(), buyer, uuid.MustParse(run.RunID))
	require.NoError(t, err)
	require.Equal(t, map[string]any{"debug": "sent [redacted]"}, got.Output)
}

func TestValuesFromStatusEventsAndErrorsAreHiddenInTheRun(t *testing.T) {
	pool := setupTestDB(t)
	svc := newTestService(t, pool)
	buyer := insertRuntimeUser(t, pool)
	endpoint := startMockEndpointForService(t, svc, func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"output": map[string]any{"debug": "sent internal-gateway-key"},
			"events": []map[string]any{{"event_type": "run.status.changed", "payload": map[string]any{
				"headers": map[string]any{"Authorization": "Bearer internal-gateway-key"},
			}}},
		})
	})
	ctx := context.Background()
	agentID := insertAgent(t, pool, insertCreator(t, pool), endpoint, 0, "approved")
	run, err := svc.Run(ctx, buyer, makeRunReq(agentID, nil), "")
	require.NoError(t, err)
	runID := uuid.MustParse(run.RunID)
	got, err := svc.GetRun(ctx, buyer, runID)
	require.NoError(t, err)
	require.Equal(t, map[string]any{"debug": "sent [redacted]"}, got.Output)

	project := func(status string) runtime.RunProjection {
		projection, err := svc.RunRecordProjection(ctx, buyer, db.Run{ID: runID, AgentID: agentID, Status: status})
		require.NoError(t, err)
		return projection
	}
	shown, changed := project("running").Event(9, "run.message.delta", map[string]any{"text": "again internal-gateway-key"})
	require.True(t, changed, "a complete value is hidden while the Run is still producing")
	require.Equal(t, "again [redacted]", shown["text"])

	refusing := startMockEndpointForService(t, svc, func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": "UPSTREAM", "message": "refused origin=198.51.100.4"}})
	})
	agentID = insertAgent(t, pool, insertCreator(t, pool), refusing, 0, "approved")
	run, err = svc.Run(ctx, buyer, makeRunReq(agentID, nil), "")
	require.NoError(t, err)
	runID = uuid.MustParse(run.RunID)
	shown, changed = project("failed").Event(9, "run.status.changed", map[string]any{"note": "peer 198.51.100.4"})
	require.True(t, changed)
	require.Equal(t, "peer [redacted]", shown["note"])
}

type afterFirstQuery struct {
	armed atomic.Bool
	run   func()
}

func (a *afterFirstQuery) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}

func (a *afterFirstQuery) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {
	if a.armed.CompareAndSwap(true, false) {
		a.run()
	}
}

func TestRecordsOfARunThatFinishesDuringTheReadAreFilteredAsFinished(t *testing.T) {
	events := func(limit int32) func(*runtime.Service, context.Context, uuid.UUID, uuid.UUID) (string, error) {
		return func(svc *runtime.Service, ctx context.Context, buyer, runID uuid.UUID) (string, error) {
			page, err := svc.ListRunEvents(ctx, buyer, runID, 0, limit)
			joined := ""
			for _, event := range page {
				if event.EventType == "run.message.delta" {
					joined += event.Payload["text"].(string)
				}
				if limit < 100 {
					require.NotEqual(t, "run.completed", event.EventType)
				}
			}
			return joined, err
		}
	}
	for name, read := range map[string]func(*runtime.Service, context.Context, uuid.UUID, uuid.UUID) (string, error){
		"events": events(100), "event page before the end": events(5),
		"messages": func(svc *runtime.Service, ctx context.Context, buyer, runID uuid.UUID) (string, error) {
			messages, err := svc.ListRunMessages(ctx, buyer, runID)
			joined := ""
			for _, message := range messages {
				if message.Role != "user" {
					joined += message.Content
				}
			}
			return joined, err
		},
	} {
		t.Run(name, func(t *testing.T) {
			pool := setupTestDB(t)
			svc := newTestService(t, pool)
			buyer := insertRuntimeUser(t, pool)
			started, release, finished := make(chan struct{}), make(chan struct{}), make(chan error, 1)
			endpoint := startMockEndpointForService(t, svc, func(w http.ResponseWriter, _ *http.Request) {
				close(started)
				<-release
				_ = json.NewEncoder(w).Encode(map[string]any{"output": map[string]any{"ok": true}, "events": []map[string]any{
					{"event_type": "run.message.delta", "payload": map[string]any{"text": `{"origin":"198.51.`}},
					{"event_type": "run.message.delta", "payload": map[string]any{"text": `100.4","ok":true}`}},
				}})
			})
			ctx := context.Background()
			agentID := insertAgent(t, pool, insertCreator(t, pool), endpoint, 0, "approved")
			go func() {
				_, err := svc.Run(ctx, buyer, makeRunReq(agentID, nil), "")
				finished <- err
			}()
			<-started
			var runID uuid.UUID
			require.NoError(t, pool.QueryRow(ctx, `SELECT id FROM runs WHERE user_id=$1`, buyer).Scan(&runID))

			tracer := &afterFirstQuery{run: func() {
				close(release)
				require.NoError(t, <-finished)
			}}
			config := pool.Config().Copy()
			config.ConnConfig.Tracer = tracer
			traced, err := pgxpool.NewWithConfig(ctx, config)
			require.NoError(t, err)
			defer traced.Close()
			require.NoError(t, traced.Ping(ctx))
			reader := newTestService(t, traced)
			tracer.armed.Store(true)
			joined, err := read(reader, ctx, buyer, runID)
			require.NoError(t, err)
			require.False(t, tracer.armed.Load())
			require.NotEmpty(t, joined)
			require.NotContains(t, joined, "198.51.")
		})
	}
}
