package runtime_test

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/agent"
	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/externalexecution"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/OpenLinker-ai/openlinker-core/pkg/skillpackage"
	"github.com/OpenLinker-ai/openlinker-core/pkg/task"
	"github.com/OpenLinker-ai/openlinker-core/pkg/usertoken"
)

func latestPresenceRun(t *testing.T, pool *pgxpool.Pool, userID, agentID uuid.UUID) uuid.UUID {
	t.Helper()
	var runID uuid.UUID
	require.NoError(t, pool.QueryRow(context.Background(), `
SELECT id FROM runs WHERE user_id = $1 AND agent_id = $2 ORDER BY started_at DESC, id DESC LIMIT 1`,
		userID, agentID).Scan(&runID))
	return runID
}

func TestAgentPresenceOtherEntrypointsKeepWindows(t *testing.T) {
	pool := setupTestDB(t)
	harness := newPresenceHarness(t, pool, true)
	ctx := context.Background()
	ownerID := insertCreator(t, pool)
	svc := runtime.NewService(pool, harness.cfg)
	svc.ConfigureCoreRuntime(uuid.New())

	newOfflineAgent := func(t *testing.T) presenceAgent {
		t.Helper()
		target := insertPresenceAgent(t, pool, ownerID, "public")
		_, err := pool.Exec(ctx, `INSERT INTO agent_capabilities(agent_id,input_schema,output_schema)
VALUES($1,'{"type":"object","properties":{"text":{"type":"string"}},"additionalProperties":true}'::jsonb,'{"type":"object"}'::jsonb)`, target.id)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, harness.setOfflineWait(ownerID, target.id, 3600).Code)
		return target
	}
	requireUnchanged := func(t *testing.T, runID uuid.UUID) {
		t.Helper()
		facts := readPresenceRunFacts(t, pool, runID)
		require.Equal(t, "run.dispatch.waiting_runtime", facts.eventType)
		require.Equal(t, "offline", facts.eventPayload["waiting_reason"])
		requirePresenceWindow(t, facts, presenceDefaultDispatchWindow, presenceDefaultRunWindow)
	}

	t.Run("rest asynchronous entry uses the owner window", func(t *testing.T) {
		target := newOfflineAgent(t)
		callerID := insertRuntimeUser(t, pool)
		facts := readPresenceRunFacts(t, pool, harness.startRunID(callerID, target.id, "entry-rest"))
		requirePresenceWindow(t, facts, time.Hour, time.Hour+50*time.Minute)
	})

	t.Run("a2a", func(t *testing.T) {
		target := newOfflineAgent(t)
		callerID := insertRuntimeUser(t, pool)
		rec := harness.do(presenceCall{
			method: http.MethodPost,
			path:   "/api/v1/a2a/agents/" + target.slug,
			token:  presenceJWT(t, callerID),
			body:   `{"jsonrpc":"2.0","id":"presence","method":"SendMessage","params":{"message":{"messageId":"presence-message","role":"user","parts":[{"text":"hello"}]},"configuration":{"returnImmediately":true}}}`,
		})
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		require.NotContains(t, rec.Body.String(), `"error"`, rec.Body.String())
		requireUnchanged(t, latestPresenceRun(t, pool, callerID, target.id))
	})

	t.Run("mcp", func(t *testing.T) {
		target := newOfflineAgent(t)
		callerID := insertRuntimeUser(t, pool)
		raw, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": map[string]any{
			"name": "start_agent_run",
			"arguments": map[string]any{
				"agent_id": target.id.String(), "input": map[string]any{"text": "mcp wait"}, "idempotency_key": "entry-mcp",
			},
		}})
		require.NoError(t, err)
		token, err := usertoken.NewService(pool).Create(ctx, callerID, &usertoken.CreateRequest{
			Name: "presence mcp entry", Scopes: []string{"agents:run", "runs:read"},
		})
		require.NoError(t, err)
		rec := harness.do(presenceCall{
			method: http.MethodPost, path: "/api/v1/mcp", token: token.PlaintextToken, body: string(raw),
		})
		require.NotContains(t, rec.Body.String(), `"isError":true`, rec.Body.String())
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		requireUnchanged(t, latestPresenceRun(t, pool, callerID, target.id))
	})

	t.Run("task", func(t *testing.T) {
		target := newOfflineAgent(t)
		callerID := insertRuntimeUser(t, pool)
		taskID := uuid.New()
		_, err := pool.Exec(ctx, `INSERT INTO task_queries (id,user_id,query,parsed_skills,mcp_tools,recommended_agent_ids,chosen_agent_id,chosen_at)
VALUES ($1,$2,'synthetic task',ARRAY[]::text[],ARRAY[]::text[],$3,$4,clock_timestamp())`, taskID, callerID, []uuid.UUID{target.id}, target.id)
		require.NoError(t, err)
		tasks := task.NewService(pool, nil, nil)
		tasks.SetRunStarter(svc)
		resp, err := tasks.RunTask(ctx, taskID, callerID, &task.RunTaskRequest{
			AgentID: target.id, Input: map[string]any{"text": "task wait"}, IdempotencyKey: "entry-task",
		})
		require.NoError(t, err)
		requireUnchanged(t, uuid.MustParse(resp.Run.RunID))
	})

	t.Run("service order", func(t *testing.T) {
		target := newOfflineAgent(t)
		buyerID := insertRuntimeUser(t, pool)
		external := externalexecution.NewService(
			agent.NewService(pool, harness.cfg), svc, agentTargetsOnlyWorkflows{}, externalexecution.NewSQLStore(pool),
		)
		schema := json.RawMessage(`{"type":"object","properties":{"text":{"type":"string"}},"additionalProperties":false}`)
		session := insertPresenceSession(t, pool, target, freePresenceSession())
		validation, err := external.ValidateTarget(ctx, &externalexecution.Principal{CallerServiceID: "openlinker-cloud", ActorUserID: ownerID},
			&externalexecution.TargetValidationRequest{TargetType: "agent", TargetID: target.id.String(), InputSchema: schema})
		require.NoError(t, err)
		require.True(t, validation.Executable, validation.UnavailableReason)
		order := func() (*externalexecution.ExecutionStartResponse, error) {
			requestID := uuid.NewString()
			return external.StartExecution(ctx, &externalexecution.Principal{CallerServiceID: "openlinker-cloud", ActorUserID: buyerID},
				&externalexecution.ExecutionRequest{
					ExternalRequestID: requestID, TargetType: "agent", TargetID: target.id.String(),
					Input: map[string]any{"text": "order wait"}, TraceID: "trace-" + requestID[:8],
					ExpectedContractHash: validation.ContractHash, InputSchema: schema,
				})
		}
		started, err := order()
		require.NoError(t, err)
		online := readPresenceRunFacts(t, pool, uuid.MustParse(started.ExecutionID))
		require.Equal(t, "run.dispatch.pending", online.eventType)
		requirePresenceWindow(t, online, presenceDefaultDispatchWindow, presenceDefaultRunWindow)

		disconnectPresenceSession(t, pool, session)
		before := countPresenceRuns(t, pool, buyerID)
		_, err = order()
		var unavailable *httpx.HTTPError
		require.ErrorAs(t, err, &unavailable, "a service order to an offline Agent is still rejected")
		require.Equal(t, before, countPresenceRuns(t, pool, buyerID))
		for _, item := range listPresenceNotifications(t, pool, ownerID) {
			require.NotEqual(t, target.id, item.resourceID, "a rejected service order must not notify the owner")
		}
	})

	t.Run("direct StartRun callers", func(t *testing.T) {
		target := newOfflineAgent(t)
		callerID := insertRuntimeUser(t, pool)
		resp, err := svc.StartRun(ctx, callerID, &runtime.RunRequest{
			AgentID: target.id.String(), Input: map[string]any{"text": "plain"}, IdempotencyKey: "entry-start-run",
			CreationProtocol: "workflow", CreationMethod: "node.run",
		}, "api")
		require.NoError(t, err)
		requireUnchanged(t, uuid.MustParse(resp.RunID))
	})
}

func TestAgentPresenceReplayKeepsItsRules(t *testing.T) {
	pool := setupTestDB(t)
	requireReliableRuntimeSchema(t, pool)
	harness := newPresenceHarness(t, pool, true)
	ctx := context.Background()
	fixture := insertEventStoreExecutingAttempt(t, pool, 20*time.Millisecond)
	setFinalizerMaxAttempts(t, pool, fixture.identity.RunID, 1)
	seedFinalizerEffectTargets(t, pool, fixture.identity.RunID, fixture.identity.AgentID, "run.failed")
	waitForRuntimeLeaseDue(t, pool, fixture.identity.AttemptID)
	result, err := runtime.NewRuntimeDeadlineReconciler(pool, nil).ReconcileBatch(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, 1, result.DeadLettered)

	var callerID, ownerID uuid.UUID
	require.NoError(t, pool.QueryRow(ctx, `
SELECT r.user_id, a.creator_id FROM runs r JOIN agents a ON a.id = r.agent_id WHERE r.id = $1`,
		fixture.identity.RunID).Scan(&callerID, &ownerID))
	require.Equal(t, http.StatusOK, harness.setOfflineWait(ownerID, fixture.identity.AgentID, 3600).Code)
	replay := func(key string) (int, map[string]any) {
		rec := harness.do(presenceCall{
			method:  http.MethodPost,
			path:    "/api/v1/runs/" + fixture.identity.RunID.String() + "/replay",
			token:   presenceJWT(t, callerID),
			headers: map[string]string{"Idempotency-Key": key},
		})
		return rec.Code, decodePresenceObject(t, rec.Body.Bytes())
	}

	status, body := replay("presence-replay-online")
	require.Contains(t, []int{http.StatusCreated, http.StatusAccepted}, status, "%v", body)
	facts := readPresenceRunFacts(t, pool, uuid.MustParse(body["run_id"].(string)))
	require.Equal(t, "run.dispatch.pending", facts.eventType)
	requirePresenceWindow(t, facts, presenceDefaultDispatchWindow, presenceDefaultRunWindow)

	require.NoError(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
UPDATE runtime_session_attachments SET detached_at = clock_timestamp(), disconnect_reason = 'test_shutdown'
WHERE runtime_session_id = $1 AND detached_at IS NULL`, *fixture.identity.RuntimeSessionID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `
UPDATE runtime_sessions SET status = 'offline', attached_core_instance_id = NULL, disconnected_at = clock_timestamp()
WHERE runtime_session_id = $1`, *fixture.identity.RuntimeSessionID)
		return err
	}))
	before := countPresenceRuns(t, pool, callerID)
	status, body = replay("presence-replay-offline")
	require.Equal(t, http.StatusConflict, status, "%v", body)
	require.Equal(t, before, countPresenceRuns(t, pool, callerID), "an offline replay is still rejected, not queued")
	require.Empty(t, listPresenceNotifications(t, pool, ownerID))
}

func TestAgentPresenceKeepsBrowserAndSkillAdmission(t *testing.T) {
	t.Run("declared Browser Agent without a matching Session", func(t *testing.T) {
		pool := setupTestDB(t)
		requireReliableRuntimeSchema(t, pool)
		harness := newPresenceHarness(t, pool, true)
		ownerID := insertCreator(t, pool)
		target := insertPresenceAgent(t, pool, ownerID, "private")
		_, err := db.New(pool).StageRuntimeAgentBrowserPolicyIntentForOwner(context.Background(),
			db.StageRuntimeAgentBrowserPolicyIntentForOwnerParams{
				AgentID: target.id, ConfiguredByUserID: ownerID,
				InteractionPolicy: "full", BrowserMutationOrigins: []string{"https://fixture.example"},
			})
		require.NoError(t, err)
		rec := harness.startRun(ownerID, target.id, "browser-declared")
		require.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
		require.Contains(t, rec.Body.String(), "Browser 执行策略尚未就绪")
		require.Zero(t, countPresenceRuns(t, pool, ownerID))
		require.Empty(t, listPresenceNotifications(t, pool, ownerID))
	})

	t.Run("classified Browser Agent offline", func(t *testing.T) {
		pool := setupTestDB(t)
		requireReliableRuntimeSchema(t, pool)
		resetRuntimeNodeAdminTables(t, pool)
		harness := newPresenceHarness(t, pool, true)
		ctx := context.Background()
		fixture := insertRuntimeNodeAdminFixture(t, pool)
		var ownerID uuid.UUID
		require.NoError(t, pool.QueryRow(ctx, `SELECT creator_id FROM agents WHERE id = $1`, fixture.agentID).Scan(&ownerID))
		require.NoError(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			for _, statement := range []string{
				`UPDATE runtime_session_attachments SET detached_at = clock_timestamp(), disconnect_reason = 'presence-browser-fixture' WHERE runtime_session_id = $1 AND detached_at IS NULL`,
				`UPDATE runtime_sessions SET status = 'closed', inflight = 0, attached_core_instance_id = NULL, disconnected_at = clock_timestamp(), updated_at = clock_timestamp() WHERE runtime_session_id = $1`,
			} {
				if _, err := tx.Exec(ctx, statement, fixture.sessionID); err != nil {
					return err
				}
			}
			if _, err := tx.Exec(ctx, `UPDATE runtime_nodes SET inflight = 0 WHERE node_id = $1`, fixture.nodeID); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `UPDATE agents SET visibility = 'private' WHERE id = $1`, fixture.agentID)
			return err
		}))
		_, err := db.New(pool).ClassifyRuntimeAgentBrowserExecutionProfile(ctx, db.ClassifyRuntimeAgentBrowserExecutionProfileParams{
			AgentID: fixture.agentID, CredentialID: fixture.credentialID, RuntimeSessionID: fixture.sessionID,
		})
		require.NoError(t, err)
		rec := harness.startRun(ownerID, fixture.agentID, "browser-offline")
		require.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
		require.Contains(t, rec.Body.String(), "离线")
		require.Zero(t, countPresenceRuns(t, pool, ownerID))
		require.Empty(t, listPresenceNotifications(t, pool, ownerID))
	})

	for _, tc := range []struct {
		name       string
		compatible bool
	}{{"compatible skill host history queues", true}, {"incompatible skill host history is unavailable", false}} {
		t.Run(tc.name, func(t *testing.T) {
			pool := setupTestDB(t)
			harness := newPresenceHarness(t, pool, true)
			ctx := context.Background()
			features := []string{}
			if tc.compatible {
				features = []string{skillpackage.Feature, "skill_packages.codex.v1"}
			}
			fixture := insertEventStoreExecutingAttempt(t, pool, 5*time.Minute, features...)
			agentID := fixture.identity.AgentID
			var ownerID uuid.UUID
			require.NoError(t, pool.QueryRow(ctx, `SELECT creator_id FROM agents WHERE id = $1`, agentID).Scan(&ownerID))
			require.NoError(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
				if _, err := tx.Exec(ctx, `UPDATE runtime_session_attachments SET detached_at=clock_timestamp(),disconnect_reason='test_shutdown' WHERE runtime_session_id=$1 AND detached_at IS NULL`, *fixture.identity.RuntimeSessionID); err != nil {
					return err
				}
				_, err := tx.Exec(ctx, `UPDATE runtime_sessions SET status='offline',attached_core_instance_id=NULL,disconnected_at=clock_timestamp() WHERE runtime_session_id=$1`, *fixture.identity.RuntimeSessionID)
				return err
			}))
			_, err := pool.Exec(ctx, `UPDATE agents SET connection_mode='runtime',endpoint_url='openlinker-runtime://' || id::text WHERE id=$1`, agentID)
			require.NoError(t, err)
			packageID, versionID := uuid.New(), uuid.New()
			bundle, payload, digest, err := skillpackage.ValidateImport(skillpackage.ImportRequest{Version: "1", Providers: []string{"codex"}, Files: map[string]string{"SKILL.md": "---\nname: private\ndescription: private instructions\n---\nPRIVATE CONTENT"}})
			require.NoError(t, err)
			_, err = pool.Exec(ctx, `INSERT INTO skill_packages(id,owner_user_id,name,description) VALUES($1,$2,$3,$4)`, packageID, ownerID, bundle.Name, bundle.Description)
			require.NoError(t, err)
			_, err = pool.Exec(ctx, `INSERT INTO skill_package_versions(id,package_id,version,digest,payload,providers) VALUES($1,$2,'1',$3,$4,ARRAY['codex'])`, versionID, packageID, digest, payload)
			require.NoError(t, err)
			_, err = pool.Exec(ctx, `INSERT INTO agent_skill_package_bindings(agent_id,package_id,version_id,binding_id) VALUES($1,$2,$3,$4)`, agentID, packageID, versionID, uuid.New())
			require.NoError(t, err)
			callerID := insertRuntimeUser(t, pool)
			rec := harness.startRun(callerID, agentID, "skill-"+tc.name)
			if !tc.compatible {
				require.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())
				var failure httpx.ErrorResponse
				require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &failure))
				require.Equal(t, httpx.CodeServiceUnavailable, failure.Error.Code)
				require.Zero(t, countPresenceRuns(t, pool, callerID))
				require.Empty(t, listPresenceNotifications(t, pool, ownerID))
				return
			}
			require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
			runID := uuid.MustParse(decodePresenceObject(t, rec.Body.Bytes())["run_id"].(string))
			facts := readPresenceRunFacts(t, pool, runID)
			require.Equal(t, "run.dispatch.waiting_runtime", facts.eventType)
			require.Equal(t, "offline", facts.eventPayload["waiting_reason"])
			var snapshots int
			require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM run_skill_package_snapshots WHERE run_id=$1 AND version_id=$2`, runID, versionID).Scan(&snapshots))
			require.Equal(t, 1, snapshots)
		})
	}
}
