package runtime_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/coreapi"
	"github.com/OpenLinker-ai/openlinker-core/pkg/credential"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

const batchOwnerPath = "/api/v1/runtime/"
const batchMachinePath = "/api/v1/agent-runtime/"
const batchParentFeature = "delegation_batch.v1"
const batchPendingFeature = "delegation_join_pending.v1"
const batchReadonlyFeature = "delegation_readonly.v1"

type batchBody = map[string]any

type batchFixture struct {
	*presenceHarness
	actor, stranger uuid.UUID
	parent          *batchWorker
	children        []*batchWorker
	plan, machine   batchBody
	services        *coreapi.Services
	nativeBinding   string
	nativeBindings  map[uuid.UUID]string
	nativeHost      batchNativeHost
}

type batchWorker struct {
	f                         *batchFixture
	agent                     presenceAgent
	node, session, credential uuid.UUID
	token, attachment         string
	offer                     runtime.RunAssignedPayload
}

func batchTestCore(t *testing.T) *batchFixture {
	return configuredBatchCore(t, false)
}

func configuredBatchCore(t *testing.T, live bool) *batchFixture {
	t.Helper()
	dsn := os.Getenv("BATCH_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires dedicated BATCH_TEST_DATABASE_URL")
	}
	t.Setenv("TEST_DATABASE_URL", dsn)
	pool := setupTestDB(t)
	t.Setenv("DATABASE_URL", dsn)
	t.Setenv("JWT_SECRET", presenceJWTSecret)
	t.Setenv("AVAILABILITY_MONITOR_ENABLED", "false")
	t.Setenv("WORKFLOW_RUN_WORKER_ENABLED", "false")
	t.Setenv("REGISTRY_PROXY_RUN_WORKER_ENABLED", "false")
	t.Setenv("WORK_ITEMS_MODE", "off")
	t.Setenv("AGENT_SHARING_MODE", "off")
	t.Setenv("WORK_EXTENSIONS", "")
	t.Setenv("WORK_NEXT_FEATURES", "")
	t.Setenv("WORK_NEXT_PILOT_USERS", "")
	t.Setenv("WORK_DEPLOYMENT_ID", "")
	t.Setenv("RUNTIME_MTLS_ENABLED", "false")
	cfg, err := config.Load()
	require.NoError(t, err)
	cfg.FrontendURL = "https://platform.example.test"
	require.NoError(t, pool.QueryRow(t.Context(), `UPDATE work_mode SET verified=true,ready=true,mode='off',pilot_users=NULL,extensions='{}' WHERE singleton RETURNING deployment::text`).Scan(&cfg.WorkDeploymentID))
	e := echo.New()
	e.HTTPErrorHandler = func(err error, c echo.Context) { _ = httpx.SendError(c, err) }
	ctx, cancel := context.WithCancel(t.Context())
	opts := coreapi.Options{CoreInstanceID: uuid.New()}
	if live {
		bus := runtime.NewLocalSignalBus(opts.CoreInstanceID)
		opts.RuntimeSignalBus = bus
		t.Cleanup(func() { cancel(); _ = bus.Close() })
	} else {
		cancel()
	}
	services := coreapi.Register(ctx, e, pool, cfg, opts)
	if live {
		t.Cleanup(func() {
			cancel()
			shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			require.NoError(t, services.RuntimeController.Shutdown(shutdown))
			_, err := pool.Exec(shutdown, "UPDATE work_next_instances SET retired_at=clock_timestamp() WHERE instance_id=$1 AND retired_at IS NULL", opts.CoreInstanceID)
			require.NoError(t, err)
		})
	}
	f := &batchFixture{presenceHarness: &presenceHarness{t: t, echo: e, pool: pool, cfg: cfg}, actor: insertCreator(t, pool), stranger: insertRuntimeUser(t, pool), services: services}
	f.parent = f.worker()
	f.children = []*batchWorker{f.worker(), f.worker()}
	f.makePlan()
	return f
}

func (f *batchFixture) exec(query string, args ...any) {
	f.t.Helper()
	_, err := f.pool.Exec(f.t.Context(), query, args...)
	require.NoError(f.t, err)
}

func (f *batchFixture) cleanup(query string, args ...any) {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := f.pool.Exec(ctx, query, args...)
	require.NoError(f.t, err)
}

func (f *batchFixture) number(query string, args ...any) int {
	f.t.Helper()
	var n int
	require.NoError(f.t, f.pool.QueryRow(f.t.Context(), query, args...).Scan(&n))
	return n
}

func (f *batchFixture) worker() *batchWorker {
	f.t.Helper()
	return f.workerFor(insertPresenceAgent(f.t, f.pool, f.actor, "public"))
}

func (f *batchFixture) workerFor(agent presenceAgent) *batchWorker {
	f.t.Helper()
	w := &batchWorker{f: f, agent: agent, node: uuid.New(), session: uuid.New(), credential: uuid.New()}
	token, prefix, err := credential.GenerateAgentToken()
	require.NoError(f.t, err)
	w.token = token
	f.exec(`INSERT INTO agent_tokens(id,agent_id,creator_user_id,name,prefix,token_hash,scopes,status,redeemed_at)
VALUES ($1,$2,$3,'next-batch',$4,$5,ARRAY['agent:pull','agent:call'],'active_runtime',clock_timestamp())`, w.credential, w.agent.id, w.agent.creatorID, prefix, credential.FastTokenHash(token))
	return w
}

func (f *batchFixture) enable() {
	f.t.Helper()
	f.exec(`TRUNCATE runtime_delegation_policy CASCADE`)
	f.t.Cleanup(func() {
		_, err := f.pool.Exec(context.Background(), `TRUNCATE runtime_delegation_policy CASCADE`)
		require.NoError(f.t, err)
	})
	f.exec(`INSERT INTO runtime_delegation_policy(deployment_id,mode,max_parallel,global_slots,user_slots,global_cost,user_cost,parent_cost) VALUES($1,'on',4,8,8,100,50,20)`, f.cfg.WorkDeploymentID)
	f.exec(`INSERT INTO runtime_delegation_pilots(deployment_id,user_id,max_parallel) VALUES($1,$2,4)`, f.cfg.WorkDeploymentID, f.actor)
	for _, child := range f.children {
		f.enableTarget(child)
	}
}

func batchFeatures(child bool) []string {
	features := []string{runtime.RuntimeDelegatedRunReadFeature, batchParentFeature, batchPendingFeature}
	if child {
		return batchNativeFeatures(batchNativeProof)
	}
	return features
}

func (f *batchFixture) enableTarget(child *batchWorker) {
	f.t.Helper()
	binding := f.nativeBinding
	if f.nativeBindings != nil {
		binding = f.nativeBindings[child.agent.id]
		require.NotEmpty(f.t, binding, "native operator approval required per target")
	} else if binding == "" {
		binding = batchNativeProof
	}
	f.exec(`INSERT INTO runtime_native_bindings(agent_id,operator_id,native_binding,enabled)
		VALUES($1,$2,$3,true) ON CONFLICT(agent_id) DO NOTHING`, child.agent.id, child.agent.creatorID, binding)
	require.Equal(f.t, 1, f.number(`WITH created AS (
		INSERT INTO runtime_delegation_targets(deployment_id,parent_agent_id,target_agent_id,operator_id,readonly_verified,native_generation,cost_units)
		SELECT $1,$2,agent_id,operator_id,true,generation,1 FROM runtime_native_bindings
		WHERE agent_id=$3 AND operator_id=$4 AND native_binding=$5 AND enabled RETURNING 1)
		SELECT count(*) FROM created`, f.cfg.WorkDeploymentID, f.parent.agent.id, child.agent.id, child.agent.creatorID, binding))
}

func (w *batchWorker) connect(features ...string) batchBody {
	w.f.t.Helper()
	all := append(runtime.RuntimeRequiredFeatures(), features...)
	sort.Strings(all)
	hello := runtime.RuntimeHelloPayload{NodeID: w.node, AgentID: w.agent.id, RuntimeSessionID: w.session, SessionEpoch: 1, WorkerID: "batch-" + w.node.String(), NodeVersion: "batch-1", Capacity: 4, Features: all, ContractDigest: runtime.RuntimeContractDigest}
	reply := w.request("sessions", hello, 200)
	w.attachment = reply["attachment_id"].(string)
	return reply
}

func (w *batchWorker) call(path string, body any) presenceCall {
	headers := map[string]string{runtime.RuntimeNodeIDHeader: w.node.String()}
	if w.attachment != "" {
		headers[runtime.RuntimeAttachmentIDHeader] = w.attachment
	}
	return presenceCall{method: "POST", path: batchMachinePath + path, token: w.token, headers: headers, body: body}
}

func (w *batchWorker) request(path string, body any, code int) batchBody {
	w.f.t.Helper()
	rec := w.f.do(w.call(path, body))
	require.Equal(w.f.t, code, rec.Code, "%s: %s", path, rec.Body.String())
	if code == 204 {
		return nil
	}
	return decodePresenceObject(w.f.t, rec.Body.Bytes())
}

func (w *batchWorker) accept(role string) {
	w.f.t.Helper()
	body := runtime.RuntimeClaimRequest{RuntimeSessionID: w.session, Capacity: 4}
	rec := w.f.do(w.call("runs/claim", body))
	require.Equal(w.f.t, 200, rec.Code, rec.Body.String())
	w.offer = runtime.RunAssignedPayload{}
	require.NoError(w.f.t, json.Unmarshal(rec.Body.Bytes(), &w.offer))
	id := w.offer.AttemptIdentity
	auth := w.offer.Metadata["_openlinker_runtime_authority"].(batchBody)
	if role != "" {
		claim := auth["delegation_batch"].(batchBody)
		require.Equal(w.f.t, role, claim["role"])
		require.Equal(w.f.t, id.RunID.String(), claim["run_id"])
		require.Equal(w.f.t, id.AttemptID.String(), claim["attempt_id"])
		require.EqualValues(w.f.t, id.FencingToken, claim["fencing_token"])
		require.EqualValues(w.f.t, 1, claim["policy_version"])
	} else {
		require.NotContains(w.f.t, auth, "delegation_batch")
	}
	repeated := w.f.do(w.call("runs/claim", body))
	require.Equal(w.f.t, 200, repeated.Code)
	require.JSONEq(w.f.t, rec.Body.String(), repeated.Body.String())
	w.request("runs/"+id.RunID.String()+"/assignment-ack", runtime.RunAssignmentAckPayload{AttemptIdentity: id}, 200)
}

func (w *batchWorker) result(success bool) runtime.RunResultPayload {
	body := runtime.RunResultPayload{ResultID: uuid.New(), AttemptIdentity: w.offer.AttemptIdentity, Status: "success", Output: batchBody{"summary": "batch-allowed", "debug": "batch-secret"}, DurationMS: 1}
	if !success {
		body.Status = "failed"
		body.Output = nil
		body.Error = &runtime.RunErrorPayload{ErrorCode: "INVALID_ARGUMENT", Message: "batch-secret"}
	}
	return body
}

func (w *batchWorker) finish(body runtime.RunResultPayload, code int) batchBody {
	w.f.t.Helper()
	return w.request("runs/"+w.offer.AttemptIdentity.RunID.String()+"/result", body, code)
}

func (f *batchFixture) makePlan() {
	f.t.Helper()
	items, reqItems := []batchBody{}, []batchBody{}
	for index, w := range f.children {
		item := batchBody{"slot": fmt.Sprintf("q%d", index+1), "target_ref": w.agent.id.String(), "input": batchBody{"message": fmt.Sprintf("batch-input-%d", index)}}
		reqItems = append(reqItems, item)
		items = append(items, batchBody{"slot": item["slot"], "target_ref": item["target_ref"], "input": item["input"], "cost_cap": 1})
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	f.plan = batchBody{"launch_intent": uuid.NewString(), "launch_input": batchBody{"agent_id": f.parent.agent.id.String(), "input": batchBody{"message": "batch-parent"}}, "children": items, "min_parallel": 2, "max_parallel": 2, "join": "all", "cost_cap": len(items), "start_by": now.Add(3 * time.Minute), "finish_by": now.Add(5 * time.Minute)}
	f.machine = batchBody{"request_key": uuid.NewString(), "children": reqItems, "min_parallel": 2, "max_parallel": 2, "join": "all"}
}

func (f *batchFixture) web(actor uuid.UUID, path, key string, body any, code int) batchBody {
	f.t.Helper()
	method := "POST"
	if body == nil {
		method = "GET"
	}
	headers := map[string]string{}
	if key != "" {
		headers["Idempotency-Key"] = key
	}
	rec := f.do(presenceCall{method: method, path: batchOwnerPath + path, body: body, headers: headers, token: presenceJWT(f.t, actor)})
	require.Equal(f.t, code, rec.Code, "%s: %s", path, rec.Body.String())
	require.Equal(f.t, "private, no-store", rec.Header().Get("Cache-Control"))
	return decodePresenceObject(f.t, rec.Body.Bytes())
}

func (f *batchFixture) post(path string, body any, code int) batchBody {
	f.t.Helper()
	return f.web(f.actor, path, uuid.NewString(), body, code)
}

func (f *batchFixture) receipt() batchBody {
	f.t.Helper()
	return f.web(f.actor, "delegation-authorizations?intent_id="+f.plan["launch_intent"].(string), "", nil, 200)
}

func (f *batchFixture) approve() batchBody {
	f.t.Helper()
	preview := f.post("delegation-previews", f.plan, 201)
	return f.post("delegation-authorizations", batchBody{"preview_ref": preview["preview_ref"], "plan": f.plan}, 201)
}

func (f *batchFixture) launchBody(receipt batchBody) batchBody {
	return batchBody{"launch_intent": f.plan["launch_intent"], "authorization_ref": receipt["authorization_ref"], "launch_input": f.plan["launch_input"]}
}

func (f *batchFixture) begin() batchBody {
	f.t.Helper()
	receipt := f.post("authorized-runs", f.launchBody(f.approve()), 202)
	f.parent.accept("parent")
	require.Equal(f.t, receipt["run_id"], f.parent.offer.AttemptIdentity.RunID.String())
	return receipt
}

func newBatchFixture(t *testing.T) *batchFixture {
	t.Helper()
	f := batchTestCore(t)
	f.enable()
	f.parent.connect(batchFeatures(false)...)
	for _, child := range f.children {
		child.connect(batchFeatures(true)...)
	}
	return f
}

func (w *batchWorker) toolCall(action string, request batchBody) presenceCall {
	id := w.offer.AttemptIdentity
	return w.call("runs/"+id.RunID.String()+"/delegation-batches", batchBody{"attempt_identity": id, "action": action, "request": request})
}

func (w *batchWorker) tool(action string, request batchBody, code int) batchBody {
	w.f.t.Helper()
	rec := w.f.do(w.toolCall(action, request))
	return w.f.checkTool(rec, code)
}

func (f *batchFixture) checkTool(rec *httptest.ResponseRecorder, code int) batchBody {
	f.t.Helper()
	require.Equal(f.t, code, rec.Code, rec.Body.String())
	for _, s := range []string{"batch-secret", "batch-input-", "batch-parent", "invocation_token", "request_key", "input_hash", "error_message"} {
		require.NotContains(f.t, rec.Body.String(), s)
	}
	return decodePresenceObject(f.t, rec.Body.Bytes())
}

func (f *batchFixture) delegate() batchBody {
	f.t.Helper()
	return f.parent.tool("delegate_batch", f.machine, 200)
}

func (f *batchFixture) poll(batch batchBody) batchBody {
	f.t.Helper()
	return f.parent.tool("get_delegated_batch", batchBody{"batch_ref": batch["batch_ref"], "after_seq": 0}, 200)
}

func batchSlot(view batchBody, index int) batchBody {
	return view["slots"].([]any)[index].(batchBody)
}

func batchCopy(t *testing.T, v batchBody) batchBody {
	t.Helper()
	data, err := json.Marshal(v)
	require.NoError(t, err)
	return decodePresenceObject(t, data)
}

func (w *batchWorker) single(key string, body any, read bool) *httptest.ResponseRecorder {
	w.f.t.Helper()
	path := batchMachinePath + "call-agent"
	if read {
		path = batchMachinePath + "delegated-runs/read"
	}
	raw, err := json.Marshal(body)
	require.NoError(w.f.t, err)
	req := runtime.RuntimeInvocationProofRequest{Method: "POST", Path: path, Body: raw, IdempotencyKey: key, Context: w.offer.NodeEnvelope}
	proof, err := runtime.BuildRuntimeInvocationProof(w.offer.AgentInvocationToken, req)
	require.NoError(w.f.t, err)
	return w.f.do(presenceCall{method: "POST", path: path, body: string(raw), token: w.offer.AgentInvocationToken, headers: map[string]string{"Idempotency-Key": key, "OpenLinker-Invocation-Context": w.offer.NodeEnvelope, "OpenLinker-Invocation-Proof": proof, runtime.RuntimeNodeIDHeader: w.node.String()}})
}

func (f *batchFixture) requireNoWork() {
	f.t.Helper()
	for _, table := range strings.Fields("runtime_delegation_batches runtime_delegation_slots runtime_delegation_capacity run_delegations") {
		require.Zero(f.t, f.number("SELECT count(*) FROM "+table), table)
	}
}
