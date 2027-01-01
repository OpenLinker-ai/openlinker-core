package collaboration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/coreapi"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workflow"
)

type flowJSON = map[string]any

type flowProbe struct {
	failure                                            bool
	t                                                  *testing.T
	ctx                                                context.Context
	pool                                               *pgxpool.Pool
	api                                                [2]http.Handler
	users, terms, tokens, windows                      map[string]string
	item, session, member, agent, flow, definition, wf string
	engine                                             *workflow.Service
	runtime                                            *runtime.Service
	mu                                                 sync.Mutex
	received                                           []string
	started                                            chan struct{}
	release                                            chan struct{}
}

type flowWrite struct {
	actor, kind, path, condition string
	target, input                flowJSON
}

type flowResult struct {
	code int
	body flowJSON
}

func newFlowProbe(t *testing.T) *flowProbe {
	t.Helper()
	dsn := os.Getenv("WORK_FLOW_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("WORK_FLOW_TEST_DATABASE_URL requires a migrated disposable Core PostgreSQL database")
	}
	for key, value := range map[string]string{
		"DATABASE_URL": dsn, "JWT_SECRET": uuid.NewString(), "WORK_BINDING_SECRET": uuid.NewString(),
		"WORK_ITEMS_MODE": "on", "WORK_PILOT_USERS": "*", "WORK_EXTENSIONS": "sessions:on,flows:on",
		"AVAILABILITY_MONITOR_ENABLED": "false", "WORKFLOW_RUN_WORKER_ENABLED": "false", "REGISTRY_PROXY_RUN_WORKER_ENABLED": "false",
		"ALLOW_LOCAL_HTTP_ENDPOINTS": "true", "FRONTEND_URL": "https://flows.example.test",
	} {
		t.Setenv(key, value)
	}
	cfg, err := config.Load()
	require.NoError(t, err)
	p := &flowProbe{t: t, ctx: t.Context(), users: map[string]string{}, terms: map[string]string{}, tokens: map[string]string{}, windows: map[string]string{}, item: uuid.NewString(), session: uuid.NewString(), agent: uuid.NewString()}
	for j := range p.api {
		pool, err := pgxpool.New(p.ctx, dsn)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		if j == 0 {
			p.pool = pool
			p.exec(`UPDATE work_mode SET mode='on',ready=true,verified=true,extensions='{"sessions":"on","flows":"on"}',sources_enabled=false,p1_sources_enabled=false WHERE singleton`)
			p.exec("UPDATE runtime_cluster_control SET mode='normal',expected_replicas=1,reopened_at=clock_timestamp(),version=version+1,updated_at=clock_timestamp() WHERE singleton_id=1")
			t.Cleanup(func() {
				_, _ = pool.Exec(context.Background(), "UPDATE runtime_cluster_control SET mode='hard_maintenance',hard_maintenance_at=clock_timestamp(),reopened_at=NULL,version=version+1,updated_at=clock_timestamp() WHERE singleton_id=1")
			})
			p.exec("UPDATE workflow_admission SET state='open' WHERE singleton")
		}
		api := echo.New()
		api.HTTPErrorHandler = func(e error, c echo.Context) { _ = httpx.SendError(c, e) }
		ctx, stop := context.WithCancel(p.ctx)
		stop()
		coreapi.Register(ctx, api, pool, cfg, coreapi.Options{CoreInstanceID: uuid.New()})
		p.api[j] = api
	}
	for _, who := range []string{"O", "L", "R1", "outsider"} {
		p.users[who] = uuid.NewString()
		p.terms[who] = uuid.NewString()
		var version int64
		require.NoError(t, p.pool.QueryRow(p.ctx, `INSERT INTO users(id,email,display_name,password_hash,is_creator,creator_verified) VALUES($1,$2,$3,'fixture',true,true) RETURNING token_version`, p.users[who], p.users[who]+"@example.invalid", "flow-"+who).Scan(&version))
		p.tokens[who], err = auth.GenerateTokenWithVersion(p.users[who], cfg.JWTSecret, time.Hour, version)
		require.NoError(t, err)
		p.windows[who] = p.get(who, "/capabilities", 200)["intent_window"].(string)
	}
	require.NoError(t, pgx.BeginFunc(p.ctx, p.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(p.ctx, `INSERT INTO work_items(id,item_code,owner_id,state,mode,policy,brief,brief_ref,published_at,draft_until)
		VALUES($1,$2,$3,'working','request','independent','{"title":"independent review","criteria":[{"id":"K1","text":"audited"}],"due_at":null,"due_zone":null,"external_ref":null}',$2,clock_timestamp(),NULL)`, p.item, uuid.NewString(), p.users["O"])
		if err != nil {
			return err
		}
		for _, who := range []string{"O", "L", "R1"} {
			if _, err = tx.Exec(p.ctx, "INSERT INTO work_terms(id,item_id,slot,user_id,epoch,term_code,person_ref,from_seq) VALUES($1,$2,$3,$4,1,$5,$6,1)", p.terms[who], p.item, who, p.users[who], uuid.NewString(), uuid.NewString()); err != nil {
				return err
			}
		}
		return nil
	}))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		p.mu.Lock()
		p.received = append(p.received, string(data))
		started, release, failure := p.started, p.release, p.failure
		p.mu.Unlock()
		if failure {
			http.Error(w, "private-error-marker", http.StatusBadRequest)
			return
		}
		if started != nil {
			select {
			case started <- struct{}{}:
			default:
			}
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(flowJSON{"output": flowJSON{"result": "private-derived-marker"}})
	}))
	t.Cleanup(server.Close)
	p.exec(`INSERT INTO agents(id,creator_id,slug,name,description,endpoint_url,price_per_call_cents,tags,lifecycle_status,visibility,certification_status)
	VALUES($1,$2,$3,'Flow Worker','test',$4,0,'{}','active','private','unreviewed')`, p.agent, p.users["L"], "flow-"+p.agent[:12], server.URL)
	p.exec("INSERT INTO agent_availability_snapshots(agent_id,availability_status,last_successful_run_at,last_checked_at,consecutive_failures) VALUES($1,'healthy',now(),now(),0)", p.agent)
	p.exec("INSERT INTO work_sessions(id,owner_id,owner_epoch,agent_id,root_context_id,reserved,title) VALUES($1,$2,1,$3,$4,true,'public history')", p.session, p.users["L"], p.agent, "work-"+uuid.NewString())
	p.join()
	rt := runtime.NewService(p.pool, cfg)
	rt.ConfigureCoreRuntime(uuid.New())
	rt.StartCoreAttemptCancellationCoordinator(p.ctx)
	p.runtime = rt
	p.engine = workflow.NewService(p.pool, rt)
	created, err := p.engine.CreateWorkflow(p.ctx, uuid.MustParse(p.users["L"]), &workflow.CreateWorkflowRequest{Name: "Individual workflow", Nodes: []workflow.WorkflowNodeRequest{{Key: "worker", Title: "Worker", AgentID: uuid.MustParse(p.agent)}}})
	require.NoError(t, err)
	p.definition, p.wf = created.VersionID, created.ID
	return p
}

func (p *flowProbe) join() {
	p.t.Helper()
	p.member = uuid.NewString()
	p.exec(`INSERT INTO work_session_members(id,session_id,role,invite_epoch,token_digest,created_at,expires_at)
	SELECT $1,$2,'observer',invite_epoch,$3,clock_timestamp(),clock_timestamp()+interval '1 day' FROM work_mode WHERE singleton`, p.member, p.session, uuid.NewString())
	p.exec("UPDATE work_session_members SET version=2,status='applied',user_id=$2,epoch=1,token_digest=NULL,check_code='723914',applied_at=clock_timestamp() WHERE id=$1", p.member, p.users["R1"])
	p.exec("UPDATE work_session_members SET version=3,status='active',check_code=NULL,confirmed_at=clock_timestamp() WHERE id=$1", p.member)
}

func (p *flowProbe) exec(q string, args ...any) {
	p.t.Helper()
	_, err := p.pool.Exec(p.ctx, q, args...)
	require.NoError(p.t, err)
}

func (p *flowProbe) count(n int, q string, args ...any) {
	p.t.Helper()
	var actual int
	require.NoError(p.t, p.pool.QueryRow(p.ctx, q, args...).Scan(&actual))
	require.Equal(p.t, n, actual, q)
}

func (p *flowProbe) request(replica int, who, path, key, condition string, body flowJSON) flowResult {
	method := http.MethodGet
	var data []byte
	if body != nil {
		method = http.MethodPost
		data, _ = json.Marshal(body)
	}
	r := httptest.NewRequest(method, "/api/v1/collaboration"+path, bytes.NewReader(data))
	r.Header.Set("Authorization", "Bearer "+p.tokens[who])
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Origin", "https://flows.example.test")
	r.Header.Set("X-Collaboration-Schema", "1")
	if condition != "" {
		r.Header.Set("If-Match", fmt.Sprintf("%q", condition))
	}
	if key != "" {
		r.Header.Set("Idempotency-Key", key)
	}
	rec := httptest.NewRecorder()
	p.api[replica].ServeHTTP(rec, r)
	var v flowJSON
	_ = json.Unmarshal(rec.Body.Bytes(), &v)
	return flowResult{rec.Code, v}
}

func (p *flowProbe) check(where string, r flowResult, want int) flowJSON {
	p.t.Helper()
	if r.code != want || r.body == nil {
		p.t.Fatalf("%s expected %d got %d (%v)", where, want, r.code, r.body["error"])
	}
	return r.body
}

func (p *flowProbe) get(who, path string, want int) flowJSON {
	p.t.Helper()
	return p.check("GET "+path, p.request(0, who, path, "", "", nil), want)
}

func (p *flowProbe) ticket(w flowWrite) flowResult {
	var condition any
	if w.condition != "" {
		condition = w.condition
	}
	return p.request(0, w.actor, "/operations", "", "", flowJSON{"schema": 1, "intent_id": p.windows[w.actor] + "." + uuid.NewString(), "kind": w.kind, "condition": condition, "target": w.target, "input": w.input})
}

func (p *flowProbe) send(n int, w flowWrite, key string) flowResult {
	return p.request(n, w.actor, w.path, key, w.condition, w.input)
}

func (p *flowProbe) write(w flowWrite, want int) flowJSON {
	p.t.Helper()
	issue := p.ticket(w)
	if issue.code != 201 && want >= 400 {
		return p.check(w.kind+" ticket", issue, want)
	}
	key := p.check(w.kind+" ticket", issue, 201)["key"].(string)
	res := p.check(w.kind, p.send(1, w, key), want)
	if want >= 400 {
		return res
	}
	require.Equal(p.t, "committed", res["state"])
	require.Equal(p.t, false, res["replayed"])
	require.Equal(p.t, w.kind, res["kind"])
	return res["result"].(flowJSON)
}

func (p *flowProbe) root() string { return "/items/" + p.item }
func (p *flowProbe) rev() string {
	p.t.Helper()
	var rev int64
	require.NoError(p.t, p.pool.QueryRow(p.ctx, "SELECT revision FROM work_items WHERE id=$1", p.item).Scan(&rev))
	return fmt.Sprint("J", rev)
}

func (p *flowProbe) draft(n int) []any {
	stages := make([]any, n)
	for j := range stages {
		stages[j] = flowJSON{"workflow_id": p.wf, "definition_id": p.definition, "version": 1, "expected_current_version": 1, "input": flowJSON{"message": fmt.Sprint("private-plan-", j)}, "max_attempts": 1}
	}
	return stages
}

func (p *flowProbe) create(n int) flowWrite {
	return flowWrite{"L", "flow.create", p.root() + "/flows", p.rev(), flowJSON{"item_id": p.item}, flowJSON{"lead_term": p.terms["L"], "session_id": p.session, "stages": p.draft(n)}}
}

func (p *flowProbe) start(n int) flowJSON {
	p.t.Helper()
	result := p.write(p.create(n), 201)
	p.flow = result["flow_id"].(string)
	require.Equal(p.t, "ready_for_executor", result["status"])
	return p.detail()
}

func (p *flowProbe) detail() flowJSON {
	p.t.Helper()
	return p.get("L", p.root()+"/flows/"+p.flow, 200)
}

func flowStageAt(d flowJSON, index int) flowJSON { return d["stages"].([]any)[index].(flowJSON) }
func flowGateAt(d flowJSON, index int) flowJSON  { return flowStageAt(d, index)["gate"].(flowJSON) }

func (p *flowProbe) confirm(d flowJSON, index int) flowWrite {
	g := flowGateAt(d, index)
	return flowWrite{"L", "gate.confirm", fmt.Sprint("/gates/", g["gate_id"], "/confirm"), fmt.Sprint("G", g["version"]), flowJSON{"gate_id": g["gate_id"]}, flowJSON{"lead_term": p.terms["L"], "generation": g["generation"], "plan_revision": d["plan_revision"]}}
}

func (p *flowProbe) control(d flowJSON, op string, index int) flowWrite {
	return flowWrite{"L", "flow." + op, "/flows/" + p.flow + "/" + op, fmt.Sprint("W", d["version"]), flowJSON{"flow_id": p.flow}, flowJSON{"lead_term": p.terms["L"], "generation": flowStageAt(d, index)["generation"], "plan_revision": d["plan_revision"]}}
}

func (p *flowProbe) question(d flowJSON, index int) flowWrite {
	s := flowStageAt(d, index)
	return flowWrite{"L", "flow.question", fmt.Sprint("/flows/", p.flow, "/stages/", s["stage_id"], "/questions"), fmt.Sprint("W", d["version"]), flowJSON{"flow_id": p.flow, "stage_id": s["stage_id"]}, flowJSON{
		"lead_term": p.terms["L"], "generation": s["generation"], "plan_revision": d["plan_revision"], "upstream_generation": flowStageAt(d, index-1)["generation"],
		"answer_term": p.terms["R1"], "question": "private-question-marker", "evidence": "hand-written-evidence",
		"options": []any{flowJSON{"label": "A", "input": flowJSON{"message": "private-decision-marker"}}, flowJSON{"label": "B", "input": flowJSON{"message": "unchosen-marker"}}}, "material_until": nil}}
}

func (p *flowProbe) answer(d flowJSON, index int, outcome string) flowWrite {
	g := flowGateAt(d, index)
	var choice any
	if outcome == "select" {
		choice = "A"
	}
	return flowWrite{"R1", "gate.answer", fmt.Sprint("/gates/", g["gate_id"], "/answer"), fmt.Sprint("G", g["version"]), flowJSON{"gate_id": g["gate_id"]}, flowJSON{"answer_term": p.terms["R1"], "outcome": outcome, "choice": choice, "note": "private-note-marker"}}
}

func (p *flowProbe) preview() flowWrite {
	return flowWrite{"L", "delivery.preview", p.root() + "/previews", p.rev(), flowJSON{"item_id": p.item}, flowJSON{"lead_term": p.terms["L"], "draft": flowJSON{"summary": "separate disclosure", "source_ref": nil, "findings": []any{flowJSON{"criterion_id": "K1", "result": "met", "evidence": "manual check", "evidence_ref": nil}}, "extensions": flowJSON{}}}}
}

func (p *flowProbe) submit(w flowWrite, r flowJSON) flowWrite {
	return flowWrite{"L", "delivery.submit", p.root() + "/deliveries", w.condition, w.target, flowJSON{"lead_term": p.terms["L"], "draft": w.input["draft"], "preview_id": r["preview_id"], "confirmation": r["confirmation"]}}
}

func (p *flowProbe) drive(index int) flowJSON {
	p.t.Helper()
	d := p.detail()
	run := flowStageAt(d, index)["run_id"]
	require.NotNil(p.t, run)
	p.count(1, "SELECT count(*) FROM workflow_runs WHERE id=$1 AND status='pending'", run)
	for j := 0; j < 20; j++ {
		claimed, err := p.engine.ClaimAndRunPendingWorkflow(p.ctx)
		require.NoError(p.t, err)
		require.True(p.t, claimed)
		var status string
		require.NoError(p.t, p.pool.QueryRow(p.ctx, "SELECT status FROM workflow_runs WHERE id=$1", run).Scan(&status))
		if status == "pending" {
			continue
		}
		require.Equal(p.t, "success", status)
		break
	}
	p.count(1, "SELECT count(*) FROM workflow_runs WHERE id=$1 AND status='success'", run)
	return p.detail()
}

func TestFlowHTTPAtomicConfirmationPrivacyAndManualDelivery(t *testing.T) {
	p := newFlowProbe(t)
	old := p.preview()
	oldSubmit := p.submit(old, p.write(old, 201))
	d := p.start(2)
	p.count(0, "SELECT count(*) FROM work_previews WHERE item_id=$1 AND used_at IS NULL", p.item)
	p.count(0, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", p.wf)
	p.write(oldSubmit, 409)
	p.write(p.create(1), 409)
	p.write(p.preview(), 409)
	p.write(p.question(d, 1), 409)
	p.get("outsider", p.root()+"/flows/"+p.flow, 404)
	p.get("R1", fmt.Sprint("/gates/", flowGateAt(d, 0)["gate_id"]), 404)
	for _, who := range []string{"O", "R1"} {
		minimal := p.get(who, p.root()+"/flows/"+p.flow, 200)
		require.Equal(t, true, minimal["blocked"])
		require.NotContains(t, minimal, "stages")
		require.NotContains(t, minimal, "session_id")
	}
	w := p.confirm(d, 0)
	key := p.check("confirm issue", p.ticket(w), 201)["key"].(string)
	both := make(chan flowResult, 2)
	for n := 0; n < 2; n++ {
		go func() { both <- p.send(n, w, key) }()
	}
	first := p.check("first", <-both, 200)
	second := p.check("second", <-both, 200)
	require.NotEqual(t, first["replayed"], second["replayed"])
	require.Equal(t, first["result"], second["result"])
	p.count(1, "SELECT count(*) FROM work_launches l JOIN workflow_runs r ON r.id=l.engine_id AND r.id=l.run_id JOIN workflow_private_runs k ON k.run_id=r.id WHERE l.flow_id=$1 AND l.state='bound'", p.flow)
	p.count(1, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", p.wf)
	p.write(p.preview(), 409)
	d = p.drive(0)
	require.Equal(t, "planning", d["status"])
	q := p.question(d, 1)
	q.input["upstream_generation"] = 41
	p.write(q, 409)
	p.write(p.question(d, 1), 201)
	d = p.detail()
	require.Equal(t, "waiting_decision", d["status"])
	p.write(p.preview(), 409)
	g := flowGateAt(d, 1)
	require.Equal(t, false, g["send_note"])
	p.get("O", fmt.Sprint("/gates/", g["gate_id"]), 404)
	require.Empty(t, p.get("O", "/gates?view=mine", 200)["items"])
	require.Len(t, p.get("R1", "/gates?view=mine", 200)["items"], 1)
	wrong := p.answer(d, 1, "select")
	wrong.actor = "O"
	p.write(wrong, 404)
	p.write(p.answer(d, 1, "supplement"), 200)
	d = p.detail()
	require.Equal(t, "planning", d["status"])
	p.write(p.question(d, 1), 201)
	d = p.detail()
	require.NotEqual(t, g["gate_id"], flowGateAt(d, 1)["gate_id"])
	require.EqualValues(t, 2, flowGateAt(d, 1)["round"])
	p.write(p.control(d, "pause", 1), 200)
	p.write(p.answer(d, 1, "select"), 200)
	d = p.detail()
	require.Equal(t, true, d["paused"])
	require.Equal(t, "ready_for_executor", d["status"])
	p.write(p.confirm(d, 1), 409)
	p.write(p.preview(), 409)
	p.write(p.control(d, "resume", 1), 200)
	d = p.detail()
	require.Equal(t, "private-note-marker", flowGateAt(d, 1)["note"])
	p.write(p.confirm(d, 1), 200)
	d = p.drive(1)
	require.Equal(t, "completed", d["status"])
	require.Equal(t, false, d["blocked"])
	p.count(0, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", p.item)
	p.count(0, "SELECT count(*) FROM work_session_turns WHERE session_id=$1", p.session)
	p.count(0, `SELECT count(*) FROM work_run_origins WHERE run_id IN (SELECT run_id FROM workflow_step_launches WHERE workflow_run_id IN (SELECT engine_id FROM work_launches WHERE flow_id=$1))`, p.flow)
	p.mu.Lock()
	delivered := append([]string(nil), p.received...)
	p.mu.Unlock()
	require.Len(t, delivered, 2)
	require.Contains(t, delivered[1], "private-decision-marker")
	for _, excluded := range []string{"private-note-marker", "private-plan-1", "hand-written-evidence", "private-question-marker", "private-derived-marker", "unchosen-marker"} {
		require.NotContains(t, delivered[1], excluded)
	}
	var child string
	require.NoError(t, p.pool.QueryRow(p.ctx, "SELECT run_id::text FROM workflow_step_launches WHERE workflow_run_id=$1", flowStageAt(d, 1)["run_id"]).Scan(&child))
	for _, q := range []string{
		"INSERT INTO run_delegations(parent_run_id,child_run_id,caller_agent_id,reason) VALUES($1,gen_random_uuid(),$2,'attempt')",
		"INSERT INTO run_mcp_tool_calls(parent_run_id,run_id,parent_attempt_id,binding_id) VALUES($1,gen_random_uuid(),gen_random_uuid(),$2)",
		`INSERT INTO runs(replay_of_run_id,agent_id,user_id,input,status,cost_cents,platform_fee_cents,creator_revenue_cents,
        idempotency_key_hash,idempotency_fingerprint,request_metadata,connection_mode_snapshot,endpoint_idempotency_snapshot,
        max_offer_count,max_attempts,dispatch_deadline_at,run_deadline_at)
        SELECT $1,$2,user_id,input,'running',0,0,0,sha256(uuid_send(gen_random_uuid())),idempotency_fingerprint,'{}',
        connection_mode_snapshot,endpoint_idempotency_snapshot,1,1,clock_timestamp()+interval '1 minute',clock_timestamp()+interval '2 minutes'
        FROM runs WHERE id=$1`,
		"INSERT INTO a2a_context_mappings(run_id,agent_id,root_context_id,user_id) SELECT id,$2,'expandable',user_id FROM runs WHERE id=$1",
	} {
		_, err := p.pool.Exec(p.ctx, q, child, p.agent)
		require.ErrorContains(t, err, "private workflow")
	}
	preview := p.preview()
	sent := p.write(p.submit(preview, p.write(preview, 201)), 201)
	p.write(p.confirm(d, 1), 409)
	path := fmt.Sprint(p.root(), "/reviews/", sent["review_id"])
	base := p.get("R1", path, 200)
	p.write(flowWrite{"R1", "review.decide", path + "/decision", base["revision"].(string), flowJSON{"item_id": p.item, "review_id": sent["review_id"]}, flowJSON{"base": base["base"], "decision": flowJSON{"outcome": "changes_requested", "criterion_ids": []any{"K1"}, "reason": "repeat review"}}}, 200)
	p.write(p.confirm(d, 1), 409)
	retry := p.control(d, "retry", 0)
	retry.input["stage_id"] = flowStageAt(d, 0)["stage_id"]
	retry.input["stages"] = p.draft(2)
	p.write(retry, 409)
	p.count(2, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", p.wf)
}

func TestFlowHTTPThreeStageReplanAndStrictGeneration(t *testing.T) {
	p := newFlowProbe(t)
	d := p.start(3)
	p.write(p.confirm(d, 0), 200)
	d = p.drive(0)
	var outdated flowWrite
	for j := 1; j < 3; j++ {
		p.write(p.question(d, j), 201)
		d = p.detail()
		p.write(p.answer(d, j, "select"), 200)
		d = p.detail()
		outdated = p.confirm(d, j)
		p.write(outdated, 200)
		running := p.detail()
		retry := p.control(running, "retry", 0)
		retry.input["stage_id"] = flowStageAt(d, 0)["stage_id"]
		retry.input["stages"] = p.draft(3)
		p.write(retry, 409)
		d = p.drive(j)
	}
	require.Equal(t, "completed", d["status"])
	retry := p.control(d, "retry", 0)
	retry.input["stage_id"] = flowStageAt(d, 0)["stage_id"]
	updated := p.draft(3)
	updated[0].(flowJSON)["input"] = flowJSON{"message": "different generation"}
	retry.input["stages"] = updated
	p.write(retry, 200)
	p.write(outdated, 409)
	fresh := p.detail()
	require.EqualValues(t, 2, fresh["plan_revision"])
	for j := 0; j < 3; j++ {
		prior, newStage := flowStageAt(d, j), flowStageAt(fresh, j)
		require.NotEqual(t, prior["stage_id"], newStage["stage_id"])
		require.EqualValues(t, 2, newStage["generation"])
		require.Nil(t, newStage["run_id"])
		if j != 0 {
			require.Nil(t, newStage["gate"])
		}
	}
	p.count(3, "SELECT count(*) FROM work_stages WHERE flow_id=$1 AND NOT is_current AND run_id IS NOT NULL", p.flow)
	p.write(p.confirm(fresh, 0), 200)
	fresh = p.drive(0)
	require.Equal(t, "planning", fresh["status"])
	p.write(p.question(fresh, 1), 201)
	p.write(p.answer(p.detail(), 1, "reject"), 200)
	require.Equal(t, "stopped", p.detail()["status"])
	p.count(4, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", p.wf)
	p.count(2, "SELECT count(*) FROM work_launches WHERE flow_id=$1 AND state='sealed'", p.flow)
}

func TestFlowHTTPLostResponseStopsOnlyBoundExecution(t *testing.T) {
	for _, scope := range []string{"flow", "item"} {
		t.Run(scope, func(t *testing.T) {
			p := newFlowProbe(t)
			d := p.start(2)
			w := p.confirm(d, 0)
			key := p.check("confirm issue", p.ticket(w), 201)["key"].(string)
			require.Equal(t, 200, p.send(1, w, key).code)
			d = p.detail()
			run := flowStageAt(d, 0)["run_id"]
			independent := uuid.NewString()
			p.exec("INSERT INTO workflow_runs(id,workflow_id,user_id,workflow_version_id,status,max_attempts,input) VALUES($1,$2,$3,$4,'pending',1,'{}')", independent, p.wf, p.users["L"], p.definition)
			if scope == "flow" {
				p.write(p.control(d, "cancel", 0), 200)
			} else {
				p.write(flowWrite{"O", "item.cancel", p.root() + "/cancel", p.rev(), flowJSON{"item_id": p.item}, flowJSON{"owner_term": p.terms["O"], "reason_code": "changed_scope"}}, 200)
			}
			p.count(1, "SELECT count(*) FROM workflow_run_cancellations WHERE workflow_run_id=$1", run)
			p.count(1, "SELECT count(*) FROM workflow_runs WHERE id=$1 AND status='canceled'", run)
			p.count(1, "SELECT count(*) FROM workflow_runs WHERE id=$1 AND status='pending'", independent)
			p.count(1, "SELECT count(*) FROM work_stops s JOIN work_launches l ON l.id=s.launch_id WHERE l.flow_id=$1 AND l.ordinal=2 AND s.status='absent'", p.flow)
			p.count(1, "SELECT count(*) FROM work_launches WHERE flow_id=$1 AND state='bound'", p.flow)
			p.count(0, "SELECT count(*) FROM workflow_run_cancellations WHERE workflow_run_id=$1", independent)
			p.exec("UPDATE workflow_run_cancellations SET updated_at=clock_timestamp()-interval '10 seconds' WHERE workflow_run_id=$1", run)
			_, err := p.engine.ReconcileWorkflowCancellations(p.ctx, 100)
			require.NoError(t, err)
			p.exec("UPDATE workflow_runs SET status='canceled',finished_at=clock_timestamp() WHERE id=$1", independent)
			if scope == "flow" {
				require.Equal(t, "stopped", p.detail()["status"])
				p.write(p.preview(), 201)
			}
		})
	}
}

func TestFlowHTTPRevokeMemberOrSeatNoRevival(t *testing.T) {
	for _, basis := range []string{"session", "term"} {
		t.Run(basis, func(t *testing.T) {
			p := newFlowProbe(t)
			d := p.start(2)
			p.write(p.confirm(d, 0), 200)
			d = p.drive(0)
			p.write(p.question(d, 1), 201)
			d = p.detail()
			w := p.answer(d, 1, "select")
			key := p.check("answer ticket", p.ticket(w), 201)["key"].(string)
			if basis == "session" {
				p.write(flowWrite{"R1", "session.leave", "/session-invitations/" + p.member + "/leave", "G3", flowJSON{"member_id": p.member}, flowJSON{}}, 200)
				p.count(1, "SELECT count(*) FROM work_gates WHERE id=$1 AND status='closed'", flowGateAt(d, 1)["gate_id"])
				p.count(1, "SELECT count(*) FROM work_flows WHERE id=$1 AND status='stopped'", p.flow)
				p.join()
				p.count(1, "SELECT count(*) FROM work_terms WHERE id=$1 AND ended_at IS NULL", p.terms["R1"])
			} else {
				p.write(flowWrite{"R1", "term.end", p.root() + "/terms/" + p.terms["R1"] + "/end", "T1", flowJSON{"item_id": p.item, "term_id": p.terms["R1"]}, flowJSON{"actor_term": p.terms["R1"], "reason_code": "leave"}}, 200)
				p.count(1, "SELECT count(*) FROM work_session_members WHERE id=$1 AND status='active'", p.member)
			}
			require.Contains(t, []int{404, 409, 410}, p.send(0, w, key).code)
			p.get("R1", fmt.Sprint("/gates/", flowGateAt(d, 1)["gate_id"]), 404)
			require.Empty(t, p.get("R1", "/gates?view=mine", 200)["items"])
			p.get("L", p.root()+"/flows", 200)
			p.count(0, "SELECT count(*) FROM work_gates WHERE id=$1 AND status IN ('pending','answered')", flowGateAt(d, 1)["gate_id"])
		})
	}
}

func TestFlowHTTPAdmissionRollbackAndVersionChange(t *testing.T) {
	p := newFlowProbe(t)
	bad := p.create(1)
	bad.actor = "O"
	p.write(bad, 404)
	bad = p.create(1)
	bad.input["session_id"] = uuid.NewString()
	p.write(bad, 404)
	bad = p.create(1)
	bad.input["stages"].([]any)[0].(flowJSON)["run_id"] = uuid.NewString()
	p.write(bad, 422)
	d := p.start(1)
	w := p.confirm(d, 0)
	p.exec("UPDATE workflow_admission SET state='draining' WHERE singleton")
	t.Cleanup(func() {
		_, _ = p.pool.Exec(context.Background(), "UPDATE workflow_admission SET state='open' WHERE singleton")
	})
	p.write(w, 409)
	p.exec("UPDATE workflow_admission SET state='open' WHERE singleton")
	p.count(1, "SELECT count(*) FROM work_launches WHERE flow_id=$1 AND state='reserved'", p.flow)
	p.count(0, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", p.wf)
	p.count(1, "SELECT count(*) FROM work_gates WHERE id=$1 AND status='answered'", flowGateAt(d, 0)["gate_id"])
	_, err := p.engine.UpdateWorkflow(p.ctx, uuid.MustParse(p.users["L"]), uuid.MustParse(p.wf), 1, &workflow.UpdateWorkflowRequest{Name: "v2", Nodes: []workflow.WorkflowNodeRequest{{Key: "worker", AgentID: uuid.MustParse(p.agent)}}})
	require.NoError(t, err)
	p.write(w, 409)
	d = p.detail()
	require.Equal(t, "needs_replan", d["status"])
	require.EqualValues(t, 2, flowStageAt(d, 0)["current_version"])
	p.write(p.control(d, "cancel", 0), 200)
	p.count(1, "SELECT count(*) FROM work_launches WHERE flow_id=$1 AND state='sealed'", p.flow)
	p.count(0, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", p.wf)
}

func TestFlowHTTPStopWaitsForActiveChild(t *testing.T) {
	p := newFlowProbe(t)
	p.exec("INSERT INTO delivery_targets(user_id,name,type,config,secret,is_default) VALUES($1,'ordinary','webhook','{}','synthetic',true)", p.users["L"])
	d := p.start(2)
	p.write(p.confirm(d, 0), 200)
	d = p.detail()
	key := flowStageAt(d, 0)["run_id"]
	p.mu.Lock()
	p.started = make(chan struct{}, 1)
	p.release = make(chan struct{})
	p.mu.Unlock()
	defer close(p.release)
	done := make(chan error, 1)
	go func() { _, err := p.engine.ClaimAndRunPendingWorkflow(p.ctx); done <- err }()
	select {
	case <-p.started:
	case err := <-done:
		t.Fatalf("engine returned before executing child: %v", err)
	case <-time.After(8 * time.Second):
		t.Fatal("no child started")
	}
	p.count(1, "SELECT count(*) FROM workflow_private_children WHERE workflow_run_id=$1", key)
	result := p.write(p.control(d, "cancel", 0), 200)
	require.Contains(t, []string{"stopping", "reconciling"}, result["status"])
	p.count(1, `SELECT count(*) FROM work_stops s JOIN work_launches l ON l.id=s.launch_id JOIN workflow_private_children b ON b.workflow_run_id=l.run_id AND b.run_id=s.child_run_id JOIN run_cancellations r ON r.run_id=b.run_id WHERE l.flow_id=$1`, p.flow)
	select {
	case <-done:
	case <-time.After(8 * time.Second):
		t.Fatal("canceled workflow worker did not leave")
	}
	require.Eventually(t, func() bool {
		var stopped bool
		err := p.pool.QueryRow(p.ctx, "SELECT c.state='stopped' FROM run_cancellations c JOIN workflow_private_children x ON x.run_id=c.run_id WHERE x.workflow_run_id=$1", key).Scan(&stopped)
		return err == nil && stopped
	}, 8*time.Second, 25*time.Millisecond)
	p.exec("UPDATE workflow_run_cancellations SET updated_at=clock_timestamp()-interval '10 seconds' WHERE workflow_run_id=$1", key)
	_, err := p.engine.ReconcileWorkflowCancellations(p.ctx, 100)
	require.NoError(t, err)
	p.count(0, "SELECT count(*) FROM run_effect_outbox e JOIN workflow_private_children k ON k.run_id=e.run_id WHERE k.workflow_run_id=$1", key)
	require.Equal(t, "stopped", p.detail()["status"])
	p.count(1, "SELECT count(*) FROM work_stops s JOIN work_launches l ON l.id=s.launch_id WHERE l.flow_id=$1 AND s.child_run_id IS NOT NULL AND s.status='stopped'", p.flow)
	p.count(0, "SELECT count(*) FROM work_gates g JOIN work_stages s ON s.id=g.stage_id WHERE s.flow_id=$1 AND s.ordinal=2", p.flow)
}

func TestFlowHTTPRevocationBeforeWorkerForbidsDispatch(t *testing.T) {
	p := newFlowProbe(t)
	d := p.start(1)
	p.write(p.confirm(d, 0), 200)
	d = p.detail()
	key := flowStageAt(d, 0)["run_id"]
	p.exec("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", p.users["O"])
	p.exec("UPDATE users SET disabled_at=NULL WHERE id=$1", p.users["O"])
	p.count(1, "SELECT count(*) FROM workflow_private_runs WHERE run_id=$1 AND NOT allowed", key)
	p.count(1, "SELECT count(*) FROM work_flow_interrupts WHERE flow_id=$1", p.flow)
	_, _ = p.engine.ClaimAndRunPendingWorkflow(p.ctx)
	p.count(0, "SELECT count(*) FROM workflow_private_children WHERE workflow_run_id=$1", key)
	p.mu.Lock()
	defer p.mu.Unlock()
	require.Empty(t, p.received)
}

func TestFlowHTTPPrivateExecutionCannotEnterOrdinaryHistoryOrTargets(t *testing.T) {
	p := newFlowProbe(t)
	p.exec("INSERT INTO delivery_targets(user_id,name,type,config,secret,is_default) VALUES($1,'ordinary','webhook','{}','synthetic',true)", p.users["L"])
	d := p.start(1)
	p.write(p.confirm(d, 0), 200)
	d = p.drive(0)
	require.Equal(t, "completed", d["status"])
	top := flowStageAt(d, 0)["run_id"].(string)
	var child string
	require.NoError(t, p.pool.QueryRow(p.ctx, "SELECT run_id::text FROM workflow_private_children WHERE workflow_run_id=$1", top).Scan(&child))
	p.count(0, "SELECT count(*) FROM run_effect_outbox WHERE run_id=$1", child)
	owner := uuid.MustParse(p.users["L"])
	_, err := p.engine.GetWorkflowRun(p.ctx, owner, uuid.MustParse(top))
	require.Error(t, err)
	history, err := p.engine.ListWorkflowRunsPage(p.ctx, owner, uuid.MustParse(p.wf), "private-derived-marker", "", "created_desc", 1, 20)
	require.NoError(t, err)
	require.Empty(t, history.Items)
	require.Zero(t, history.Total)
	for _, path := range []string{"/workflow-runs/" + top, "/runs/" + child, "/runs/" + child + "/events", "/runs/" + child + "/messages", "/runs/" + child + "/artifacts", "/runs/" + child + "/conversation-runs", "/runs/" + child + "/deliver", "/runs/" + child + "/deliveries"} {
		method := http.MethodGet
		if path == "/runs/"+child+"/deliver" {
			method = http.MethodPost
		}
		req := httptest.NewRequest(method, "/api/v1"+path, nil)
		req.Header.Set("Authorization", "Bearer "+p.tokens["L"])
		rec := httptest.NewRecorder()
		p.api[1].ServeHTTP(rec, req)
		require.Equal(t, 404, rec.Code, path)
		require.NotContains(t, rec.Body.String(), "private-derived-marker")
		require.NotContains(t, rec.Body.String(), "private-plan-0")
	}
	p.count(0, "SELECT count(*) FROM run_deliveries WHERE run_id=$1", child)
	t.Run("isolated runtime root", func(t *testing.T) {
		tx, err := p.pool.Begin(t.Context())
		require.NoError(t, err)
		defer tx.Rollback(context.Background())
		_, err = tx.Exec(t.Context(), `INSERT INTO a2a_context_mappings (run_id,user_id,agent_id,protocol_context_id,protocol_task_id,root_context_id,target_agent_id)
			SELECT id,user_id,agent_id,'ctx-'||id::text,id::text,'ctx-'||id::text,agent_id FROM runs WHERE id=$1`, child)
		require.NoError(t, err)
		for _, change := range []string{"root_context_id='other'", "parent_task_id='other'", "reference_task_ids=ARRAY['other']", "protocol_task_id='other'", "target_agent_id=gen_random_uuid()"} {
			sub, err := tx.Begin(t.Context())
			require.NoError(t, err)
			_, err = sub.Exec(t.Context(), "UPDATE a2a_context_mappings SET "+change+" WHERE run_id=$1", child)
			require.ErrorContains(t, err, "private workflow root required")
			require.NoError(t, sub.Rollback(t.Context()))
		}
	})
	for _, table := range []string{"run_deliveries", "webhook_deliveries", "task_callback_subscriptions", "run_effect_outbox"} {
		t.Run(table, func(t *testing.T) {
			tx, err := p.pool.Begin(t.Context())
			require.NoError(t, err)
			defer tx.Rollback(context.Background())
			_, err = tx.Exec(t.Context(), "INSERT INTO "+table+"(run_id) VALUES($1)", child)
			require.ErrorContains(t, err, "private workflow route forbidden")
		})
	}
	displayed, err := json.Marshal(flowStageAt(d, 0)["output"])
	require.NoError(t, err)
	require.Contains(t, string(displayed), "private-derived-marker")
	p.get("R1", p.root()+"/flows/"+p.flow, 404)
	p.count(0, "SELECT count(*) FROM work_session_events WHERE session_id=$1 AND kind IN ('turn','finished','activity')", p.session)
}

func TestFlowHTTPMaterialExpiryAndStaleSeatWhilePaused(t *testing.T) {
	p := newFlowProbe(t)
	d := p.start(2)
	p.write(p.confirm(d, 0), 200)
	d = p.drive(0)
	q := p.question(d, 1)
	var until time.Time
	require.NoError(t, p.pool.QueryRow(p.ctx, "SELECT clock_timestamp()+interval '2 seconds'").Scan(&until))
	q.input["material_until"] = until.Format(time.RFC3339Nano)
	p.write(q, 201)
	d = p.detail()
	p.write(p.control(d, "pause", 1), 200)
	p.write(p.answer(d, 1, "select"), 200)
	d = p.detail()
	g := flowGateAt(d, 1)
	for _, field := range []string{"confirm_by", "answer_by", "material_until"} {
		got, err := time.Parse(time.RFC3339Nano, g[field].(string))
		require.NoError(t, err)
		require.True(t, until.Equal(got))
	}
	p.exec("SELECT pg_sleep(GREATEST(EXTRACT(EPOCH FROM $1::timestamptz-clock_timestamp()),0))", until)
	p.write(p.confirm(d, 1), 410)
	p.write(p.control(d, "resume", 1), 410)
	p.get("R1", fmt.Sprint("/gates/", g["gate_id"]), 404)
	d = p.detail()
	require.Equal(t, "stopped", d["status"])
	p.count(1, "SELECT count(*) FROM work_gates WHERE id=$1 AND status='expired' AND consumed_at IS NULL", g["gate_id"])
	p.count(1, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", p.wf)
}

func TestFlowHTTPSubmissionFailureRollsBackGateRunAndReceipt(t *testing.T) {
	p := newFlowProbe(t)
	d := p.start(1)
	g := flowGateAt(d, 0)
	w := p.confirm(d, 0)
	ticket := p.check("confirm issue", p.ticket(w), 201)
	key := ticket["key"].(string)
	var launch string
	require.NoError(t, p.pool.QueryRow(p.ctx, "SELECT engine_id::text FROM work_launches WHERE flow_id=$1", p.flow).Scan(&launch))
	testID := "flow_receipt_" + uuid.NewString()[:8]
	p.exec("CREATE FUNCTION " + testID + "() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'forced rollback'; END; $$")
	p.exec("CREATE TRIGGER " + testID + " BEFORE UPDATE OF state ON work_operations FOR EACH ROW WHEN (NEW.op_ref='" + ticket["op_ref"].(string) + "'::uuid AND NEW.state='committed') EXECUTE FUNCTION " + testID + "()")
	cleanup := func() {
		_, _ = p.pool.Exec(context.Background(), "DROP TRIGGER IF EXISTS "+testID+" ON work_operations; DROP FUNCTION IF EXISTS "+testID+"()")
	}
	t.Cleanup(cleanup)
	p.check("forcing a rollback", p.send(1, w, key), 503)
	p.count(0, "SELECT count(*) FROM workflow_runs WHERE id=$1", launch)
	p.count(1, "SELECT count(*) FROM work_launches WHERE engine_id=$1 AND state='reserved'", launch)
	p.count(1, "SELECT count(*) FROM work_gates WHERE id=$1 AND status='answered' AND consumed_at IS NULL", g["gate_id"])
	p.count(1, "SELECT count(*) FROM work_operations WHERE op_ref=$1 AND state='open'", ticket["op_ref"])
	cleanup()
	p.check("settle", p.request(1, "L", fmt.Sprint("/operations/", ticket["op_ref"], "/settle"), "", "", flowJSON{}), 200)
	require.NotEqual(t, 200, p.send(0, w, key).code)
	p.write(w, 200)
	p.count(1, "SELECT count(*) FROM workflow_runs WHERE id=$1 AND status='pending'", launch)
	d = p.drive(0)
	require.Equal(t, "completed", d["status"])
}

func TestFlowHTTPFailureClosesUnstartedKeysWithoutDeliveryEffects(t *testing.T) {
	p := newFlowProbe(t)
	p.exec("INSERT INTO delivery_targets(user_id,name,type,config,secret,is_default) VALUES($1,'ordinary','webhook','{}','synthetic',true)", p.users["L"])
	p.mu.Lock()
	p.failure = true
	p.mu.Unlock()
	d := p.start(2)
	p.write(p.confirm(d, 0), 200)
	key := flowStageAt(p.detail(), 0)["run_id"]
	claimed, err := p.engine.ClaimAndRunPendingWorkflow(p.ctx)
	require.NoError(t, err)
	require.True(t, claimed)
	p.count(1, "SELECT count(*) FROM workflow_runs WHERE id=$1 AND status='failed'", key)
	p.count(0, "SELECT count(*) FROM run_effect_outbox e JOIN workflow_private_children k ON k.run_id=e.run_id WHERE k.workflow_run_id=$1", key)
	require.Equal(t, "failed_final", p.detail()["status"])
	p.count(1, "SELECT count(*) FROM work_launches WHERE flow_id=$1 AND ordinal=2 AND state='sealed'", p.flow)
	p.write(p.preview(), 201)
}

func TestFlowHTTPGrantCannotFollowTargetPolicyChange(t *testing.T) {
	for _, at := range []string{"confirmation", "dispatch"} {
		t.Run(at, func(t *testing.T) {
			p := newFlowProbe(t)
			p.exec(`INSERT INTO agent_capabilities(agent_id,input_schema,output_schema) VALUES($1,'{"type":"object"}','{"type":"object"}')
                ON CONFLICT(agent_id) DO UPDATE SET input_schema=EXCLUDED.input_schema,output_schema=EXCLUDED.output_schema,version=agent_capabilities.version+1`, p.agent)
			d := p.start(1)
			approve := p.confirm(d, 0)
			if at == "dispatch" {
				p.write(approve, 200)
			}
			p.exec(`UPDATE agent_capabilities SET version=version+1,output_schema='{"type":"object","properties":{"private":{"type":"string"}}}' WHERE agent_id=$1`, p.agent)
			if at == "confirmation" {
				p.write(approve, 409)
				require.Equal(t, "needs_replan", p.detail()["status"])
				p.count(0, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", p.wf)
				p.count(1, "SELECT count(*) FROM work_launches WHERE flow_id=$1 AND state='sealed'", p.flow)
			} else {
				claimed, err := p.engine.ClaimAndRunPendingWorkflow(p.ctx)
				require.NoError(t, err)
				require.True(t, claimed)
				p.count(0, "SELECT count(*) FROM runs WHERE agent_id=$1", p.agent)
				p.count(1, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1 AND status='failed'", p.wf)
			}
			p.mu.Lock()
			defer p.mu.Unlock()
			require.Empty(t, p.received)
		})
	}
}

func TestFlowHTTPAnsweredBeforeCutoffMayLaunchAfterAnswerDeadline(t *testing.T) {
	p := newFlowProbe(t)
	d := p.start(2)
	p.write(p.confirm(d, 0), 200)
	d = p.drive(0)
	deadline := collaboration.FlowQuestionAtLimitForTest(t, p.pool, p.item, p.flow, p.member, p.question(d, 1).input)
	d = p.detail()
	p.write(p.answer(d, 1, "select"), 200)
	g := flowGateAt(d, 1)
	p.count(1, "SELECT count(*) FROM work_gates WHERE id=$1 AND answered_at<answer_by AND confirm_by=answered_at+interval '24 hours' AND answer_by=$2", g["gate_id"], deadline)
	p.exec("SELECT pg_sleep(GREATEST(EXTRACT(EPOCH FROM $1::timestamptz-clock_timestamp()),0))", deadline)
	d = p.detail()
	require.Equal(t, "answered", flowGateAt(d, 1)["status"])
	p.write(p.confirm(d, 1), 200)
	p.count(1, "SELECT count(*) FROM work_gates WHERE id=$1 AND status='consumed' AND consumed_at>=answer_by AND consumed_at<confirm_by", g["gate_id"])
	require.Equal(t, "completed", p.drive(1)["status"])
}

func TestFlowHTTPDeadlineCrossedWhileWaitingForDefinition(t *testing.T) {
	for _, step := range []string{"read", "answer", "confirm"} {
		t.Run(step, func(t *testing.T) {
			p := newFlowProbe(t)
			d := p.start(2)
			p.write(p.confirm(d, 0), 200)
			d = p.drive(0)
			q := p.question(d, 1)
			var end time.Time
			require.NoError(t, p.pool.QueryRow(p.ctx, "SELECT clock_timestamp()+interval '2 seconds'").Scan(&end))
			q.input["material_until"] = end.Format(time.RFC3339Nano)
			p.write(q, 201)
			d = p.detail()
			w := p.answer(d, 1, "select")
			if step == "confirm" {
				p.write(w, 200)
				d = p.detail()
				w = p.confirm(d, 1)
			}
			gate := flowGateAt(d, 1)["gate_id"]
			key := ""
			if step != "read" {
				key = p.check("issue before lock", p.ticket(w), 201)["key"].(string)
			}
			tx, err := p.pool.Begin(p.ctx)
			require.NoError(t, err)
			defer tx.Rollback(context.Background())
			var blocker int32
			require.NoError(t, tx.QueryRow(p.ctx, "SELECT pg_backend_pid() FROM workflows WHERE id=$1 FOR UPDATE", p.wf).Scan(&blocker))
			result := make(chan flowResult, 1)
			go func() {
				if step == "read" {
					result <- p.request(1, "R1", fmt.Sprint("/gates/", gate), "", "", nil)
					return
				}
				result <- p.send(1, w, key)
			}()
			require.Eventually(t, func() bool {
				var waiting bool
				return p.pool.QueryRow(p.ctx, `SELECT EXISTS(SELECT FROM pg_stat_activity WHERE datname=current_database() AND $1=ANY(pg_blocking_pids(pid)))`, blocker).Scan(&waiting) == nil && waiting
			}, time.Second, 10*time.Millisecond)
			p.exec("SELECT pg_sleep(GREATEST(EXTRACT(EPOCH FROM $1::timestamptz-clock_timestamp()),0))", end)
			require.NoError(t, tx.Commit(p.ctx))
			want := 410
			if step == "read" {
				want = 404
			}
			select {
			case got := <-result:
				p.check(step, got, want)
			case <-time.After(8 * time.Second):
				t.Fatal("definition lock was not released")
			}
			p.count(1, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", p.wf)
			p.count(0, "SELECT count(*) FROM work_gates WHERE id=$1 AND consumed_at IS NOT NULL", gate)
			require.Equal(t, "stopped", p.detail()["status"])
		})
	}
}

func TestFlowHTTPChangedDefinitionRejectsPendingAnswer(t *testing.T) {
	p := newFlowProbe(t)
	d := p.start(2)
	p.write(p.confirm(d, 0), 200)
	d = p.drive(0)
	p.write(p.question(d, 1), 201)
	d = p.detail()
	w := p.answer(d, 1, "select")
	key := p.check("original answer", p.ticket(w), 201)["key"].(string)
	_, err := p.engine.UpdateWorkflow(p.ctx, uuid.MustParse(p.users["L"]), uuid.MustParse(p.wf), 1, &workflow.UpdateWorkflowRequest{Name: "revised", Nodes: []workflow.WorkflowNodeRequest{{Key: "worker", AgentID: uuid.MustParse(p.agent)}}})
	require.NoError(t, err)
	p.check("stale answer", p.send(1, w, key), 409)
	p.count(0, "SELECT count(*) FROM work_gates WHERE id=$1 AND answered_at IS NOT NULL", flowGateAt(d, 1)["gate_id"])
	require.Equal(t, "needs_replan", p.detail()["status"])
	require.Empty(t, p.get("R1", "/gates?view=mine", 200)["items"])
}

func TestFlowHTTPStoppedStageRequiresManualDeliveryAndReview(t *testing.T) {
	p := newFlowProbe(t)
	d := p.start(1)
	confirm := p.confirm(d, 0)
	stopped := p.write(p.control(d, "cancel", 0), 200)
	require.Equal(t, "stopped", stopped["status"])
	p.count(0, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", p.item)
	preview := p.preview()
	sent := p.write(p.submit(preview, p.write(preview, 201)), 201)
	path := fmt.Sprint(p.root(), "/reviews/", sent["review_id"])
	base := p.get("R1", path, 200)
	p.write(flowWrite{"R1", "review.decide", path + "/decision", base["revision"].(string), flowJSON{"item_id": p.item, "review_id": sent["review_id"]}, flowJSON{"base": base["base"], "decision": flowJSON{"outcome": "accepted", "criterion_ids": []any{"K1"}, "reason": nil}}}, 200)
	p.count(1, "SELECT count(*) FROM work_items WHERE id=$1 AND state='accepted'", p.item)
	p.write(confirm, 409)
	p.write(p.create(1), 409)
	p.count(0, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", p.wf)
	p.count(1, "SELECT count(*) FROM work_launches WHERE flow_id=$1 AND state='sealed' AND run_id IS NULL", p.flow)
}

func TestFlowHTTPLateLaunchMustMatchOriginalInputAndDeployment(t *testing.T) {
	for _, valid := range []bool{true, false} {
		t.Run(fmt.Sprint("matching_", valid), func(t *testing.T) {
			p := newFlowProbe(t)
			p.start(1)
			engine := collaboration.FlowUnmappedLaunchForTest(t, p.pool, p.flow, valid)
			d := p.detail()
			require.Equal(t, "reconciling", d["status"])
			p.write(p.preview(), 409)
			p.write(p.create(1), 409)
			retry := p.control(d, "retry", 0)
			retry.input["stage_id"] = flowStageAt(d, 0)["stage_id"]
			retry.input["stages"] = p.draft(1)
			p.write(retry, 409)
			p.write(p.control(d, "cancel", 0), 200)
			d = p.detail()
			require.Equal(t, "reconciling", d["status"])
			require.Nil(t, flowStageAt(d, 0)["run_id"])
			p.count(1, "SELECT count(*) FROM work_stops k JOIN work_launches l ON k.launch_id=l.id WHERE l.engine_id=$1 AND k.status='unknown'", engine)
			p.exec(`INSERT INTO workflow_runs(id,user_id,workflow_id,workflow_version_id,status,max_attempts,input)
                SELECT l.engine_id,t.user_id,s.workflow_id,s.definition_id,'pending',s.max_attempts,s.input FROM work_launches l JOIN work_stages s ON l.stage_id=s.id
                JOIN work_flows f ON f.id=l.flow_id JOIN work_terms t ON t.id=f.executor_term WHERE l.engine_id=$1`, engine)
			t.Cleanup(func() {
				_, _ = p.pool.Exec(context.Background(), "UPDATE workflow_runs SET status='failed' WHERE id=$1 AND status='pending'", engine)
			})
			require.Equal(t, "reconciling", p.detail()["status"])
			p.count(0, "SELECT count(*) FROM workflow_run_cancellations WHERE workflow_run_id=$1", engine)
			p.exec("INSERT INTO workflow_private_runs(run_id,allowed) VALUES($1,false)", engine)
			d = p.detail()
			if !valid {
				require.Equal(t, "reconciling", d["status"])
				p.count(1, "SELECT count(*) FROM workflow_runs WHERE id=$1 AND status='pending'", engine)
				p.count(0, "SELECT count(*) FROM workflow_run_cancellations WHERE workflow_run_id=$1", engine)
				p.write(p.preview(), 409)
				return
			}
			require.Equal(t, "stopping", d["status"])
			require.Equal(t, engine, flowStageAt(d, 0)["run_id"])
			p.write(p.preview(), 409)
			p.exec("UPDATE workflow_run_cancellations SET updated_at=clock_timestamp()-interval '10 seconds' WHERE workflow_run_id=$1", engine)
			_, err := p.engine.ReconcileWorkflowCancellations(p.ctx, 100)
			require.NoError(t, err)
			require.Equal(t, "stopped", p.detail()["status"])
			p.count(1, "SELECT count(*) FROM workflow_runs WHERE id=$1 AND status='canceled'", engine)
			p.count(1, "SELECT count(*) FROM work_stops k JOIN work_launches l ON k.launch_id=l.id WHERE l.engine_id=$1 AND k.status='stopped' AND l.state='bound'", engine)
			p.write(p.preview(), 201)
			require.Empty(t, p.received)
		})
	}
}

func TestFlowHTTPUnknownThenRunningAndSuccessfulResolvesOriginalObservation(t *testing.T) {
	p := newFlowProbe(t)
	d := p.start(1)
	p.write(p.confirm(d, 0), 200)
	d = p.detail()
	key := flowStageAt(d, 0)["run_id"]
	p.exec("DELETE FROM workflow_private_runs WHERE run_id=$1", key)
	require.Equal(t, "reconciling", p.detail()["status"])
	p.count(1, "SELECT count(*) FROM work_stops k JOIN work_launches l ON l.id=k.launch_id WHERE l.engine_id=$1 AND k.status='unknown'", key)
	p.write(p.preview(), 409)
	p.exec("INSERT INTO workflow_private_runs(run_id,targets) SELECT $1,jsonb_build_object(a.id,work_target_policy(a)) FROM agents a WHERE a.id=$2", key, p.agent)
	d = p.detail()
	require.Equal(t, "running", d["status"])
	p.write(p.control(d, "pause", 0), 200)
	d = p.drive(0)
	require.Equal(t, true, d["paused"])
	require.Equal(t, "running", d["status"])
	p.write(p.preview(), 409)
	p.write(p.control(d, "resume", 0), 200)
	require.Equal(t, "completed", p.detail()["status"])
	p.count(1, "SELECT count(*) FROM work_stops k JOIN work_launches l ON l.id=k.launch_id WHERE l.engine_id=$1 AND k.child_run_id IS NULL AND k.status='natural'", key)
	p.count(0, "SELECT count(*) FROM work_stops k JOIN work_launches l ON l.id=k.launch_id WHERE l.engine_id=$1 AND k.status NOT IN ('natural','stopped','absent')", key)
	p.write(p.preview(), 201)
}

func TestFlowHTTPPrivateTasksNeverEnterProtocolListsOrCallbacks(t *testing.T) {
	p := newFlowProbe(t)
	d := p.start(1)
	p.write(p.confirm(d, 0), 200)
	d = p.drive(0)
	var child string
	require.NoError(t, p.pool.QueryRow(p.ctx, "SELECT run_id::text FROM workflow_private_children WHERE workflow_run_id=$1", flowStageAt(d, 0)["run_id"]).Scan(&child))
	p.exec("UPDATE agents SET visibility='public' WHERE id=$1", p.agent)
	slug := "flow-" + p.agent[:12]
	path := "/a2a/agents/" + slug + "/tasks"
	ordinary, err := p.runtime.Run(p.ctx, uuid.MustParse(p.users["L"]), &runtime.RunRequest{AgentID: p.agent, Input: flowJSON{"message": "ordinary"}, IdempotencyKey: "personal-" + uuid.NewString(), CreationProtocol: "rest", CreationMethod: "runs.create"}, "api")
	require.NoError(t, err)
	require.Equal(t, "success", ordinary.Status)
	for _, tc := range []struct {
		suffix string
		code   int
		list   bool
	}{
		{"/runs/" + child + "/task-callbacks", 404, false},
		{"/runs/" + child + "/task-callbacks/deliveries", 404, false},
		{"/runs/" + ordinary.RunID + "/task-callbacks", 200, false},
		{path + "?version=1.0", 200, true},
		{path + "?version=1.0&historyLength=5&includeArtifacts=true", 200, true},
		{path + "/" + child + "?version=1.0", 404, false},
		{path + "/" + child + "/pushNotificationConfigs?version=1.0", 404, false},
		{path + "/" + ordinary.RunID + "?version=1.0", 200, false},
	} {
		t.Run(tc.suffix, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/v1"+tc.suffix, nil)
			req.Header.Set("Authorization", "Bearer "+p.tokens["L"])
			rec := httptest.NewRecorder()
			p.api[1].ServeHTTP(rec, req)
			require.Equal(t, tc.code, rec.Code)
			require.NotContains(t, rec.Body.String(), "private-plan-0")
			require.NotContains(t, rec.Body.String(), child)
			if tc.list {
				var page struct {
					Total int        `json:"totalSize"`
					Tasks []flowJSON `json:"tasks"`
				}
				require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &page))
				require.Equal(t, 1, page.Total)
				require.Len(t, page.Tasks, 1)
				require.Contains(t, rec.Body.String(), ordinary.RunID)
			}
		})
	}
}

func TestFlowHTTPDistinctTicketsCannotDuplicateBindingOrConfirmation(t *testing.T) {
	p := newFlowProbe(t)
	compete := func(w flowWrite, success int) flowJSON {
		t.Helper()
		left := p.check(w.kind, p.ticket(w), 201)
		right := p.check(w.kind, p.ticket(w), 201)
		require.NotEqual(t, left["key"], right["key"])
		start := make(chan struct{})
		results := make(chan flowResult, 2)
		for n, op := range []flowJSON{left, right} {
			go func() { <-start; results <- p.send(n, w, op["key"].(string)) }()
		}
		close(start)
		a, b := <-results, <-results
		if a.code != success {
			a, b = b, a
		}
		p.check(w.kind, a, success)
		p.check(w.kind, b, 409)
		require.Equal(t, false, a.body["replayed"])
		return a.body["result"].(flowJSON)
	}
	p.flow = compete(p.create(1), 201)["flow_id"].(string)
	p.count(1, "SELECT count(*) FROM work_flows WHERE item_id=$1", p.item)
	d := p.detail()
	compete(p.confirm(d, 0), 200)
	p.count(1, "SELECT count(*) FROM work_gates WHERE id=$1 AND status='consumed'", flowGateAt(d, 0)["gate_id"])
	p.count(1, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", p.wf)
	require.Equal(t, "completed", p.drive(0)["status"])
	p.mu.Lock()
	defer p.mu.Unlock()
	require.Len(t, p.received, 1)
}

func TestFlowHTTPBackgroundStopsAfterFeatureShutdownWithoutLogin(t *testing.T) {
	p := newFlowProbe(t)
	d := p.start(2)
	p.write(p.confirm(d, 0), 200)
	d = p.detail()
	key := flowStageAt(d, 0)["run_id"]
	cfg, err := config.Load()
	require.NoError(t, err)
	cfg.WorkExtensions = "sessions:on"
	require.NoError(t, collaboration.ChangeMode(p.ctx, p.pool, cfg))
	p.count(1, "SELECT count(*) FROM work_flow_interrupts WHERE flow_id=$1", p.flow)
	p.count(1, "SELECT count(*) FROM workflow_private_runs WHERE run_id=$1 AND NOT allowed", key)
	p.count(1, "SELECT count(*) FROM workflow_run_cancellations WHERE workflow_run_id=$1", key)
	p.count(1, "SELECT count(*) FROM work_flows WHERE id=$1 AND status='stopping' AND canceled_at IS NOT NULL", p.flow)
	p.count(1, "SELECT count(*) FROM work_launches WHERE flow_id=$1 AND ordinal=2 AND state='sealed'", p.flow)
	p.exec("UPDATE workflow_run_cancellations SET updated_at=clock_timestamp()-interval '10 seconds' WHERE workflow_run_id=$1", key)
	_, err = p.engine.ReconcileWorkflowCancellations(p.ctx, 100)
	require.NoError(t, err)
	p.exec("UPDATE work_flows SET next_at=clock_timestamp()-interval '1 second' WHERE id=$1", p.flow)
	finished := make(chan error, 2)
	for range 2 {
		h := collaboration.NewHandler(p.pool, cfg, p.runtime)
		go func() { finished <- h.Tick(p.ctx) }()
	}
	for range 2 {
		require.NoError(t, <-finished)
	}
	p.count(1, "SELECT count(*) FROM work_flows WHERE id=$1 AND status='stopped'", p.flow)
	p.count(1, "SELECT count(*) FROM work_stops k JOIN work_launches l ON l.id=k.launch_id WHERE l.engine_id=$1 AND k.status='stopped'", key)
	p.count(0, "SELECT count(*) FROM workflow_step_launches WHERE workflow_run_id=$1", key)
	p.count(1, "SELECT count(*) FROM work_sessions WHERE id=$1 AND state='active'", p.session)
	require.Empty(t, p.received)
}

func TestFlowHTTPReplacementLeadOnlySeesUnresolvedStop(t *testing.T) {
	p := newFlowProbe(t)
	d := p.start(1)
	confirm := p.confirm(d, 0)
	ticket := p.check("reserve confirmation", p.ticket(confirm), 201)["key"].(string)
	engine := collaboration.FlowUnmappedLaunchForTest(t, p.pool, p.flow, true)
	issue := p.write(flowWrite{"O", "offer.issue", p.root() + "/offers", p.rev(), flowJSON{"item_id": p.item}, flowJSON{
		"slot": "L", "owner_term": p.terms["O"], "reason_code": "handoff", "replace": nil,
		"incumbent": flowJSON{"term_id": p.terms["L"], "term_version": 1},
	}}, 201)
	p.write(flowWrite{"outsider", "offer.apply", "/offers/apply", "", flowJSON{}, flowJSON{"token": issue["fragment"]}}, 200)
	offer := "/offers/" + issue["offer_id"].(string)
	target := flowJSON{"offer_id": issue["offer_id"]}
	applied := p.get("outsider", offer, 200)
	p.write(flowWrite{"O", "offer.verify", offer + "/verify", fmt.Sprint("F", applied["version"]), target,
		flowJSON{"slot": "L", "owner_term": p.terms["O"], "applicant_ref": applied["applicant_ref"], "check_code": applied["check_code"]}}, 200)
	verified := p.get("outsider", offer, 200)
	joined := p.write(flowWrite{"outsider", "offer.accept", offer + "/accept", fmt.Sprint("F", verified["version"]), target,
		flowJSON{"slot": "L", "brief_ref": verified["brief_ref"], "effects_ref": verified["effects_ref"]}}, 200)
	require.NotEqual(t, p.terms["L"], joined["term_id"])
	p.count(1, "SELECT count(*) FROM work_flows WHERE id=$1 AND status='reconciling' AND canceled_at IS NOT NULL", p.flow)
	p.count(1, "SELECT count(*) FROM work_stops s JOIN work_launches l ON l.id=s.launch_id WHERE l.engine_id=$1 AND s.status='unknown'", engine)
	p.count(0, "SELECT count(*) FROM workflow_runs WHERE id=$1", engine)
	old := p.send(1, confirm, ticket)
	require.Contains(t, []int{404, 409, 410}, old.code)
	detail := p.root() + "/flows/" + p.flow
	p.get("L", detail, 404)
	current := p.get("outsider", detail, 200)
	require.Equal(t, "reconciling", current["status"])
	require.Equal(t, true, current["blocked"])
	require.Equal(t, false, current["is_executor"])
	for _, key := range []string{"stages", "session_id", "run_id", "question", "input", "output", "allowed_actions", "lead_term"} {
		require.NotContains(t, current, key)
	}
	p.get("outsider", "/gates/"+flowGateAt(d, 0)["gate_id"].(string), 404)
	preview := p.preview()
	preview.actor = "outsider"
	preview.input["lead_term"] = joined["term_id"]
	p.write(preview, 409)
	nextSession, agent := uuid.NewString(), uuid.NewString()
	p.exec(`INSERT INTO agents(id,creator_id,slug,name,description,endpoint_url,price_per_call_cents,tags,lifecycle_status,visibility,certification_status)
        SELECT $1,$2,$3,name,description,endpoint_url,price_per_call_cents,tags,lifecycle_status,visibility,certification_status FROM agents WHERE id=$4`,
		agent, p.users["outsider"], "replacement-"+agent[:12], p.agent)
	p.exec("INSERT INTO agent_availability_snapshots(agent_id,availability_status,last_successful_run_at,last_checked_at,consecutive_failures) VALUES($1,'healthy',now(),now(),0)", agent)
	p.exec("INSERT INTO work_sessions(id,owner_id,owner_epoch,agent_id,root_context_id,reserved,title) VALUES($1,$2,1,$3,$4,true,'independent session')", nextSession, p.users["outsider"], agent, "work-"+uuid.NewString())
	wf, err := p.engine.CreateWorkflow(p.ctx, uuid.MustParse(p.users["outsider"]), &workflow.CreateWorkflowRequest{Name: "Independent", Nodes: []workflow.WorkflowNodeRequest{{Key: "worker", Title: "Worker", AgentID: uuid.MustParse(agent)}}})
	require.NoError(t, err)
	next := p.create(1)
	next.actor = "outsider"
	next.input["lead_term"], next.input["session_id"] = joined["term_id"], nextSession
	stage := next.input["stages"].([]any)[0].(flowJSON)
	stage["workflow_id"], stage["definition_id"] = wf.ID, wf.VersionID
	p.write(next, 409)
	p.count(2, "SELECT count(*) FROM work_sessions WHERE id IN ($1,$2) AND state='active'", p.session, nextSession)
	p.count(1, "SELECT count(*) FROM work_flows WHERE item_id=$1", p.item)
	require.Empty(t, p.received)
}

func TestFlowHTTPTickKeepsStableItemLockOrderForDueBatch(t *testing.T) {
	a, b := newFlowProbe(t), newFlowProbe(t)
	a.start(1)
	b.start(1)
	if a.item > b.item {
		a, b = b, a
	}
	a.exec("UPDATE work_flows SET next_at=clock_timestamp()-interval '1 day' WHERE id=$1", a.flow)
	b.exec("UPDATE work_flows SET next_at=clock_timestamp()-interval '2 days' WHERE id=$1", b.flow)
	cfg, err := config.Load()
	require.NoError(t, err)
	h := collaboration.NewHandler(a.pool, cfg, a.runtime)
	waiter, err := b.pool.Begin(b.ctx)
	require.NoError(t, err)
	defer waiter.Rollback(context.Background())
	var blocker int32
	require.NoError(t, waiter.QueryRow(b.ctx, "SELECT pg_backend_pid() FROM work_items WHERE id=$1 FOR UPDATE", a.item).Scan(&blocker))
	ctx, cancel := context.WithTimeout(a.ctx, 8*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- h.Tick(ctx) }()
	require.Eventually(t, func() bool {
		var waiting bool
		return b.pool.QueryRow(b.ctx, "SELECT EXISTS(SELECT FROM pg_stat_activity WHERE datname=current_database() AND $1=ANY(pg_blocking_pids(pid)))", blocker).Scan(&waiting) == nil && waiting
	}, 3*time.Second, 10*time.Millisecond)
	_, err = waiter.Exec(b.ctx, "SELECT id FROM work_items WHERE id=$1 FOR UPDATE NOWAIT", b.item)
	require.NoError(t, waiter.Rollback(b.ctx))
	require.NoError(t, <-done)
	require.NoError(t, err)
	a.count(2, "SELECT count(*) FROM work_flows WHERE id IN ($1,$2) AND next_at>clock_timestamp() AND status='ready_for_executor'", a.flow, b.flow)
}

func TestFlowHTTPPrivateChildIsAbsentFromOrdinaryDashboards(t *testing.T) {
	p := newFlowProbe(t)
	d := p.start(1)
	p.write(p.confirm(d, 0), 200)
	d = p.drive(0)
	var child string
	require.NoError(t, p.pool.QueryRow(p.ctx, "SELECT run_id::text FROM workflow_private_children WHERE workflow_run_id=$1", flowStageAt(d, 0)["run_id"]).Scan(&child))
	ordinary, err := p.runtime.Run(p.ctx, uuid.MustParse(p.users["L"]), &runtime.RunRequest{
		AgentID: p.agent, Input: flowJSON{"message": "regular dashboard call"}, IdempotencyKey: "ordinary-" + uuid.NewString(), CreationProtocol: "rest", CreationMethod: "runs.create",
	}, "api")
	require.NoError(t, err)
	require.Equal(t, "success", ordinary.Status)
	for _, tc := range []struct {
		path  string
		total int
	}{
		{"/runs", 1},
		{"/dashboard", -1},
		{"/creator/agents/" + p.agent + "/runs", 1},
		{"/creator/agents/" + p.agent + "/runtime-workbench", -1},
		{"/call-records?view=all", 1},
		{"/call-records?view=made", 1},
		{"/call-records?view=received", 1},
		{"/call-records?view=all&q=" + child, 0},
	} {
		t.Run(tc.path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/v1"+tc.path, nil)
			req.Header.Set("Authorization", "Bearer "+p.tokens["L"])
			rec := httptest.NewRecorder()
			p.api[0].ServeHTTP(rec, req)
			require.Equal(t, http.StatusOK, rec.Code)
			require.NotContains(t, rec.Body.String(), "private-plan-0")
			if tc.total != 0 {
				require.NotContains(t, rec.Body.String(), child)
				require.Contains(t, rec.Body.String(), ordinary.RunID)
			}
			if tc.total >= 0 {
				var result struct {
					Total int               `json:"total"`
					Items []json.RawMessage `json:"items"`
				}
				require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &result))
				require.Equal(t, tc.total, result.Total)
				require.NotNil(t, result.Items)
				require.Len(t, result.Items, tc.total)
			}
		})
	}
}
