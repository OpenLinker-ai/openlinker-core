package runtime_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/attachment"
	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/coreapi"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

type sessionJSON = map[string]any

const sessionAPI = "/api/v1/collaboration"

type workSessionWeb struct {
	services *coreapi.Services
	*presenceHarness
	owner, observer, proposer, stranger uuid.UUID
	agent                               presenceAgent
	session                             string
	logins                              map[uuid.UUID]string
}

func newWorkSessionWeb(t *testing.T) *workSessionWeb {
	t.Helper()
	return configuredWorkSessionWeb(t, nil)
}

func configuredWorkSessionWeb(t *testing.T, configure func(*config.Config)) *workSessionWeb {
	t.Helper()
	return workSessionCoreWeb(t, configure, false)
}

func workSessionCoreWeb(t *testing.T, configure func(*config.Config), live bool) *workSessionWeb {
	t.Helper()
	dsn := os.Getenv("SESSION_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires dedicated SESSION_TEST_DATABASE_URL")
	}
	pool, err := pgxpool.New(t.Context(), dsn)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	t.Setenv("DATABASE_URL", dsn)
	t.Setenv("JWT_SECRET", presenceJWTSecret)
	t.Setenv("WORK_ITEMS_MODE", "on")
	t.Setenv("WORK_PILOT_USERS", "*")
	t.Setenv("WORK_BINDING_SECRET", strings.Repeat("session-test-", 4))
	t.Setenv("WORK_EXTENSIONS", "sessions:on,interactions:on")
	t.Setenv("AGENT_SHARING_MODE", "on")
	t.Setenv("AVAILABILITY_MONITOR_ENABLED", "false")
	t.Setenv("WORKFLOW_RUN_WORKER_ENABLED", "false")
	t.Setenv("REGISTRY_PROXY_RUN_WORKER_ENABLED", "false")
	t.Setenv("ALLOW_LOCAL_HTTP_ENDPOINTS", "true")
	cfg, err := config.Load()
	require.NoError(t, err)
	cfg.FrontendURL = "https://platform.example.test"
	if configure != nil {
		configure(cfg)
	}
	setRuntimeClusterMode(t, pool, "normal")
	_, err = pool.Exec(t.Context(), `UPDATE work_mode SET mode='on',ready=true,verified=true,pilot_users=NULL,extensions='{"sessions":"on","interactions":"on"}' WHERE singleton`)
	require.NoError(t, err)
	e := echo.New()
	e.HTTPErrorHandler = func(err error, c echo.Context) { _ = httpx.SendError(c, err) }
	ctx, stop := context.WithCancel(t.Context())
	opts := coreapi.Options{CoreInstanceID: uuid.New()}
	if live {
		bus := runtime.NewLocalSignalBus(opts.CoreInstanceID)
		opts.RuntimeSignalBus = bus
		t.Cleanup(func() {
			stop()
			require.NoError(t, bus.Close())
		})
	} else {
		stop()
	}
	services := coreapi.Register(ctx, e, pool, cfg, opts)
	if live {
		t.Cleanup(func() {
			stop()
			shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			require.NoError(t, services.RuntimeController.Shutdown(shutdown))
		})
	}
	f := &workSessionWeb{services: services, presenceHarness: &presenceHarness{t: t, pool: pool, echo: e, cfg: cfg}, owner: insertCreator(t, pool), observer: insertRuntimeUser(t, pool), proposer: insertRuntimeUser(t, pool), stranger: insertRuntimeUser(t, pool)}
	f.agent = insertPresenceAgent(t, pool, f.owner, "public")
	f.logins = make(map[uuid.UUID]string)
	for _, actor := range []uuid.UUID{f.owner, f.proposer, f.observer, f.stranger} {
		f.logins[actor] = presenceJWT(t, actor)
	}
	return f
}

func TestWorkSessionPrivateRuntimeUploadRespectsClusterAdmission(t *testing.T) {
	base, err := os.Getwd()
	require.NoError(t, err)
	dir, err := os.MkdirTemp(base, ".work-session-integration-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	f := configuredWorkSessionWeb(t, func(cfg *config.Config) {
		*cfg = config.Config{
			Env: "test", APIURL: "http://127.0.0.1:39001", FrontendURL: "http://127.0.0.1:39002", JWTSecret: presenceJWTSecret, JWTExpireHours: 12,
			AttachmentsDir: dir, AttachmentsOwnerMaxCount: 40, AttachmentsOwnerMaxBytes: 1000000000,
			AttachmentsInstanceMaxBytes: 10000000000, AttachmentsUnboundTTLSeconds: 86400,
			WorkItemsMode: "on", AgentSharingMode: "on", WorkNoticesEnabled: true, WorkSourcesEnabled: true, WorkP1SourcesEnabled: true,
			WorkPilotUsers: "*", WorkExtensions: "parts:on,files:on,consensus:on,sessions:on,interactions:on,flows:on,plans:on,rosters:on",
			WorkBindingSecret: uuid.NewString(), RuntimeInvocationSigningKeyID: "current", RuntimeInvocationSigningSecret: uuid.NewString(),
		}
	})
	setRuntimeClusterMode(t, f.pool, "hard_maintenance")
	t.Cleanup(func() { setRuntimeClusterMode(t, f.pool, "normal") })
	u := presenceJWT(t, f.owner)
	create := f.do(presenceCall{method: "POST", path: "/api/v1/creator/agents", token: u, body: sessionJSON{
		"name": "Private test", "slug": "local-session-" + uuid.NewString(), "description": "Isolated local test",
		"connection_mode": "runtime", "tags": []any{"testing"}, "visibility": "private", "price_per_call_cents": 0,
	}})
	require.Equal(t, 201, create.Code)
	f.agent.id = uuid.MustParse(decodePresenceObject(t, create.Body.Bytes())["id"].(string))
	f.create()
	upload := f.do(presenceCall{method: "POST", path: "/api/v1/attachments?filename=test.pdf", token: u, headers: map[string]string{"Content-Type": "application/pdf"}, body: "%PDF-1.5\nsynthetic session file"})
	require.Equal(t, 201, upload.Code)
	link := decodePresenceObject(t, upload.Body.Bytes())["url"].(string)
	plain := f.command(f.owner, "send", f.path()+"/messages", f.target(), "", sessionJSON{"text": "synthetic message", "reference": nil})
	file := f.command(f.owner, "send", f.path()+"/messages", f.target(), "", sessionJSON{"text": "synthetic attachment", "reference": nil, "file_urls": []any{link}})
	for _, send := range []func() *httptest.ResponseRecorder{plain, file} {
		rejected := send()
		require.Equal(t, 503, rejected.Code)
		require.Contains(t, rejected.Body.String(), "run_unavailable")
		require.NotContains(t, rejected.Body.String(), "synthetic")
		require.NotContains(t, rejected.Body.String(), "attachments/")
	}
	require.Zero(t, f.count("SELECT count(*) FROM runs WHERE agent_id=$1", f.agent.id))
	setRuntimeClusterMode(t, f.pool, "normal")
	require.Equal(t, 201, plain().Code)
	require.Equal(t, 201, file().Code)
	require.Equal(t, 200, file().Code)
	require.Equal(t, 2, f.count("SELECT count(*) FROM runs WHERE agent_id=$1", f.agent.id))
	f.add(f.observer, "observer")
	view := f.read(f.observer, f.path())
	require.NotContains(t, fmt.Sprint(view), "/api/v1/attachments/")
	turns := view["turns"].([]any)
	require.Len(t, turns, 2)
	require.Empty(t, turns[0].(sessionJSON)["files"])
	require.Len(t, turns[1].(sessionJSON)["files"], 1)
}

func (f *workSessionWeb) request(user uuid.UUID, method, path string, input any, headers map[string]string) *httptest.ResponseRecorder {
	f.t.Helper()
	if headers == nil {
		headers = map[string]string{}
	}
	headers["Origin"] = f.cfg.FrontendURL
	headers["X-Collaboration-Schema"] = "1"
	token := f.logins[user]
	if user != uuid.Nil && token == "" {
		token = presenceJWT(f.t, user)
	}
	return f.do(presenceCall{method: method, path: sessionAPI + path, token: token, body: input, headers: headers})
}

func (f *workSessionWeb) read(user uuid.UUID, path string) sessionJSON {
	f.t.Helper()
	rec := f.request(user, "GET", path, nil, nil)
	endpoint, _, _ := strings.Cut(path, "?")
	require.Equal(f.t, 200, rec.Code, "%s: %s", endpoint, rec.Body.String())
	require.Contains(f.t, rec.Header().Get("Cache-Control"), "no-store")
	return decodePresenceObject(f.t, rec.Body.Bytes())
}

func (f *workSessionWeb) ticket(user uuid.UUID, kind string, target sessionJSON, version string, input sessionJSON) *httptest.ResponseRecorder {
	f.t.Helper()
	caps := f.read(user, "/capabilities")
	var condition any
	if version != "" {
		condition = version
	}
	return f.request(user, "POST", "/operations", sessionJSON{"kind": "session." + kind, "schema": 1, "intent_id": caps["intent_window"].(string) + "." + uuid.NewString(), "condition": condition, "target": target, "input": input}, nil)
}

func (f *workSessionWeb) command(user uuid.UUID, kind, path string, target sessionJSON, version string, input sessionJSON) func() *httptest.ResponseRecorder {
	f.t.Helper()
	rec := f.ticket(user, kind, target, version, input)
	require.Equal(f.t, 201, rec.Code, "ticket %s: %s", kind, rec.Body.String())
	key := decodePresenceObject(f.t, rec.Body.Bytes())["key"].(string)
	return func() *httptest.ResponseRecorder {
		header := map[string]string{"Idempotency-Key": key}
		if version != "" {
			header["If-Match"] = fmt.Sprintf("%q", version)
		}
		return f.request(user, "POST", path, input, header)
	}
}

func (f *workSessionWeb) act(user uuid.UUID, kind, path string, target sessionJSON, version string, input sessionJSON) sessionJSON {
	f.t.Helper()
	rec := f.command(user, kind, path, target, version, input)()
	require.Contains(f.t, []int{200, 201}, rec.Code, "%s %s: %s", kind, path, rec.Body.String())
	out := decodePresenceObject(f.t, rec.Body.Bytes())
	require.Equal(f.t, "committed", out["state"])
	require.Equal(f.t, "session."+kind, out["kind"])
	return out["result"].(sessionJSON)
}

func (f *workSessionWeb) create() {
	f.t.Helper()
	result := f.act(f.owner, "create", "/sessions", sessionJSON{}, "", sessionJSON{"title": "Shared case", "agent_id": f.agent.id.String()})
	f.session = result["session_id"].(string)
	require.Equal(f.t, "S1", result["revision"])
}

func (f *workSessionWeb) path() string        { return "/sessions/" + f.session }
func (f *workSessionWeb) target() sessionJSON { return sessionJSON{"session_id": f.session} }

func (f *workSessionWeb) add(user uuid.UUID, role string) string {
	f.t.Helper()
	s := f.read(f.owner, f.path())
	issue := f.command(f.owner, "invite", f.path()+"/invitations", f.target(), s["revision"].(string), sessionJSON{"role": role, "share_history": true})
	rec := issue()
	require.Equal(f.t, 201, rec.Code, rec.Body.String())
	grant := decodePresenceObject(f.t, rec.Body.Bytes())["result"].(sessionJSON)
	token := grant["fragment"].(string)
	member := grant["member_id"].(string)
	require.NotEmpty(f.t, token)
	replay := issue()
	require.Equal(f.t, 200, replay.Code)
	require.NotContains(f.t, replay.Body.String(), token)
	applied := f.act(user, "apply", "/session-invitations/apply", sessionJSON{}, "", sessionJSON{"token": token})
	require.Equal(f.t, member, applied["member_id"])
	require.Equal(f.t, 404, f.request(user, "GET", f.path(), nil, nil).Code)
	mine := f.read(user, "/session-invitations")["items"].([]any)
	require.Len(f.t, mine, 1)
	pending := mine[0].(sessionJSON)
	require.Equal(f.t, member, pending["member_id"])
	target := sessionJSON{"session_id": f.session, "member_id": member}
	confirm := f.act(f.owner, "confirm", f.path()+"/members/"+member+"/confirm", target, pending["version"].(string), sessionJSON{"applicant_ref": pending["applicant_ref"], "check_code": pending["check_code"], "share_history": true})
	require.Equal(f.t, "G3", confirm["version"])
	require.Equal(f.t, role, f.read(user, f.path())["role"])
	return member
}

func (f *workSessionWeb) propose(member, text string) sessionJSON {
	f.t.Helper()
	return f.act(f.proposer, "propose", f.path()+"/proposals", f.target(), "", sessionJSON{"text": text, "member_id": member})
}

func (f *workSessionWeb) count(q string, args ...any) int {
	f.t.Helper()
	var n int
	require.NoError(f.t, f.pool.QueryRow(f.t.Context(), q, args...).Scan(&n))
	return n
}

func TestWorkSessionHTTPProposalAndHistory(t *testing.T) {
	f := newWorkSessionWeb(t)
	f.create()
	require.Equal(t, 404, f.request(f.stranger, "GET", f.path(), nil, nil).Code)
	require.Equal(t, 401, f.request(uuid.Nil, "GET", f.path(), nil, nil).Code)
	initial := f.act(f.owner, "send", f.path()+"/messages", f.target(), "", sessionJSON{"text": "first", "reference": nil})
	observer := f.add(f.observer, "observer")
	proposer := f.add(f.proposer, "proposer")
	seen := f.read(f.observer, f.path())
	require.True(t, seen["shareable"].(bool))
	require.Empty(t, seen["members"])
	require.Equal(t, "first", seen["turns"].([]any)[0].(sessionJSON)["input"])
	require.Contains(t, []int{403, 404}, f.ticket(f.observer, "propose", f.target(), "", sessionJSON{"text": "no", "member_id": observer}).Code)
	require.Contains(t, []int{403, 404}, f.ticket(f.proposer, "send", f.target(), "", sessionJSON{"text": "no", "reference": nil}).Code)
	require.Equal(t, 422, f.ticket(f.proposer, "propose", f.target(), "", sessionJSON{"text": "no", "member_id": proposer, "attachments": []any{}}).Code)
	body := "  propose exactly once\n保留空格 "
	prop := f.propose(proposer, body)
	require.Empty(t, f.read(f.observer, f.path())["proposals"])
	pending := f.read(f.owner, f.path())["proposals"].([]any)
	require.Len(t, pending, 1)
	require.Equal(t, body, pending[0].(sessionJSON)["text"])
	proposal := prop["proposal_id"].(string)
	pt := sessionJSON{"session_id": f.session, "proposal_id": proposal}
	input := sessionJSON{"text": body, "member_id": proposer}
	path := f.path() + "/proposals/" + proposal + "/adopt"
	require.Contains(t, []int{403, 404}, f.ticket(f.proposer, "adopt", pt, "Q1", input).Code)
	modified := sessionJSON{"text": strings.TrimSpace(body), "member_id": proposer}
	require.Equal(t, 409, f.ticket(f.owner, "adopt", pt, "Q1", modified).Code)
	confirm1 := f.command(f.owner, "adopt", path, pt, "Q1", input)
	confirm2 := f.command(f.owner, "adopt", path, pt, "Q1", input)
	results := make(chan *httptest.ResponseRecorder, 2)
	var wg sync.WaitGroup
	for _, submit := range []func() *httptest.ResponseRecorder{confirm1, confirm2} {
		wg.Go(func() { results <- submit() })
	}
	wg.Wait()
	close(results)
	var turns []any
	for r := range results {
		require.Contains(t, []int{200, 201}, r.Code, r.Body.String())
		turns = append(turns, decodePresenceObject(t, r.Body.Bytes())["result"].(sessionJSON)["turn_id"])
	}
	require.Equal(t, turns[0], turns[1])
	replay := confirm1()
	require.Equal(t, 200, replay.Code, replay.Body.String())
	require.Equal(t, 1, f.count(`SELECT count(*) FROM work_session_turns t JOIN runs r ON r.id=t.run_id
        WHERE t.session_id=$1 AND t.proposal_id=$2 AND t.proposer_id=$3 AND t.confirmer_id=$4 AND t.executor_id=$4
        AND r.user_id=$4 AND r.input->>'message'=$5 AND r.replay_of_run_id IS NULL`, f.session, proposal, f.proposer, f.owner, body))
	require.Equal(t, 2, f.count("SELECT count(*) FROM runs WHERE agent_id=$1", f.agent.id))
	require.Zero(t, f.count("SELECT count(*) FROM work_run_origins WHERE agent_id=$1", f.agent.id))
	require.Zero(t, f.count("SELECT count(*) FROM work_operations WHERE to_jsonb(work_operations)::text LIKE '%propose exactly once%'"))
	turnID := initial["turn_id"].(string)
	resent := f.act(f.owner, "resend", f.path()+"/turns/"+turnID+"/resend", sessionJSON{"session_id": f.session, "turn_id": turnID}, "", sessionJSON{})
	require.NotEqual(t, turnID, resent["turn_id"])
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_session_turns t JOIN runs r ON r.id=t.run_id WHERE t.resend_of=$1 AND r.input->>'message'='first' AND r.replay_of_run_id IS NULL", turnID))
	p := f.propose(proposer, "old")
	edited := f.act(f.owner, "send", f.path()+"/messages", f.target(), "", sessionJSON{"text": "edited", "reference": sessionJSON{"proposal_id": p["proposal_id"], "version": p["version"], "member_id": proposer}})
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_session_turns WHERE id=$1 AND proposal_id IS NULL AND reference_id=$2 AND confirmer_id IS NULL", edited["turn_id"], p["proposal_id"]))
	var runID, root string
	require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT run_id::text,root_context_id FROM work_session_turns t JOIN work_sessions s ON s.id=t.session_id WHERE t.id=$1", turnID).Scan(&runID, &root))
	_, err := f.pool.Exec(t.Context(), `INSERT INTO run_events(run_id,sequence,event_type,payload) VALUES
        ($1,9001,'run.tool.delta','{"tool":"hidden-sentinel","args":"hidden-sentinel"}'),
        ($1,9002,'run.message.delta','{"text":"public delta","extra":"hidden-sentinel"}'),
        ($1,9003,'run.interaction.requested','{"text":"hidden-sentinel","answer":"hidden-sentinel"}'),
        ($1,9004,'run.message.delta','{"text":"https://files.invalid/api/v1/attachments/hidden-sentinel"}')`, runID)
	require.NoError(t, err)
	for _, path := range []string{f.path(), f.path() + "/turns", f.path() + "/events", "/session-events"} {
		raw, e := json.Marshal(f.read(f.observer, path))
		require.NoError(t, e)
		for _, forbidden := range []string{"hidden-sentinel", "/api/v1/attachments/", root, runID, f.owner.String(), f.proposer.String()} {
			require.NotContains(t, string(raw), forbidden)
		}
		if !strings.Contains(path, "events") {
			require.Contains(t, string(raw), "public delta")
		}
	}
	require.Contains(t, []int{403, 404}, f.get("/api/v1/runs/"+runID+"/events", f.observer).Code)
	for _, source := range []string{"a2a_protocol", "agent_delegation"} {
		denied := f.do(presenceCall{method: "POST", path: "/api/v1/runs", token: presenceJWT(t, f.owner), headers: map[string]string{"Idempotency-Key": uuid.NewString()}, body: sessionJSON{"agent_id": f.agent.id.String(), "input": sessionJSON{"message": "foreign"}, "a2a_context": sessionJSON{"root_context_id": root, "source": source, "parent_run_id": runID}}})
		require.Contains(t, []int{403, 409}, denied.Code, denied.Body.String())
	}
	require.Zero(t, f.count("SELECT count(*) FROM runs WHERE agent_id=$1 AND input->>'message'='foreign'", f.agent.id))
}

func TestWorkSessionHTTPExitAndExpiryCannotReviveOldProofs(t *testing.T) {
	f := newWorkSessionWeb(t)
	f.create()
	member := f.add(f.proposer, "proposer")
	proposed := f.propose(member, "must not execute")
	events := f.read(f.proposer, f.path()+"/events")
	cursor := events["cursor"].(string)
	pid := proposed["proposal_id"].(string)
	target := sessionJSON{"session_id": f.session, "proposal_id": pid}
	adopt := f.command(f.owner, "adopt", f.path()+"/proposals/"+pid+"/adopt", target, "Q1", sessionJSON{"member_id": member, "text": "must not execute"})
	f.act(f.proposer, "leave", "/session-invitations/"+member+"/leave", sessionJSON{"member_id": member}, "G3", sessionJSON{})
	for _, suffix := range []string{"", "/turns", "/events?after=" + url.QueryEscape(cursor)} {
		require.Equal(t, 404, f.request(f.proposer, "GET", f.path()+suffix, nil, nil).Code)
	}
	newer := f.add(f.proposer, "proposer")
	require.NotEqual(t, member, newer)
	require.Contains(t, []int{404, 409, 410}, adopt().Code)
	require.Empty(t, f.read(f.owner, f.path())["proposals"])
	require.Empty(t, f.read(f.proposer, f.path())["proposals"])
	expired := f.propose(newer, "now expired")
	_, err := f.pool.Exec(t.Context(), `UPDATE work_session_proposals SET created_at=clock_timestamp()-interval '25 hours', expires_at=clock_timestamp()-interval '1 hour 1 second' WHERE id=$1`, expired["proposal_id"])
	require.NoError(t, err)
	require.Empty(t, f.read(f.owner, f.path())["proposals"])
	require.Zero(t, f.count("SELECT count(*) FROM runs WHERE agent_id=$1", f.agent.id))
	_, err = f.pool.Exec(t.Context(), "UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", f.proposer)
	require.NoError(t, err)
	_, err = f.pool.Exec(t.Context(), "UPDATE users SET disabled_at=NULL WHERE id=$1", f.proposer)
	require.NoError(t, err)
	require.Equal(t, 404, f.request(f.proposer, "GET", f.path(), nil, nil).Code)
}

func TestWorkSessionHTTPSharedPrivateAgentAndRevocation(t *testing.T) {
	f := newWorkSessionWeb(t)
	creator := insertCreator(t, f.pool)
	f.agent = insertPresenceAgent(t, f.pool, creator, "private")
	grant := &collaborationFixture{presenceHarness: f.presenceHarness, caller: f.owner, owner: creator, agent: f.agent,
		settings: "/api/v1/creator/agents/" + f.agent.id.String() + "/owner-settings", members: "/api/v1/creator/agents/" + f.agent.id.String() + "/collaborators"}
	require.Contains(t, []int{403, 404}, f.ticket(f.owner, "create", sessionJSON{}, "", sessionJSON{"title": "Private", "agent_id": f.agent.id.String()}).Code)
	grant.enable()
	active := grant.activate("caller")
	f.create()
	f.act(f.owner, "send", f.path()+"/messages", f.target(), "", sessionJSON{"text": "invited caller", "reference": nil})
	require.Equal(t, 1, f.count(`SELECT count(*) FROM work_session_turns t JOIN run_authorization_basis b ON b.run_id=t.run_id WHERE t.session_id=$1 AND b.grant_id=$2 AND b.basis='grant' AND b.required_feature='collab_callers.v1'`, f.session, active["id"]))
	member := f.add(f.proposer, "proposer")
	p := f.propose(member, "recheck")
	id := p["proposal_id"].(string)
	pending := f.command(f.owner, "adopt", f.path()+"/proposals/"+id+"/adopt", sessionJSON{"session_id": f.session, "proposal_id": id}, "Q1", sessionJSON{"member_id": member, "text": "recheck"})
	grant.revoke(active)
	rec := pending()
	require.Contains(t, []int{403, 404, 409}, rec.Code, rec.Body.String())
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_session_turns WHERE session_id=$1", f.session))
	require.Equal(t, 404, f.request(creator, "GET", f.path(), nil, nil).Code)
}

func TestWorkSessionRunCannotEscapeTransaction(t *testing.T) {
	f := newWorkSessionWeb(t)
	f.create()
	svc := runtime.NewService(f.pool, f.cfg)
	svc.ConfigureCoreRuntime(uuid.New())
	ctx := t.Context()
	run, err := svc.StartAsyncRESTRun(ctx, f.owner, &runtime.RunRequest{AgentID: f.agent.id.String(), Input: sessionJSON{"message": "old"}, A2AContext: &runtime.RunA2AContextRequest{RootContextID: "old-" + f.session}, IdempotencyKey: uuid.NewString()}, "web")
	require.NoError(t, err)
	require.NotNil(t, run)
	var private string
	require.NoError(t, f.pool.QueryRow(ctx, "SELECT id::text FROM work_sessions WHERE owner_id=$1 AND agent_id=$2 AND root_context_id=$3 AND NOT reserved", f.owner, f.agent.id, "old-"+f.session).Scan(&private))
	old := f.read(f.owner, "/sessions/"+private)
	require.False(t, old["shareable"].(bool))
	require.Contains(t, []int{403, 404, 409}, f.ticket(f.owner, "invite", sessionJSON{"session_id": private}, old["revision"].(string), sessionJSON{"role": "observer", "share_history": true}).Code)
	f.act(f.owner, "send", "/sessions/"+private+"/messages", sessionJSON{"session_id": private}, "", sessionJSON{"text": "continue old", "reference": nil})
	require.Equal(t, 2, f.count("SELECT count(*) FROM a2a_context_mappings WHERE user_id=$1 AND root_context_id=$2", f.owner, "old-"+f.session))
	require.Equal(t, 2, f.count(`SELECT count(*) FROM runs WHERE user_id=$1 AND request_metadata#>>'{conversation,session_key}'=$2`, f.owner, "old-"+f.session))
}

func TestWorkSessionHTTPDispatchOnlyAfterCommit(t *testing.T) {
	f := newWorkSessionWeb(t)
	used := make(chan bool, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var visible bool
		err := f.pool.QueryRow(r.Context(), `SELECT EXISTS(SELECT 1 FROM work_session_turns t JOIN runs r ON r.id=t.run_id WHERE r.agent_id=$1 AND r.input->>'message'='after commit')`, f.agent.id).Scan(&visible)
		used <- err == nil && visible
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"output":{"message":"done","private":"filtered-sentinel"}}`))
	}))
	t.Cleanup(server.Close)
	f.agent.id = insertAgent(t, f.pool, f.owner, server.URL, 0, "approved")
	f.create()
	send := f.command(f.owner, "send", f.path()+"/messages", f.target(), "", sessionJSON{"text": "after commit", "reference": nil})
	rec := send()
	require.Equal(t, 201, rec.Code, rec.Body.String())
	select {
	case ok := <-used:
		require.True(t, ok)
	case <-time.After(5 * time.Second):
		t.Fatal("committed HTTP invocation not dispatched")
	}
	require.Eventually(t, func() bool {
		return f.count("SELECT count(*) FROM runs WHERE agent_id=$1 AND status='success'", f.agent.id) == 1
	}, 5*time.Second, 25*time.Millisecond)
	require.Equal(t, 200, send().Code)
	require.Empty(t, used)
	s := f.read(f.owner, f.path())
	require.Equal(t, "done", s["turns"].([]any)[0].(sessionJSON)["output"])
}

func TestWorkSessionHTTPFilesCheckLiveSessionAndBinding(t *testing.T) {
	f := newWorkSessionWeb(t)
	base, err := os.Getwd()
	require.NoError(t, err)
	dir, err := os.MkdirTemp(base, ".work-session-files-")
	require.NoError(t, err)
	defer os.RemoveAll(dir)
	store, err := attachment.Open(attachment.Config{Dir: dir, MinFreeBytes: -1})
	require.NoError(t, err)
	defer store.Close()
	links, err := attachment.NewLinks("https://core.example.test")
	require.NoError(t, err)
	f.services.Runtime.SetRunAttachments(attachment.RunBinder{Store: store, Links: links})
	artifactEndpointNext(t, f, `{"output":{"artifact":{"artifact_id":"summary","artifact_type":"text","title":"summary.txt","visibility":"shared","content":{"text":"Public summary"}}}}`)
	f.create()
	body := []byte("%PDF-1.5\nsynthetic example")
	file, err := store.Put(t.Context(), f.owner, "visible.pdf", bytes.NewReader(body))
	require.NoError(t, err)
	link := links.Link(file.Token)
	sent := f.act(f.owner, "send", f.path()+"/messages", f.target(), "", sessionJSON{"text": "open file", "reference": nil, "file_urls": []any{link}})
	turn := sent["turn_id"].(string)
	var run uuid.UUID
	require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT run_id FROM work_session_turns WHERE id=$1", turn).Scan(&run))
	require.Eventually(t, func() bool {
		return f.count("SELECT count(*) FROM runs WHERE id=$1 AND status='success'", run) == 1
	}, 5*time.Second, 10*time.Millisecond)
	_, err = f.pool.Exec(t.Context(), "INSERT INTO run_artifacts(run_id,artifact_type,title,content,visibility) VALUES($1,'text','summary.txt','{\"text\":\"Public summary\",\"args\":\"unshared\"}','shared'),($1,'text','hidden','{\"text\":\"unshared\"}','private')", run)
	require.NoError(t, err)
	member := f.add(f.observer, "observer")
	var mixed string
	require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT id::text FROM run_artifacts WHERE run_id=$1 AND source_artifact_id IS NULL AND visibility='shared'", run).Scan(&mixed))
	mixedPath := f.path() + "/turns/" + turn + "/files/" + mixed
	artifactCheckClosedNext(t, f, f.observer, mixedPath, mixedPath+"/preview")
	seen := f.read(f.observer, f.path())
	blob, err := json.Marshal(seen)
	require.NoError(t, err)
	require.NotContains(t, string(blob), "unshared")
	require.NotContains(t, string(blob), file.Token)
	files := seen["turns"].([]any)[0].(sessionJSON)["files"].([]any)
	require.Len(t, files, 2)
	paths := map[string]string{}
	for _, raw := range files {
		item := raw.(sessionJSON)
		path := f.path() + "/turns/" + turn + "/files/" + item["file_id"].(string)
		kind := item["kind"].(string)
		paths[kind] = path
		require.Equal(t, 404, f.request(f.stranger, "GET", path, nil, nil).Code)
		download := f.request(f.observer, "GET", path, nil, nil)
		require.Equal(t, 200, download.Code, download.Body.String())
		require.Contains(t, download.Header().Get("Cache-Control"), "no-store")
		require.Contains(t, download.Header().Get("Content-Disposition"), "attachment")
		require.Equal(t, "nosniff", download.Header().Get("X-Content-Type-Options"))
		require.Equal(t, map[string]string{"attachment": string(body), "artifact": "Public summary"}[kind], download.Body.String())
	}
	f.act(f.owner, "remove", f.path()+"/members/"+member+"/remove", sessionJSON{"session_id": f.session, "member_id": member}, "G3", sessionJSON{})
	for _, path := range paths {
		require.Equal(t, 404, f.request(f.observer, "GET", path, nil, nil).Code)
	}
	require.NoError(t, store.ReleaseRun(run))
	require.Equal(t, 404, f.request(f.owner, "GET", paths["attachment"], nil, nil).Code)
	require.Len(t, f.read(f.owner, f.path())["turns"].([]any)[0].(sessionJSON)["files"], 1)
}

func TestWorkSessionDeadLetterCannotReplayEvenAfterDisable(t *testing.T) {
	f := newWorkSessionWeb(t)
	ctx := t.Context()
	fixture := insertEventStoreExecutingAttempt(t, f.pool, 20*time.Millisecond)
	run := fixture.identity.RunID
	agent := fixture.identity.AgentID
	var owner uuid.UUID
	require.NoError(t, f.pool.QueryRow(ctx, "SELECT user_id FROM runs WHERE id=$1", run).Scan(&owner))
	root, session := "work-"+uuid.NewString(), uuid.New()
	err := pgx.BeginFunc(ctx, f.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "INSERT INTO work_sessions(id,owner_id,owner_epoch,agent_id,root_context_id,reserved,title) SELECT $1,user_id,epoch,$3,$4,true,'Reserved' FROM work_accounts WHERE user_id=$2", session, owner, agent, root)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "INSERT INTO work_session_turns(session_id,run_id,executor_id) VALUES($1,$2,$3)", session, run, owner)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "INSERT INTO a2a_context_mappings(run_id,user_id,agent_id,root_context_id,protocol_context_id,protocol_task_id) VALUES($1,$2,$3,$4,$4,'task')", run, owner, agent, root)
		return err
	})
	require.NoError(t, err)
	setFinalizerMaxAttempts(t, f.pool, run, 1)
	seedFinalizerEffectTargets(t, f.pool, run, agent, "run.failed")
	waitForRuntimeLeaseDue(t, f.pool, fixture.identity.AttemptID)
	_, err = runtime.NewRuntimeDeadlineReconciler(f.pool, nil).ReconcileBatch(ctx, 100)
	require.NoError(t, err)
	require.Equal(t, 1, f.count("SELECT count(*) FROM run_dead_letters WHERE run_id=$1", run))
	_, err = f.pool.Exec(ctx, "UPDATE work_mode SET extensions='{}' WHERE singleton")
	require.NoError(t, err)
	defer f.pool.Exec(context.Background(), "UPDATE work_mode SET extensions='{\"sessions\":\"on\",\"interactions\":\"on\"}' WHERE singleton")
	view, err := f.services.Runtime.GetRun(ctx, owner, run)
	require.NoError(t, err)
	require.False(t, view.CanReplay)
	replay, err := f.services.Runtime.ReplayRun(ctx, owner, run, "work-session-"+uuid.NewString(), "web")
	require.Nil(t, replay)
	requireRunOpsHTTPStatus(t, err, 409)
	require.Zero(t, f.count("SELECT count(*) FROM runs WHERE replay_of_run_id=$1", run))
}

func TestWorkSessionHTTPStreamScopeRevocationAndGap(t *testing.T) {
	f := newWorkSessionWeb(t)
	f.create()
	member := f.add(f.observer, "observer")
	read := f.read(f.observer, f.path()+"/events")
	cursor := read["cursor"].(string)
	next := f.path() + "/events?after=" + url.QueryEscape(cursor)
	require.Empty(t, f.read(f.observer, next)["items"])
	require.Equal(t, 404, f.request(f.owner, "GET", next, nil, nil).Code)
	require.Equal(t, 404, f.request(f.observer, "GET", "/session-events?after="+url.QueryEscape(cursor), nil, nil).Code)
	f.act(f.owner, "send", f.path()+"/messages", f.target(), "", sessionJSON{"text": "secret stream body", "reference": nil})
	batch := f.read(f.observer, next)
	require.False(t, batch["gap"].(bool))
	require.NotEqual(t, cursor, batch["cursor"])
	require.NotEmpty(t, batch["items"])
	for _, item := range batch["items"].([]any) {
		x := item.(sessionJSON)
		require.Len(t, x, 3)
		require.Equal(t, f.session, x["session_id"])
		require.NotContains(t, fmt.Sprint(x), "secret stream body")
	}
	_, err := f.pool.Exec(t.Context(), "UPDATE work_session_streams SET lost_through=last_seq WHERE user_id=$1", f.observer)
	require.NoError(t, err)
	gap := f.read(f.observer, next)
	require.True(t, gap["gap"].(bool))
	require.Empty(t, gap["items"])
	f.act(f.observer, "leave", "/session-invitations/"+member+"/leave", sessionJSON{"member_id": member}, "G3", sessionJSON{})
	require.Equal(t, 404, f.request(f.observer, "GET", next, nil, nil).Code)
	require.Empty(t, f.read(f.observer, "/session-events")["items"])
	require.NotEqual(t, member, f.add(f.observer, "observer"))
	require.Equal(t, 404, f.request(f.observer, "GET", next, nil, nil).Code)
}

func TestWorkSessionPagedHistoryAndIncrementalEventsTrackLiveMembership(t *testing.T) {
	f := newWorkSessionWeb(t)
	f.create()
	send := func(text string) string {
		return f.act(f.owner, "send", f.path()+"/messages", f.target(), "", sessionJSON{"text": text, "reference": nil})["turn_id"].(string)
	}
	oldest, latest := send("earlier"), send("later")
	member := f.add(f.observer, "observer")
	page := f.read(f.observer, f.path()+"/turns?limit=1")
	require.Equal(t, latest, page["items"].([]any)[0].(sessionJSON)["turn_id"])
	next := f.path() + "/turns?limit=1&cursor=" + url.QueryEscape(page["next_cursor"].(string))
	newest := send("after snapshot")
	tail := f.read(f.observer, next)
	require.Equal(t, oldest, tail["items"].([]any)[0].(sessionJSON)["turn_id"])
	require.Nil(t, tail["next_cursor"])
	require.Equal(t, 404, f.request(f.owner, "GET", next, nil, nil).Code)
	start := f.read(f.observer, "/session-events")["cursor"].(string)
	newLogin, err := auth.GenerateToken(f.observer.String(), presenceJWTSecret, 2*time.Hour)
	require.NoError(t, err)
	for _, query := range []string{next, "/session-events?after=" + url.QueryEscape(start)} {
		rec := f.do(presenceCall{method: "GET", path: sessionAPI + query, token: newLogin})
		require.Equal(t, 404, rec.Code)
	}
	_, err = f.pool.Exec(t.Context(), `INSERT INTO run_events(run_id,sequence,event_type,payload)
		SELECT t.run_id,1000+n,'run.message.delta','{"role":"tool","text":"unshared-tool-text"}'
		FROM work_session_turns t CROSS JOIN generate_series(1,105) n WHERE t.id=$1`, newest)
	require.NoError(t, err)
	for _, expected := range []int{100, 5, 0} {
		batch := f.read(f.observer, "/session-events?after="+url.QueryEscape(start))
		require.False(t, batch["gap"].(bool))
		require.Len(t, batch["items"], expected)
		require.NotContains(t, fmt.Sprint(batch), "unshared-tool-text")
		start = batch["cursor"].(string)
	}
	f.act(f.observer, "leave", "/session-invitations/"+member+"/leave", sessionJSON{"member_id": member}, "G3", sessionJSON{})
	require.Equal(t, 404, f.request(f.observer, "GET", next, nil, nil).Code)
	require.NotEqual(t, member, f.add(f.observer, "observer"))
	require.Equal(t, 404, f.request(f.observer, "GET", next, nil, nil).Code)
	current := f.read(f.observer, f.path()+"/turns")["items"].([]any)
	require.Len(t, current, 3)
	require.Equal(t, newest, current[0].(sessionJSON)["turn_id"])
	require.NotContains(t, fmt.Sprint(current), "unshared-tool-text")
}

func TestWorkSessionListDoesNotRevivePreviousGenerationSnapshot(t *testing.T) {
	f := newWorkSessionWeb(t)
	f.create()
	first := f.session
	member := f.add(f.observer, "observer")
	f.create()
	f.add(f.observer, "observer")
	page := f.read(f.observer, "/sessions?limit=1")
	require.Equal(t, f.session, page["items"].([]any)[0].(sessionJSON)["session_id"])
	next := "/sessions?limit=1&cursor=" + url.QueryEscape(page["next_cursor"].(string))
	require.Equal(t, first, f.read(f.observer, next)["items"].([]any)[0].(sessionJSON)["session_id"])
	f.session = first
	f.act(f.observer, "leave", "/session-invitations/"+member+"/leave", sessionJSON{"member_id": member}, "G3", sessionJSON{})
	require.NotEqual(t, member, f.add(f.observer, "observer"))
	require.Empty(t, f.read(f.observer, next)["items"])
	require.Len(t, f.read(f.observer, "/sessions")["items"], 2)
}

func TestWorkSessionP3SharedRootNeverAllowsPrivateWait(t *testing.T) {
	f := newWorkSessionWeb(t)
	f.create()
	_, err := f.pool.Exec(t.Context(), `INSERT INTO interaction_policies(agent_id,owner_id,version,enabled,rules,required_features)
		VALUES($1,$2,1,true,'{"owner":{"question":true},"invited":{"question":true},"public":{"question":true}}',ARRAY['interaction.v1'])`, f.agent.id, f.owner)
	require.NoError(t, err)
	f.act(f.owner, "send", f.path()+"/messages", f.target(), "", sessionJSON{"text": "no private answers", "reference": nil})
	require.Equal(t, 1, f.count(`SELECT count(*) FROM work_session_turns t JOIN run_interaction_policies p ON p.run_id=t.run_id
		WHERE t.session_id=$1 AND NOT p.can_wait AND p.audience='owner'`, f.session))
	f.add(f.observer, "observer")
	require.Empty(t, f.read(f.observer, f.path())["proposals"])
	_, err = f.pool.Exec(t.Context(), "DELETE FROM interaction_policies WHERE agent_id=$1", f.agent.id)
	require.NoError(t, err)
	sent := f.act(f.owner, "send", f.path()+"/messages", f.target(), "", sessionJSON{"text": "second", "reference": nil})
	_, err = f.pool.Exec(t.Context(), `INSERT INTO run_interaction_policies(run_id,agent_id,owner_id,version,audience,can_wait,rule,required_features)
		SELECT run_id,$2,$3,1,'owner',true,'{"question":true}',ARRAY['interaction.v1'] FROM work_session_turns WHERE id=$1`, sent["turn_id"], f.agent.id, f.owner)
	require.Error(t, err)
	require.Zero(t, f.count(`SELECT count(*) FROM work_session_turns t JOIN run_interaction_policies p ON p.run_id=t.run_id WHERE t.session_id=$1 AND p.can_wait`, f.session))
}
