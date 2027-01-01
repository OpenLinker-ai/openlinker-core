package runtime_test

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/coreapi"
	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/OpenLinker-ai/openlinker-core/pkg/usertoken"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workflow"
)

const sharedAgents = "/api/v1/collaboration/shared-agents"
const invitePreview = "/api/v1/collaboration/invitations/preview"
const inviteApply = "/api/v1/collaboration/invitations/apply"

type collaborationFixture struct {
	services *coreapi.Services
	*presenceHarness
	owner, caller     uuid.UUID
	agent             presenceAgent
	settings, members string
}

func newCollaborationFixture(t *testing.T, pool *pgxpool.Pool, target presenceAgent) *collaborationFixture {
	t.Helper()
	t.Setenv("DATABASE_URL", os.Getenv("TEST_DATABASE_URL"))
	t.Setenv("JWT_SECRET", presenceJWTSecret)
	t.Setenv("AVAILABILITY_MONITOR_ENABLED", "false")
	t.Setenv("WORKFLOW_RUN_WORKER_ENABLED", "false")
	t.Setenv("REGISTRY_PROXY_RUN_WORKER_ENABLED", "false")
	t.Setenv("ALLOW_LOCAL_HTTP_ENDPOINTS", "true")
	cfg, err := config.Load()
	require.NoError(t, err)
	cfg.AgentSharingMode = "on"
	cfg.AgentPresenceEnabled = false
	cfg.FrontendURL = "https://platform.example.test"
	e := echo.New()
	e.HTTPErrorHandler = func(err error, c echo.Context) { _ = httpx.SendError(c, err) }
	workers, stop := context.WithCancel(context.Background())
	stop()
	services := coreapi.Register(workers, e, pool, cfg, coreapi.Options{CoreInstanceID: uuid.New()})
	if target.id == uuid.Nil {
		target = insertPresenceAgent(t, pool, insertCreator(t, pool), "private")
	}
	root := "/api/v1/creator/agents/" + target.id.String()
	return &collaborationFixture{services: services,
		presenceHarness: &presenceHarness{t: t, pool: pool, echo: e, cfg: cfg},
		owner:           target.creatorID, caller: insertRuntimeUser(t, pool), agent: target,
		settings: root + "/owner-settings", members: root + "/collaborators",
	}
}

func (f *collaborationFixture) send(actor uuid.UUID, method, path string, body any, want int) map[string]any {
	f.t.Helper()
	token := ""
	if actor != uuid.Nil {
		token = presenceJWT(f.t, actor)
	}
	rec := f.do(presenceCall{method: method, path: path, token: token, body: body})
	require.Equal(f.t, want, rec.Code, "%s %s: %s", method, path, rec.Body.String())
	return decodePresenceObject(f.t, rec.Body.Bytes())
}

func (f *collaborationFixture) enable() {
	f.t.Helper()
	out := f.send(f.owner, "PUT", f.settings, map[string]any{"invitations_enabled": true, "risks_confirmed": true}, 200)
	require.Equal(f.t, true, out["invitations_enabled"])
	require.NotContains(f.t, out, "offline_wait_seconds")
}

func (f *collaborationFixture) invite(role string) (string, map[string]any) {
	f.t.Helper()
	out := f.send(f.owner, "POST", f.members+"/invitations", map[string]any{"role": role}, 201)
	token := out["token"].(string)
	require.GreaterOrEqual(f.t, len(token), 22)
	grant := out["grant"].(map[string]any)
	require.Equal(f.t, "invited", grant["status"])
	require.EqualValues(f.t, 1, grant["version"])
	return token, grant
}

func (f *collaborationFixture) activate(role string) map[string]any {
	f.t.Helper()
	token, grant := f.invite(role)
	pending := f.send(f.caller, "POST", inviteApply, map[string]any{"token": token}, 200)
	require.Equal(f.t, "pending", pending["status"])
	require.NotEmpty(f.t, pending["short_code"])
	require.EqualValues(f.t, 2, pending["version"])
	require.Equal(f.t, grant["id"], pending["id"])
	decision := f.members + "/" + grant["id"].(string) + "/confirm"
	active := f.send(f.owner, "POST", decision, map[string]any{"version": 2}, 200)
	require.Equal(f.t, "active", active["status"])
	require.EqualValues(f.t, 3, active["version"])
	return active
}

func (f *collaborationFixture) revoke(grant map[string]any) map[string]any {
	f.t.Helper()
	return f.send(f.owner, "POST", f.members+"/"+grant["id"].(string)+"/revoke", map[string]any{"version": grant["version"]}, 200)
}

func (f *collaborationFixture) count(sql string, args ...any) int {
	f.t.Helper()
	var n int
	require.NoError(f.t, f.pool.QueryRow(context.Background(), sql, args...).Scan(&n))
	return n
}

func (f *collaborationFixture) exec(sql string, args ...any) {
	f.t.Helper()
	_, err := f.pool.Exec(context.Background(), sql, args...)
	require.NoError(f.t, err)
}

func TestCollaborationInvitationLifecycleAndPrivacy(t *testing.T) {
	f := newCollaborationFixture(t, setupTestDB(t), presenceAgent{})
	f.send(f.caller, "GET", f.members, nil, 404)
	f.send(f.owner, "POST", f.members+"/invitations", map[string]any{"role": "caller"}, 409)
	f.send(f.owner, "PUT", f.settings, map[string]any{"invitations_enabled": true}, 422)
	f.enable()
	f.send(f.owner, "POST", f.members+"/invitations", map[string]any{"role": "admin"}, 422)
	token, grant := f.invite("manager")
	payload := map[string]any{"token": token}
	require.Zero(t, f.count("SELECT count(*) FROM collaboration_grants g WHERE to_jsonb(g)::text LIKE '%' || $1::text || '%'", token))
	f.send(uuid.Nil, "POST", invitePreview, payload, 401)
	f.send(f.caller, "POST", invitePreview, map[string]any{"token": "invalid"}, 404)
	peek := f.send(f.caller, "POST", invitePreview, payload, 200)
	require.Equal(t, f.agent.slug, peek["slug"])
	require.Equal(t, "manager", peek["role"])
	require.NotContains(t, peek, "applicant")
	f.send(f.owner, "POST", inviteApply, payload, 409)
	pending := f.send(f.caller, "POST", inviteApply, payload, 200)
	require.NotEmpty(t, pending["short_code"])
	f.send(f.caller, "POST", inviteApply, payload, 404)
	f.send(f.caller, "POST", invitePreview, payload, 404)
	list := f.getJSON(f.members, f.owner)["items"].([]any)
	require.Len(t, list, 1)
	ownerView := list[0].(map[string]any)
	require.Equal(t, pending["short_code"], ownerView["short_code"])
	applicant := ownerView["applicant"].(map[string]any)
	require.Equal(t, f.caller.String(), applicant["id"])
	require.Contains(t, applicant["email"], "@example.com")
	require.Equal(t, "Runtime User", applicant["name"])
	require.NotContains(t, ownerView, "token")
	require.Equal(t, 1, f.count("SELECT count(*) FROM notifications WHERE user_id=$1 AND kind='collaboration_applied'", f.owner))
	confirm := f.members + "/" + grant["id"].(string) + "/confirm"
	f.send(f.owner, "POST", confirm, map[string]any{"version": 1}, 409)
	f.send(f.caller, "POST", confirm, map[string]any{"version": 2}, 404)
	f.exec("UPDATE users SET disabled_at=now() WHERE id=$1", f.caller)
	f.send(f.owner, "POST", confirm, map[string]any{"version": 2}, 409)
	f.exec("UPDATE users SET disabled_at=NULL WHERE id=$1", f.caller)
	active := f.send(f.owner, "POST", confirm, map[string]any{"version": 2}, 200)
	f.send(f.owner, "POST", confirm, map[string]any{"version": 2}, 409)
	require.Equal(t, 1, f.count("SELECT count(*) FROM notifications WHERE user_id=$1 AND kind='collaboration_confirmed'", f.caller))
	require.Len(t, f.getJSON(sharedAgents, f.caller)["items"], 1)
	shared := f.getJSON(sharedAgents+"/by-slug/"+f.agent.slug, f.caller)
	require.Equal(t, f.agent.id.String(), shared["id"])
	require.Equal(t, "manager", shared["role"])
	require.Equal(t, true, shared["can_run"])
	require.Equal(t, "offline", shared["connection_status"])
	require.NotContains(t, shared, "endpoint_url")
	stranger := insertRuntimeUser(t, f.pool)
	require.Equal(t, 404, f.get(sharedAgents+"/by-slug/"+f.agent.slug, stranger).Code)
	token2, _ := f.invite("caller")
	f.send(f.caller, "POST", inviteApply, map[string]any{"token": token2}, 409)
	f.cfg.AgentSharingMode = "drain"
	f.send(f.owner, "POST", f.members+"/invitations", map[string]any{"role": "caller"}, 409)
	f.send(stranger, "POST", inviteApply, map[string]any{"token": token2}, 409)
	require.Equal(t, 403, f.startRun(f.caller, f.agent.id, "draining").Code)
	require.Len(t, f.getJSON(sharedAgents, f.caller)["items"], 1)
	closed := f.revoke(active)
	require.Equal(t, "revoked", closed["status"])
	require.EqualValues(t, 4, closed["version"])
	require.Empty(t, f.getJSON(sharedAgents, f.caller)["items"])
}

func TestCollaborationConcurrentApplicationExpiryBoundariesAndLimits(t *testing.T) {
	f := newCollaborationFixture(t, setupTestDB(t), presenceAgent{})
	f.enable()
	token, g := f.invite("caller")
	start := make(chan struct{})
	done := make(chan int, 2)
	for _, user := range []uuid.UUID{f.caller, insertRuntimeUser(t, f.pool)} {
		jwt := presenceJWT(t, user)
		go func() {
			<-start
			rec := f.do(presenceCall{method: "POST", path: inviteApply, token: jwt, body: map[string]any{"token": token}})
			done <- rec.Code
		}()
	}
	close(start)
	require.ElementsMatch(t, []int{200, 404}, []int{<-done, <-done})
	f.exec("UPDATE collaboration_grants SET expires_at=now()-interval '1 second' WHERE id=$1", g["id"])
	f.send(f.owner, "POST", f.members+"/"+g["id"].(string)+"/confirm", map[string]any{"version": 2}, 409)
	expired := f.getJSON(f.members, f.owner)["items"].([]any)[0].(map[string]any)
	require.Equal(t, "expired", expired["status"])
	require.EqualValues(t, 3, expired["version"])
	token2, g2 := f.invite("caller")
	f.send(f.caller, "POST", inviteApply, map[string]any{"token": token2}, 200)
	declined := f.send(f.owner, "POST", f.members+"/"+g2["id"].(string)+"/decline", map[string]any{"version": 2}, 200)
	require.Equal(t, "declined", declined["status"])
	require.Equal(t, 1, f.count("SELECT count(*) FROM notifications WHERE user_id=$1 AND kind='collaboration_declined'", f.caller))
	for i := 2; i < 20; i++ {
		f.invite("caller")
	}
	f.send(f.owner, "POST", f.members+"/invitations", map[string]any{"role": "caller"}, 429)
	require.Equal(t, 20, f.count("SELECT count(*) FROM collaboration_grants WHERE resource_id=$1", f.agent.id))
}

func TestCollaborationRunBasisRevocationAndOwnerPriority(t *testing.T) {
	f := newCollaborationFixture(t, setupTestDB(t), presenceAgent{})
	f.enable()
	grant := f.activate("caller")
	ctx := context.Background()
	key := "granted-request"
	id := f.startRunID(f.caller, f.agent.id, key)
	assertBasis := func(id uuid.UUID, basis string) {
		t.Helper()
		var got string
		require.NoError(t, f.pool.QueryRow(ctx, "SELECT basis FROM run_authorization_basis WHERE run_id=$1", id).Scan(&got))
		require.Equal(t, basis, got)
	}
	assertBasis(id, "grant")
	require.Equal(t, 1, f.count("SELECT count(*) FROM run_authorization_basis WHERE run_id=$1 AND grant_id=$2 AND grant_version=3 AND required_feature='collab_callers.v1'", id, grant["id"]))
	require.Equal(t, 1, f.count("SELECT count(*) FROM a2a_context_mappings WHERE run_id=$1", id))
	require.Zero(t, f.count("SELECT count(*) FROM runs WHERE id=$1 AND request_metadata::text LIKE '%' || $2::text || '%'", id, grant["id"]))
	for _, sql := range []string{"DELETE FROM run_authorization_basis WHERE run_id=$1", "UPDATE run_authorization_basis SET basis=basis WHERE run_id=$1"} {
		_, err := f.pool.Exec(ctx, sql, id)
		require.Error(t, err)
	}
	assertBasis(f.startRunID(f.owner, f.agent.id, "owned"), "owner")
	f.exec("UPDATE agents SET visibility='public' WHERE id=$1", f.agent.id)
	publicID := f.startRunID(f.caller, f.agent.id, "public")
	assertBasis(publicID, "public")
	f.exec("UPDATE agents SET visibility='unlisted' WHERE id=$1", f.agent.id)
	unlistedID := f.startRunID(f.caller, f.agent.id, "link")
	assertBasis(unlistedID, "unlisted")
	f.exec("UPDATE agents SET visibility='private' WHERE id=$1", f.agent.id)
	denied, err := runtime.NewService(f.pool, f.cfg).StartRun(ctx, f.caller, &runtime.RunRequest{AgentID: f.agent.id.String(), IdempotencyKey: "plain", Input: map[string]any{"text": "plain"}, Metadata: map[string]any{"source": "web", "grant_id": grant["id"]}}, "web")
	require.Error(t, err)
	require.Nil(t, denied)
	f.send(f.owner, "PUT", f.settings, map[string]any{"invitations_enabled": false}, 200)
	require.Equal(t, 403, f.startRun(f.caller, f.agent.id, "blocked").Code)
	require.Equal(t, id, f.startRunID(f.caller, f.agent.id, key))
	f.enable()
	closeResult := f.revoke(grant)
	require.Equal(t, "stopped", closeResult["stop_status"])
	require.Equal(t, id, f.startRunID(f.caller, f.agent.id, key))
	require.Equal(t, 403, f.startRun(f.caller, f.agent.id, "new").Code)
	require.Equal(t, "canceled", f.getJSON("/api/v1/runs/"+id.String(), f.caller)["status"])
	require.Equal(t, 2, f.count("SELECT count(*) FROM runs WHERE id=ANY($1) AND status='running'", []uuid.UUID{publicID, unlistedID}))
	require.Equal(t, 1, f.count("SELECT count(*) FROM run_cancellations WHERE run_id=$1 AND requested_by_id=$2 AND state='stopped'", id, f.owner))
}

func TestCollaborationWorkerRequiresEvidenceAndOptIn(t *testing.T) {
	pool, _, leases, principal, target := dryRunReadyFixture(t)
	f := newCollaborationFixture(t, pool, presenceAgent{id: target.ID, creatorID: target.CreatorID, slug: target.Slug})
	f.enable()
	grant := f.activate("caller")
	ctx := context.Background()
	sync := f.do(presenceCall{method: "POST", path: "/api/v1/run", token: presenceJWT(t, f.caller), headers: map[string]string{"Idempotency-Key": "sync-attempt"}, body: map[string]any{"agent_id": target.ID, "input": map[string]any{"text": "sync"}}})
	require.Equal(t, 409, sync.Code, sync.Body.String())
	require.Contains(t, sync.Body.String(), "RUNTIME_FEATURE_REQUIRED")
	id := f.startRunID(f.caller, target.ID, "waiting")
	require.Equal(t, "missing_feature", f.getJSON("/api/v1/runs/"+id.String(), f.caller)["waiting_reason"])
	require.Equal(t, 1, f.count("SELECT count(*) FROM notifications WHERE user_id=$1 AND payload->>'required_feature'='collab_callers.v1'", f.owner))
	offer, err := leases.ClaimOffer(ctx, principal)
	require.NoError(t, err)
	require.Nil(t, offer)
	verifyOffer := func(credential bool, wrongID bool) error {
		tx, err := pool.Begin(ctx)
		require.NoError(t, err)
		defer tx.Rollback(ctx)
		attemptID := uuid.New()
		if credential {
			proofID := attemptID
			if wrongID {
				proofID = uuid.New()
			}
			_, err = tx.Exec(ctx, "SELECT set_config('openlinker.collaboration_attempt',$1,true)", proofID.String())
			require.NoError(t, err)
		}
		_, err = db.New(tx).CreateRuntimeRunOffer(ctx, db.CreateRuntimeRunOfferParams{
			AttemptID: attemptID, LeaseID: uuid.New(), CoreInstanceID: principal.CoreInstanceID,
			OfferTtlMs: 5000, LeaseTtlMs: 30000, AttemptTtlMs: 60000, RuntimeSessionID: principal.RuntimeSessionID,
			RunID: id, NodeID: principal.NodeID, CredentialID: principal.CredentialID, WorkerID: principal.WorkerID,
		})
		return err
	}
	require.ErrorContains(t, verifyOffer(false, false), "collaboration")
	require.ErrorContains(t, verifyOffer(true, false), "collaboration")
	leases, principal = f.worker(principal)
	require.ErrorContains(t, verifyOffer(false, false), "collaboration")
	require.ErrorContains(t, verifyOffer(true, true), "collaboration")
	require.NoError(t, verifyOffer(true, false))
	offer, err = leases.ClaimOffer(ctx, principal)
	require.NoError(t, err)
	require.NotNil(t, offer)
	require.Equal(t, id, offer.AttemptIdentity.RunID)
	raw, err := json.Marshal(offer)
	require.NoError(t, err)
	require.NotContains(t, string(raw), grant["id"].(string))
	require.NotContains(t, string(raw), "collab_callers.v1")
	again, err := leases.ClaimOffer(ctx, principal)
	require.NoError(t, err)
	require.Equal(t, offer.AttemptIdentity, again.AttemptIdentity)
	require.Equal(t, "requested", f.revoke(grant)["stop_status"])
	require.Equal(t, 1, f.count("SELECT count(*) FROM runs WHERE id=$1 AND status='canceled'", id))
	_, err = leases.AckAssignment(ctx, principal, runtime.RunAssignmentAckPayload{AttemptIdentity: offer.AttemptIdentity})
	require.Error(t, err)
}

func (f *collaborationFixture) sources() {
	f.t.Helper()
	f.cfg.WorkItemsMode = "on"
	f.cfg.WorkSourcesEnabled = true
	f.cfg.WorkP1SourcesEnabled = true
	f.exec("UPDATE work_mode SET mode='on',ready=true,verified=true,sources_enabled=true,p1_sources_enabled=true WHERE singleton")
	f.exec("INSERT INTO work_accounts(user_id,epoch,eligible,applicant_ref) VALUES ($1,1,true,$2) ON CONFLICT (user_id) DO UPDATE SET eligible=true,invalidated_at=NULL", f.caller, uuid.NewString())
}

func TestCollaborationWebOriginFirstInsertAndSourceFailure(t *testing.T) {
	pool := setupTestDB(t)
	owner := insertCreator(t, pool)
	server := httptest.NewServer(mockEndpointReturning(200, `{"output":{"text":"synthetic result"}}`))
	t.Cleanup(server.Close)
	ctx := context.Background()
	agentID := insertAgent(t, pool, owner, server.URL, 0, "approved")
	f := newCollaborationFixture(t, pool, presenceAgent{id: agentID, creatorID: owner})
	f.sources()
	run := func(key string) uuid.UUID {
		t.Helper()
		rec := f.do(presenceCall{method: "POST", path: "/api/v1/run", token: presenceJWT(t, f.caller), headers: map[string]string{"Idempotency-Key": key}, body: map[string]any{"agent_id": agentID, "input": map[string]any{"text": "sync"}}})
		require.Contains(t, []int{200, 201}, rec.Code, rec.Body.String())
		body := decodePresenceObject(t, rec.Body.Bytes())
		require.Equal(t, "success", body["status"])
		return uuid.MustParse(body["run_id"].(string))
	}
	losses := runtime.RunOriginLosses()
	first := run("web-first")
	require.Equal(t, 1, f.count(`SELECT count(*) FROM work_run_origins o JOIN runs r ON r.id=o.run_id
WHERE o.run_id=$1 AND o.user_id=$2 AND o.basis='public' AND o.status='success'
AND o.finished_at=r.finished_at AND o.expires_at=o.created_at+interval '180 days'`, first, f.caller))
	require.Equal(t, first, run("web-first"))
	f.exec("DELETE FROM work_run_origins WHERE run_id=$1", first)
	require.Equal(t, first, run("web-first"))
	require.Zero(t, f.count("SELECT count(*) FROM work_run_origins WHERE run_id=$1", first))
	f.cfg.WorkSourcesEnabled = false
	off := run("sources-off")
	f.cfg.WorkSourcesEnabled = true
	require.Equal(t, off, run("sources-off"))
	require.Zero(t, f.count("SELECT count(*) FROM work_run_origins WHERE run_id=$1", off))
	lock, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer lock.Rollback(ctx)
	_, err = lock.Exec(ctx, "SELECT user_id FROM work_accounts WHERE user_id=$1 FOR UPDATE", f.caller)
	require.NoError(t, err)
	started := time.Now()
	skipped := run("nonblocking")
	require.Less(t, time.Since(started), 2*time.Second)
	require.NoError(t, lock.Rollback(ctx))
	require.Zero(t, f.count("SELECT count(*) FROM work_run_origins WHERE run_id=$1", skipped))
	require.Equal(t, losses+1, runtime.RunOriginLosses())
	f.exec(`CREATE FUNCTION reject_test_origin() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RAISE EXCEPTION 'synthetic proof failure'; END$$;
CREATE TRIGGER reject_test_origin BEFORE INSERT ON work_run_origins FOR EACH ROW EXECUTE FUNCTION reject_test_origin()`)
	t.Cleanup(func() { _, _ = pool.Exec(ctx, "DROP FUNCTION IF EXISTS reject_test_origin() CASCADE") })
	broken := run("proof-failure")
	require.Zero(t, f.count("SELECT count(*) FROM work_run_origins WHERE run_id=$1", broken))
	f.exec("DROP FUNCTION reject_test_origin() CASCADE")
	require.Equal(t, broken, run("proof-failure"))
	require.Equal(t, losses+2, runtime.RunOriginLosses())
	f.exec("UPDATE agents SET visibility='private' WHERE id=$1", agentID)
	f.enable()
	grant := f.activate("caller")
	privateID := run("private")
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_run_origins WHERE run_id=$1 AND grant_id=$2 AND status='success' AND grant_version=3", privateID, grant["id"]))
	f.exec("UPDATE agents SET visibility='public' WHERE id=$1", agentID)
	publicID := run("public")
	f.revoke(grant)
	require.Zero(t, f.count("SELECT count(*) FROM work_run_origins WHERE run_id=$1", privateID))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_run_origins WHERE run_id=$1 AND grant_id IS NULL AND basis='public'", publicID))
	result, err := newTestService(t, pool).Run(ctx, f.caller, &runtime.RunRequest{AgentID: agentID.String(), Input: map[string]any{"text": "spoof"}, Metadata: map[string]any{"source": "web", "entry": "rest_sync"}, CreationProtocol: "rest", CreationMethod: "runs.create", IdempotencyKey: "spoof-attempt"}, "web")
	require.NoError(t, err)
	require.Zero(t, f.count("SELECT count(*) FROM work_run_origins WHERE run_id=$1", result.RunID))
}

func TestCollaborationConcurrentIdempotencyAndRevocationTree(t *testing.T) {
	f := newCollaborationFixture(t, setupTestDB(t), presenceAgent{})
	f.enable()
	f.sources()
	grant := f.activate("caller")
	call := presenceCall{method: "POST", path: "/api/v1/runs", token: presenceJWT(t, f.caller), body: map[string]any{"agent_id": f.agent.id, "input": map[string]any{"text": "concurrent"}}, headers: map[string]string{"Idempotency-Key": "collaboration-race"}}
	results := make(chan *httptest.ResponseRecorder, 2)
	start := make(chan struct{})
	for range 2 {
		go func() { <-start; results <- f.do(call) }()
	}
	close(start)
	var root string
	for range 2 {
		rec := <-results
		require.Contains(t, []int{200, 201, 202}, rec.Code, rec.Body.String())
		id := decodePresenceObject(t, rec.Body.Bytes())["run_id"].(string)
		if root != "" {
			require.Equal(t, root, id)
		}
		root = id
	}
	require.Equal(t, 1, f.count("SELECT count(*) FROM run_authorization_basis WHERE grant_id=$1", grant["id"]))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_run_origins WHERE grant_id=$1", grant["id"]))
	other := insertPresenceAgent(t, f.pool, f.owner, "public")
	mid := f.startRunID(f.caller, other.id, "middle")
	leaf := f.startRunID(f.caller, other.id, "leaf")
	f.exec("INSERT INTO run_delegations(child_run_id,parent_run_id,caller_agent_id,reason) VALUES ($1,$2,$3,'test'),($4,$1,$5,'test')", mid, root, f.agent.id, leaf, other.id)
	rec := f.do(presenceCall{method: "POST", path: "/api/v1/runs/" + mid.String() + "/cancel", token: presenceJWT(t, f.caller), body: map[string]any{"reason": "synthetic"}})
	require.Contains(t, []int{200, 202}, rec.Code, rec.Body.String())
	f.revoke(grant)
	require.Equal(t, 3, f.count("SELECT count(*) FROM runs WHERE id=ANY($1) AND status='canceled'", []uuid.UUID{uuid.MustParse(root), mid, leaf}))
	require.Equal(t, 2, f.count("SELECT count(*) FROM run_cancellations WHERE requested_by_id=$1", f.owner))
}

func TestCollaborationTokenSnapshotAndManagerProjection(t *testing.T) {
	f := newCollaborationFixture(t, setupTestDB(t), presenceAgent{})
	f.enable()
	tokens := usertoken.NewService(f.pool)
	tokens.SetAgentSharingMode("on")
	issue := func(scopes ...string) string {
		t.Helper()
		tok, err := tokens.Create(context.Background(), f.caller, &usertoken.CreateRequest{Name: "collab", Scopes: scopes})
		require.NoError(t, err)
		return tok.PlaintextToken
	}
	before := issue("agents:read", "runs:read", "agents:run", "shared-agents:run")
	grant := f.activate("manager")
	after := issue("agents:read", "runs:read", "agents:run", "shared-agents:run")
	readOnly := issue("agents:read")
	runOnly := issue("agents:run")
	sharedOnly := issue("shared-agents:run")
	invoke := func(token string) *httptest.ResponseRecorder {
		t.Helper()
		return f.do(presenceCall{method: "POST", path: "/api/v1/runs", token: token, headers: map[string]string{"Idempotency-Key": uuid.NewString()}, body: map[string]any{"agent_id": f.agent.id, "input": map[string]any{"text": "only the caller should see this"}}})
	}
	for _, token := range []string{before, runOnly, sharedOnly} {
		require.Equal(t, 403, invoke(token).Code)
	}
	response := invoke(after)
	require.Contains(t, []int{200, 201, 202}, response.Code, response.Body.String())
	id := decodePresenceObject(t, response.Body.Bytes())["run_id"].(string)
	require.Zero(t, f.count("SELECT count(*) FROM work_run_origins WHERE run_id=$1", id))
	f.exec(`INSERT INTO agent_availability_alerts(agent_id,creator_id,alert_type,severity,availability_status,title,message,last_error)
VALUES($1,$2,'availability_failed','warning','degraded','test','private detail','private endpoint failure')`, f.agent.id, f.owner)
	ownerRun := f.startRunID(f.owner, f.agent.id, "owner-only")
	for _, path := range []string{"/runs", "/alerts"} {
		for _, token := range []string{before, readOnly, after} {
			rec := f.do(presenceCall{method: "GET", path: sharedAgents + "/" + f.agent.id.String() + path, token: token})
			if token != after {
				require.Equal(t, 404, rec.Code, rec.Body.String())
				continue
			}
			require.Equal(t, 200, rec.Code, rec.Body.String())
			require.NotEmpty(t, decodePresenceObject(t, rec.Body.Bytes())["items"])
			for _, secret := range []string{"private detail", "private endpoint failure", "only the caller", "synthetic waiting input", "error_message", "last_error"} {
				require.NotContains(t, rec.Body.String(), secret)
			}
		}
	}
	require.Contains(t, []int{403, 404}, f.get("/api/v1/runs/"+ownerRun.String(), f.caller).Code)
	f.revoke(grant)
	f.activate("caller")
	require.Equal(t, 403, invoke(after).Code)
	f.exec("UPDATE agents SET visibility='public' WHERE id=$1", f.agent.id)
	require.Contains(t, []int{200, 201, 202}, invoke(runOnly).Code)
}

func TestCollaborationCLIFreezesDisplayedGrants(t *testing.T) {
	f := newCollaborationFixture(t, setupTestDB(t), presenceAgent{})
	f.enable()
	original := f.activate("caller")
	verifier := strings.Repeat("a", 48)
	challenge := sha256.Sum256([]byte(verifier))
	started := f.send(uuid.Nil, "POST", "/api/v1/cli-auth/start", map[string]any{
		"code_challenge": base64.RawURLEncoding.EncodeToString(challenge[:]), "code_challenge_method": "S256", "scopes": []string{"agents:read", "agents:run", "shared-agents:run"},
	}, 201)
	inspect := func() map[string]any {
		return f.send(f.caller, "POST", "/api/v1/cli-auth/request", map[string]any{"user_code": started["user_code"]}, 200)
	}
	decide := func(digest any, status int) map[string]any {
		return f.send(f.caller, "POST", "/api/v1/cli-auth/decision", map[string]any{"user_code": started["user_code"], "approve": true, "collaboration_digest": digest}, status)
	}
	shown := inspect()
	require.Len(t, shown["collaboration_grants"], 1)
	require.NotEmpty(t, shown["collaboration_digest"])
	decide("tampered", 400)
	f.revoke(original)
	second := f.activate("manager")
	decide(shown["collaboration_digest"], 400)
	shown = inspect()
	require.Equal(t, "approved", decide(shown["collaboration_digest"], 200)["status"])
	f.revoke(second)
	f.activate("caller")
	issued := f.send(uuid.Nil, "POST", "/api/v1/cli-auth/token", map[string]any{
		"grant_type": "urn:ietf:params:oauth:grant-type:device_code", "code_verifier": verifier, "device_code": started["device_code"],
	}, 200)
	rec := f.do(presenceCall{method: "GET", path: sharedAgents, token: issued["access_token"].(string)})
	require.Equal(t, 200, rec.Code, rec.Body.String())
	require.Empty(t, decodePresenceObject(t, rec.Body.Bytes())["items"])
}

func TestCollaborationBasisCannotBeBackfilledOrForged(t *testing.T) {
	f := newCollaborationFixture(t, setupTestDB(t), presenceAgent{})
	f.enable()
	grant := f.activate("caller")
	ctx := context.Background()
	legacy := func(tx pgx.Tx, id uuid.UUID, user uuid.UUID) error {
		hash := sha256.Sum256(id[:])
		_, err := db.New(tx).CreateRun(ctx, db.CreateRunParams{
			IdempotencyKeyHash: hash[:], IdempotencyFingerprint: hash[:],
			ID: id, UserID: user, AgentID: f.agent.id, Source: "web", Input: []byte("{}"),
			RequestMetadata:        []byte(`{"basis":"grant","required_feature":"collab_callers.v1"}`),
			ConnectionModeSnapshot: "runtime", MaxOfferCount: 20, MaxAttempts: 3, DispatchDeadlineAfterMs: 600000, RunDeadlineAfterMs: 3600000,
		})
		return err
	}
	proof := func(tx pgx.Tx, id uuid.UUID, version int) {
		body, err := json.Marshal(map[string]any{"run_id": id, "basis": "grant", "grant_id": grant["id"], "grant_version": version})
		require.NoError(t, err)
		_, err = tx.Exec(ctx, "SELECT set_config('openlinker.run_creation',$1,true)", string(body))
		require.NoError(t, err)
	}
	t.Run("savepoint-visible-only-to-creating-transaction", func(t *testing.T) {
		tx, err := f.pool.Begin(ctx)
		require.NoError(t, err)
		defer tx.Rollback(ctx)
		id := uuid.New()
		err = pgx.BeginFunc(ctx, tx, func(sp pgx.Tx) error {
			proof(sp, id, 3)
			return legacy(sp, id, f.caller)
		})
		require.NoError(t, err)
		var basis string
		require.NoError(t, tx.QueryRow(ctx, "SELECT basis FROM run_authorization_basis WHERE run_id=$1", id).Scan(&basis))
		require.Equal(t, "grant", basis)
		require.NoError(t, tx.Rollback(ctx))
		require.Zero(t, f.count("SELECT count(*) FROM run_authorization_basis WHERE run_id=$1", id))
	})
	legacyID := uuid.New()
	require.NoError(t, pgx.BeginFunc(ctx, f.pool, func(tx pgx.Tx) error { return legacy(tx, legacyID, f.caller) }))
	require.Zero(t, f.count("SELECT count(*) FROM run_authorization_basis WHERE run_id=$1", legacyID))
	_, err := f.pool.Exec(ctx, "INSERT INTO run_authorization_basis(run_id,basis) VALUES ($1,'owner')", legacyID)
	require.Error(t, err)
	err = pgx.BeginFunc(ctx, f.pool, func(tx pgx.Tx) error {
		id := uuid.New()
		require.NoError(t, legacy(tx, id, f.caller))
		proof(tx, id, 3)
		_, err := tx.Exec(ctx, `CREATE TEMP TABLE late_proof(id uuid) ON COMMIT DROP;
CREATE FUNCTION pg_temp.late_basis() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN
INSERT INTO run_authorization_basis(run_id,basis,grant_id,grant_version,required_feature)
SELECT NEW.id,'grant',id,version,'collab_callers.v1' FROM collaboration_grants WHERE status='active';
RETURN NULL; END$$;
CREATE TRIGGER late_basis AFTER INSERT ON late_proof FOR EACH ROW EXECUTE FUNCTION pg_temp.late_basis()`)
		require.NoError(t, err)
		_, err = tx.Exec(ctx, "INSERT INTO late_proof(id) VALUES ($1)", id)
		return err
	})
	require.ErrorContains(t, err, "authorization basis")
	for _, kind := range []string{"wrong_run", "wrong_version", "wrong_grantee", "revoked"} {
		if kind == "revoked" {
			f.revoke(grant)
		}
		err = pgx.BeginFunc(ctx, f.pool, func(tx pgx.Tx) error {
			id, who, version := uuid.New(), f.caller, 3
			if kind == "wrong_version" {
				version = 2
			}
			if kind == "wrong_grantee" {
				who = f.owner
			}
			proof(tx, id, version)
			if kind == "wrong_run" {
				id = uuid.New()
			}
			return legacy(tx, id, who)
		})
		require.ErrorContains(t, err, "authorization basis", kind)
	}
}

func TestCollaborationBrowserAndTokenInviteBoundary(t *testing.T) {
	f := newCollaborationFixture(t, setupTestDB(t), presenceAgent{})
	f.exec("UPDATE agents SET browser_execution_profile=true WHERE id=$1", f.agent.id)
	f.send(f.owner, http.MethodPut, f.settings, map[string]any{"invitations_enabled": true, "risks_confirmed": true}, 409)
	f.send(f.owner, http.MethodPost, f.members+"/invitations", map[string]any{"role": "caller"}, 409)
	tokens := usertoken.NewService(f.pool)
	tokens.SetAgentSharingMode("on")
	owner, err := tokens.Create(context.Background(), f.owner, &usertoken.CreateRequest{Name: "limited", Scopes: []string{"agents:read"}})
	require.NoError(t, err)
	rec := f.do(presenceCall{method: "GET", path: f.members, token: owner.PlaintextToken})
	require.Equal(t, 404, rec.Code)
	rec = f.do(presenceCall{method: "PUT", path: f.settings, token: owner.PlaintextToken, body: map[string]any{"invitations_enabled": false}})
	require.Equal(t, 404, rec.Code)
	rec = f.do(presenceCall{method: "POST", path: invitePreview, token: owner.PlaintextToken, body: map[string]any{"token": "synthetic"}})
	require.Equal(t, 404, rec.Code)
}
func TestCollaborationRemoteMCPOriginRestrictionAndReauthorization(t *testing.T) {
	pool := setupTestDB(t)
	owner := insertCreator(t, pool)
	requests := make(chan string, 8)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(400)
			return
		}
		requests <- string(body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","result":{"structuredContent":{"answer":"synthetic MCP output"}}}`))
	}))
	t.Cleanup(server.Close)
	id := insertAgent(t, pool, owner, server.URL, 0, "approved")
	f := newCollaborationFixture(t, pool, presenceAgent{id: id, creatorID: owner})
	f.exec("UPDATE agents SET visibility='private',connection_mode='mcp_server',mcp_tool_name='analyze' WHERE id=$1", id)
	f.enable()
	f.sources()
	grant := f.activate("caller")
	run := func(key string) string {
		t.Helper()
		req := f.newCall(key)
		req.path = "/api/v1/run"
		rec := f.do(req)
		require.Contains(t, []int{200, 201}, rec.Code, rec.Body.String())
		result := decodePresenceObject(t, rec.Body.Bytes())
		require.Equal(t, "success", result["status"])
		return result["run_id"].(string)
	}
	first := run("remote-mcp")
	require.Equal(t, 1, f.count(`SELECT count(*) FROM run_authorization_basis b JOIN run_attempts a ON a.run_id=b.run_id
   JOIN work_run_origins o ON o.run_id=b.run_id
   WHERE b.run_id=$1 AND a.executor_type='core_mcp' AND a.outcome='success' AND b.required_feature IS NULL
   AND b.grant_id=$2 AND b.grant_version=3 AND o.entry='rest_sync' AND o.status='success'`, first, grant["id"]))
	f.exec("UPDATE work_mode SET p1_sources_enabled=false WHERE singleton")
	require.Zero(t, f.count("SELECT count(*) FROM work_run_origins WHERE run_id=$1", first))
	during := run("without-joint-approval")
	f.exec("UPDATE work_mode SET p1_sources_enabled=true WHERE singleton")
	require.Equal(t, during, run("without-joint-approval"))
	require.Zero(t, f.count("SELECT count(*) FROM work_run_origins WHERE run_id=$1", during))
	next := run("current-account")
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_run_origins WHERE run_id=$1", next))
	f.exec("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", f.caller)
	require.Zero(t, f.count("SELECT count(*) FROM work_run_origins WHERE user_id=$1", f.caller))
	f.exec("UPDATE users SET disabled_at=NULL WHERE id=$1", f.caller)
	require.Equal(t, next, run("current-account"))
	require.Zero(t, f.count("SELECT count(*) FROM work_run_origins WHERE user_id=$1", f.caller))
	restored := run("restored")
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_run_origins WHERE run_id=$1 AND epoch>1", restored))
	f.send(f.owner, "PUT", f.settings, map[string]any{"invitations_enabled": false}, 200)
	f.enable()
	require.Zero(t, f.count("SELECT count(*) FROM work_run_origins WHERE run_id=$1", restored))
	require.Equal(t, restored, run("restored"))
	require.Zero(t, f.count("SELECT count(*) FROM work_run_origins WHERE run_id=$1", restored))
	require.Len(t, requests, 4)
	for range 4 {
		body := <-requests
		require.Contains(t, body, "tools/call")
		require.NotContains(t, body, grant["id"].(string))
		require.NotContains(t, body, "collab_callers.v1")
	}
}
func TestCollaborationManagerSummariesExcludePrivateWorkflowChildren(t *testing.T) {
	pool := setupTestDB(t)
	ctx := context.Background()
	owner := insertCreator(t, pool)
	id := insertAgent(t, pool, owner, "https://example.test/flow", 0, "approved")
	f := newCollaborationFixture(t, pool, presenceAgent{id: id, creatorID: owner})
	f.enable()
	f.activate("manager")
	f.exec(`INSERT INTO agent_availability_snapshots(agent_id,availability_status,last_successful_run_at,last_checked_at,consecutive_failures)
  VALUES($1,'healthy',now(),now(),0) ON CONFLICT (agent_id) DO UPDATE SET availability_status='healthy'`, id)
	engine := workflow.NewService(pool, newTestService(t, pool))
	approved, err := engine.CreateWorkflow(ctx, owner, &workflow.CreateWorkflowRequest{Name: "restricted", Nodes: []workflow.WorkflowNodeRequest{{Key: "worker", AgentID: id}}})
	require.NoError(t, err)
	parent := uuid.New()
	child := insertRunningRun(t, pool, owner, id)
	insertRunningRun(t, pool, f.caller, id)
	f.exec("INSERT INTO workflow_runs(id,user_id,workflow_id,workflow_version_id,status,max_attempts,input) VALUES($1,$2,$3,$4,'pending',1,'{}')", parent, owner, approved.ID, approved.VersionID)
	f.exec("INSERT INTO workflow_private_runs(run_id) VALUES($1)", parent)
	f.exec("INSERT INTO workflow_private_children(run_id,workflow_run_id) VALUES($1,$2)", child, parent)
	items := f.getJSON(sharedAgents+"/"+id.String()+"/runs", f.caller)["items"].([]any)
	require.Len(t, items, 1)
	require.Equal(t, f.caller.String(), items[0].(map[string]any)["caller_id"])
}
