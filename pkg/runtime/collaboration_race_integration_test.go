package runtime_test

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/agentgrant"
	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/OpenLinker-ai/openlinker-core/pkg/usertoken"
)

func (f *collaborationFixture) blockedBy(pid int32) int32 {
	f.t.Helper()
	var waiter int32
	require.Eventually(f.t, func() bool {
		err := f.pool.QueryRow(context.Background(), `SELECT pid FROM pg_stat_activity
    WHERE datname=current_database() AND $1=ANY(pg_blocking_pids(pid)) LIMIT 1`, pid).Scan(&waiter)
		return err == nil
	}, 5*time.Second, 10*time.Millisecond)
	return waiter
}

func (f *collaborationFixture) concurrently(request presenceCall) <-chan *httptest.ResponseRecorder {
	response := make(chan *httptest.ResponseRecorder, 1)
	go func() { response <- f.do(request) }()
	return response
}

func (f *collaborationFixture) revokeCall(grant map[string]any) presenceCall {
	return presenceCall{method: "POST", token: presenceJWT(f.t, f.owner), path: f.members + "/" + grant["id"].(string) + "/revoke", body: map[string]any{"version": grant["version"]}}
}

func (f *collaborationFixture) newCall(key string) presenceCall {
	return presenceCall{method: "POST", path: "/api/v1/runs", token: presenceJWT(f.t, f.caller), headers: map[string]string{"Idempotency-Key": key}, body: map[string]any{"agent_id": f.agent.id, "input": map[string]any{"text": "synthetic waiting input"}}}
}

func TestCollaborationRevokeCreationOrdering(t *testing.T) {
	for _, first := range []string{"run", "revocation"} {
		t.Run(first, func(t *testing.T) {
			f := newCollaborationFixture(t, setupTestDB(t), presenceAgent{})
			f.enable()
			f.sources()
			grant := f.activate("caller")
			ctx := context.Background()
			existing := f.startRunID(f.caller, f.agent.id, "existing")
			require.Error(t, agentgrant.CheckDrain(ctx, f.pool, "off"))
			require.NoError(t, agentgrant.CheckDrain(ctx, f.pool, "drain"))
			lock, err := f.pool.Begin(ctx)
			require.NoError(t, err)
			defer lock.Rollback(ctx)
			var creation, revocation <-chan *httptest.ResponseRecorder
			var pid int32
			require.NoError(t, lock.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid))
			if first == "run" {
				f.exec(`CREATE FUNCTION pause_collaboration_insert() RETURNS trigger LANGUAGE plpgsql AS $$
       BEGIN PERFORM pg_advisory_xact_lock(37930119); RETURN NEW; END$$;
       CREATE TRIGGER pause_collaboration_insert BEFORE INSERT ON runs FOR EACH ROW EXECUTE FUNCTION pause_collaboration_insert()`)
				t.Cleanup(func() { _, _ = f.pool.Exec(ctx, "DROP FUNCTION IF EXISTS pause_collaboration_insert() CASCADE") })
				_, err = lock.Exec(ctx, "SELECT pg_advisory_xact_lock(37930119)")
				require.NoError(t, err)
				creation = f.concurrently(f.newCall("ordered"))
				waiting := f.blockedBy(pid)
				revocation = f.concurrently(f.revokeCall(grant))
				f.blockedBy(waiting)
			} else {
				_, err = lock.Exec(ctx, "SELECT id FROM runs WHERE id=$1 FOR UPDATE", existing)
				require.NoError(t, err)
				revocation = f.concurrently(f.revokeCall(grant))
				waiting := f.blockedBy(pid)
				_, err = lock.Exec(ctx, "SELECT run_id FROM work_run_origins WHERE run_id=$1 FOR UPDATE NOWAIT", existing)
				require.NoError(t, err, "revocation must acquire Run locks before closing source evidence")
				creation = f.concurrently(f.newCall("ordered"))
				f.blockedBy(waiting)
			}
			require.NoError(t, lock.Commit(ctx))
			closed, created := <-revocation, <-creation
			require.Equal(t, 200, closed.Code, closed.Body.String())
			if first == "run" {
				require.Contains(t, []int{200, 201, 202}, created.Code, created.Body.String())
				require.Equal(t, 2, f.count("SELECT count(*) FROM runs WHERE status='canceled'"))
			} else {
				require.Equal(t, 403, created.Code, created.Body.String())
				require.Equal(t, 1, f.count("SELECT count(*) FROM runs WHERE status='canceled'"))
			}
			require.Zero(t, f.count("SELECT count(*) FROM work_run_origins WHERE grant_id=$1", grant["id"]))
			require.NoError(t, agentgrant.CheckDrain(ctx, f.pool, "off"))
		})
	}
}

func TestCollaborationRevokeFailureRollsBackEntireTree(t *testing.T) {
	f := newCollaborationFixture(t, setupTestDB(t), presenceAgent{})
	f.enable()
	f.sources()
	grant := f.activate("manager")
	first := f.startRunID(f.caller, f.agent.id, "first")
	second := f.startRunID(f.caller, f.agent.id, "second")
	f.exec(`CREATE FUNCTION reject_test_revocation() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN IF EXISTS(SELECT 1 FROM run_cancellations) THEN RAISE EXCEPTION 'synthetic transaction failure'; END IF;
 RETURN NEW; END$$;
 CREATE TRIGGER reject_test_revocation BEFORE INSERT ON run_cancellations FOR EACH ROW EXECUTE FUNCTION reject_test_revocation()`)
	t.Cleanup(func() {
		_, _ = f.pool.Exec(context.Background(), "DROP FUNCTION IF EXISTS reject_test_revocation() CASCADE")
	})
	rec := f.do(f.revokeCall(grant))
	require.Equal(t, 500, rec.Code, rec.Body.String())
	require.Equal(t, 1, f.count("SELECT count(*) FROM collaboration_grants WHERE id=$1 AND version=3 AND status='active'", grant["id"]))
	require.Equal(t, 2, f.count("SELECT count(*) FROM runs WHERE id=ANY($1) AND status='running'", []uuid.UUID{first, second}))
	require.Zero(t, f.count("SELECT count(*) FROM run_cancellations"))
	require.Equal(t, 2, f.count("SELECT count(*) FROM work_run_origins WHERE grant_id=$1", grant["id"]))
	f.exec("DROP FUNCTION reject_test_revocation() CASCADE")
	f.revoke(grant)
	require.Equal(t, 2, f.count("SELECT count(*) FROM run_cancellations"))
}

func TestCollaborationReplayReevaluatesAuthority(t *testing.T) {
	pool := setupTestDB(t)
	ctx := context.Background()
	source := insertEventStoreExecutingAttempt(t, pool, 20*time.Millisecond)
	setFinalizerMaxAttempts(t, pool, source.identity.RunID, 1)
	seedFinalizerEffectTargets(t, pool, source.identity.RunID, source.identity.AgentID, "run.failed")
	waitForRuntimeLeaseDue(t, pool, source.identity.AttemptID)
	outcome, err := runtime.NewRuntimeDeadlineReconciler(pool, nil).ReconcileBatch(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, 1, outcome.DeadLettered)
	var caller, owner uuid.UUID
	var slug string
	require.NoError(t, pool.QueryRow(ctx, `SELECT r.user_id,a.creator_id,a.slug FROM runs r JOIN agents a ON a.id=r.agent_id WHERE r.id=$1`, source.identity.RunID).Scan(&caller, &owner, &slug))
	require.NotEqual(t, owner, caller)
	f := newCollaborationFixture(t, pool, presenceAgent{id: source.identity.AgentID, creatorID: owner, slug: slug})
	f.caller = caller
	f.exec("UPDATE agents SET visibility='private' WHERE id=$1", f.agent.id)
	f.enable()
	f.sources()
	grant := f.activate("caller")
	spec := freePresenceSession()
	spec.extraFeatures = []string{agentgrant.Feature}
	insertPresenceSession(t, pool, f.agent, spec)
	replay := func(key string) *httptest.ResponseRecorder {
		t.Helper()
		return f.do(presenceCall{method: "POST", path: "/api/v1/runs/" + source.identity.RunID.String() + "/replay", token: presenceJWT(t, caller), headers: map[string]string{"Idempotency-Key": key}})
	}
	one := replay("shared")
	require.Contains(t, []int{201, 202}, one.Code, one.Body.String())
	id := decodePresenceObject(t, one.Body.Bytes())["run_id"]
	require.Equal(t, 1, f.count("SELECT count(*) FROM run_authorization_basis WHERE run_id=$1 AND grant_id=$2", id, grant["id"]))
	require.Zero(t, f.count("SELECT count(*) FROM work_run_origins WHERE run_id=$1", id))
	f.revoke(grant)
	require.Equal(t, id, decodePresenceObject(t, replay("shared").Body.Bytes())["run_id"])
	require.Equal(t, 403, replay("rejected").Code)
	f.exec("UPDATE agents SET visibility='public' WHERE id=$1", f.agent.id)
	next := replay("public")
	require.Contains(t, []int{201, 202}, next.Code, next.Body.String())
	require.Equal(t, 1, f.count("SELECT count(*) FROM run_authorization_basis WHERE run_id=$1 AND basis='public' AND grant_id IS NULL", decodePresenceObject(t, next.Body.Bytes())["run_id"]))
}

func TestCollaborationOwnerTokenHasOnlySharingSettings(t *testing.T) {
	f := newCollaborationFixture(t, setupTestDB(t), presenceAgent{})
	f.cfg.AgentPresenceEnabled = true
	token, err := f.services.UserToken.Create(context.Background(), f.owner, &usertoken.CreateRequest{Name: "sharing manager", Scopes: []string{"agent-collaborators:manage"}})
	require.NoError(t, err)
	for _, request := range []presenceCall{
		{method: "PUT", body: map[string]any{"invitations_enabled": true, "risks_confirmed": true}},
		{method: "GET"},
	} {
		request.path = f.settings
		request.token = token.PlaintextToken
		r := f.do(request)
		require.Equal(t, 200, r.Code, r.Body.String())
		require.NotContains(t, r.Body.String(), "offline_wait_seconds")
		require.Equal(t, true, decodePresenceObject(t, r.Body.Bytes())["invitations_enabled"])
	}
	r := f.do(presenceCall{method: "PUT", path: f.settings, token: token.PlaintextToken, body: map[string]any{"offline_wait_seconds": 600}})
	require.Equal(t, 404, r.Code, r.Body.String())
	require.NotEmpty(t, f.getJSON(f.settings, f.owner)["offline_wait_seconds"])
}
func TestCollaborationGrantAuditAndBrowserPolicy(t *testing.T) {
	f := newCollaborationFixture(t, setupTestDB(t), presenceAgent{})
	f.enable()
	f.sources()
	grant := f.activate("manager")
	ctx := context.Background()
	for _, query := range []string{
		"UPDATE collaboration_grants SET decided_by=NULL WHERE id=$1",
		"UPDATE collaboration_grants SET status='revoked',revoked_at=clock_timestamp(),version=version+1,revoked_by=NULL WHERE id=$1",
	} {
		tx, err := f.pool.Begin(ctx)
		require.NoError(t, err)
		_, err = tx.Exec(ctx, query, grant["id"])
		require.NoError(t, tx.Rollback(ctx))
		require.Error(t, err)
	}
	run := f.startRunID(f.caller, f.agent.id, "before-browser")
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_run_origins WHERE run_id=$1", run))
	session := insertPresenceSession(t, f.pool, f.agent, freePresenceSession())
	f.exec(`INSERT INTO runtime_agent_execution_profiles(agent_id,execution_profile,classified_by_credential_id,source_runtime_session_id,interaction_policy_changed_by_user_id)
 VALUES ($1,'browser',$2,$3,$4)`, f.agent.id, session.credentialID, session.sessionID, f.owner)
	require.Zero(t, f.count("SELECT count(*) FROM work_run_origins WHERE run_id=$1", run))
	require.Empty(t, f.getJSON(sharedAgents, f.caller)["items"])
	require.Equal(t, 404, f.get(sharedAgents+"/"+f.agent.id.String()+"/runs", f.caller).Code)
	require.Equal(t, 403, f.startRun(f.caller, f.agent.id, "after-browser").Code)
	f.send(f.owner, "POST", f.members+"/invitations", map[string]any{"role": "caller"}, 409)
}
func (f *collaborationFixture) worker(principal runtime.RuntimeSessionPrincipal) (*runtime.RuntimeLeaseService, runtime.RuntimeSessionPrincipal) {
	f.t.Helper()
	spec := freePresenceSession()
	spec.extraFeatures = []string{agentgrant.Feature}
	modern := insertPresenceSession(f.t, f.pool, f.agent, spec)
	principal.RuntimeSessionID = modern.sessionID
	principal.NodeID = modern.nodeID
	principal.CredentialID = modern.credentialID
	require.NoError(f.t, f.pool.QueryRow(context.Background(), `SELECT s.features,s.worker_id,s.attached_core_instance_id,a.id,s.device_certificate_serial,n.device_public_key_thumbprint
    FROM runtime_sessions s JOIN runtime_nodes n ON n.node_id=s.node_id
    JOIN runtime_session_attachments a ON a.runtime_session_id=s.runtime_session_id AND a.detached_at IS NULL
    WHERE s.runtime_session_id=$1`, modern.sessionID).Scan(&principal.Features, &principal.WorkerID, &principal.CoreInstanceID, &principal.AttachmentID, &principal.DeviceCertificateSerial, &principal.DevicePublicKeyThumbprintSHA256))
	signer, err := runtime.NewRuntimeInvocationSignerWithPrevious("test-current", "runtime-v2-integration-signing-secret-32-bytes", "", "")
	require.NoError(f.t, err)
	return runtime.NewRuntimeLeaseService(f.pool, principal.CoreInstanceID, signer, runtime.DefaultRuntimeLeaseConfig()), principal
}

func TestCollaborationWorkerGrantRevokeOrders(t *testing.T) {
	for _, first := range []string{"claim", "revoke"} {
		t.Run(first, func(t *testing.T) {
			pool, _, _, principal, target := dryRunReadyFixture(t)
			f := newCollaborationFixture(t, pool, presenceAgent{id: target.ID, creatorID: target.CreatorID, slug: target.Slug})
			f.enable()
			grant := f.activate("caller")
			leases, principal := f.worker(principal)
			id := f.startRunID(f.caller, f.agent.id, "claim-race")
			ctx, stop := context.WithTimeout(context.Background(), 15*time.Second)
			defer stop()
			lock, err := pool.Begin(ctx)
			require.NoError(t, err)
			defer lock.Rollback(context.Background())
			_, err = lock.Exec(ctx, "SELECT pg_advisory_xact_lock(37930171)")
			require.NoError(t, err)
			var pid int32
			require.NoError(t, lock.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid))
			table := "run_attempts"
			if first == "revoke" {
				table = "run_cancellations"
			}
			f.exec(`CREATE FUNCTION pause_claim_race() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN PERFORM pg_advisory_xact_lock(37930171); RETURN NEW; END$$;
   CREATE TRIGGER pause_claim_race BEFORE INSERT ON ` + table + ` FOR EACH ROW EXECUTE FUNCTION pause_claim_race()`)
			t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "DROP FUNCTION IF EXISTS pause_claim_race() CASCADE") })
			var closed <-chan *httptest.ResponseRecorder
			if first == "claim" {
				type result struct {
					offer *runtime.RunAssignedPayload
					err   error
				}
				done := make(chan result, 1)
				go func() { offer, err := leases.ClaimOffer(ctx, principal); done <- result{offer, err} }()
				claiming := f.blockedBy(pid)
				closed = f.concurrently(f.revokeCall(grant))
				f.blockedBy(claiming)
				require.NoError(t, lock.Commit(ctx))
				got := <-done
				require.NoError(t, got.err)
				require.NotNil(t, got.offer)
				require.Equal(t, id, got.offer.AttemptIdentity.RunID)
			} else {
				closed = f.concurrently(f.revokeCall(grant))
				f.blockedBy(pid)
				offer, err := leases.ClaimOffer(ctx, principal)
				require.NoError(t, err)
				require.Nil(t, offer)
				require.NoError(t, lock.Commit(ctx))
			}
			response := <-closed
			require.Equal(t, 200, response.Code, response.Body.String())
			if first == "claim" {
				require.Equal(t, "requested", decodePresenceObject(t, response.Body.Bytes())["stop_status"])
				var cancellation uuid.UUID
				require.NoError(t, pool.QueryRow(ctx, "SELECT id FROM run_cancellations WHERE run_id=$1", id).Scan(&cancellation))
				expireRuntimeCancellationRequestAtDatabaseClock(t, pool, id, cancellation)
				outcome, err := runtime.NewRuntimeCancellationCoordinator(pool).ReapExpiredCancellation(ctx)
				require.NoError(t, err)
				require.NotNil(t, outcome)
				require.Equal(t, runtime.RuntimeCancelUnconfirmed, outcome.CancelState)
				grant = f.getJSON(f.members, f.owner)["items"].([]any)[0].(map[string]any)
				require.Equal(t, "unknown", grant["stop_status"])
			} else {
				require.Equal(t, "stopped", decodePresenceObject(t, response.Body.Bytes())["stop_status"])
				require.Zero(t, f.count("SELECT count(*) FROM run_attempts WHERE run_id=$1", id))
			}
		})
	}
}

func TestCollaborationWaitingOnlyCountsEligibleWorkers(t *testing.T) {
	for _, kind := range []string{"offline", "missing_feature", "full", "draining", "available"} {
		t.Run(kind, func(t *testing.T) {
			f := newCollaborationFixture(t, setupTestDB(t), presenceAgent{})
			f.enable()
			f.activate("caller")
			if kind != "offline" {
				insertPresenceSession(t, f.pool, f.agent, freePresenceSession())
			}
			if kind != "offline" && kind != "missing_feature" {
				spec := freePresenceSession()
				spec.extraFeatures = []string{agentgrant.Feature}
				if kind == "full" {
					spec.nodeInflight = spec.nodeCapacity
				}
				if kind == "draining" {
					spec.sessionDraining = true
				}
				insertPresenceSession(t, f.pool, f.agent, spec)
			}
			shared := f.getJSON(sharedAgents+"/by-slug/"+f.agent.slug, f.caller)
			require.Equal(t, kind, shared["connection_status"])
			for _, enabled := range []bool{false, true} {
				f.cfg.AgentPresenceEnabled = enabled
				key := uuid.NewString()
				rec := f.startRun(f.caller, f.agent.id, key)
				require.Contains(t, []int{200, 201, 202}, rec.Code, rec.Body.String())
				payload := decodePresenceObject(t, rec.Body.Bytes())
				run := uuid.MustParse(payload["run_id"].(string))
				details := f.getJSON("/api/v1/runs/"+run.String(), f.caller)
				events := readPresenceRunFacts(t, f.pool, run)
				for _, obj := range []map[string]any{payload, details, events.eventPayload} {
					if kind == "available" || (!enabled && kind != "missing_feature") {
						require.NotContains(t, obj, "waiting_reason")
					} else {
						require.Equal(t, kind, obj["waiting_reason"])
					}
				}
				if enabled && kind == "missing_feature" {
					f.cfg.AgentSharingMode = "off"
					require.NotContains(t, f.getJSON("/api/v1/runs/"+run.String(), f.caller), "waiting_reason")
					f.cfg.AgentSharingMode = "on"
				}
				if !enabled && kind == "offline" {
					require.Zero(t, f.count("SELECT count(*) FROM notifications WHERE payload->>'waiting_reason'='offline'"))
				}
			}
			f.exec("UPDATE agents SET visibility='public' WHERE id=$1", f.agent.id)
			if kind != "offline" {
				shared = f.getJSON(sharedAgents+"/by-slug/"+f.agent.slug, f.caller)
				require.Equal(t, "available", shared["connection_status"])
			}
		})
	}
}
func TestCollaborationBrowserAdmissionLockOrder(t *testing.T) {
	f := newCollaborationFixture(t, setupTestDB(t), presenceAgent{})
	f.enable()
	grant := f.activate("caller")
	ctx := context.Background()
	lock, err := f.pool.Begin(ctx)
	require.NoError(t, err)
	defer lock.Rollback(ctx)
	var pid int32
	require.NoError(t, lock.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid))
	_, err = lock.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended('runtime-agent-profile:'||$1::text,0))", f.agent.id.String())
	require.NoError(t, err)
	creating := f.concurrently(f.newCall("switch-to-browser"))
	pending := f.blockedBy(pid)
	revoking := f.concurrently(f.revokeCall(grant))
	f.blockedBy(pending)
	_, err = lock.Exec(ctx, "SELECT id FROM agents WHERE id=$1 FOR UPDATE NOWAIT", f.agent.id)
	if err != nil {
		_ = lock.Rollback(ctx)
		<-creating
		<-revoking
		require.NoError(t, err, "Agent row acquired before its Browser profile lock")
	}
	_, err = db.New(lock).StageRuntimeAgentBrowserPolicyIntentForOwner(ctx, db.StageRuntimeAgentBrowserPolicyIntentForOwnerParams{
		AgentID: f.agent.id, ConfiguredByUserID: f.owner, InteractionPolicy: "full", BrowserMutationOrigins: []string{"https://fixture.example"},
	})
	require.NoError(t, err)
	require.NoError(t, lock.Commit(ctx))
	denied, closed := <-creating, <-revoking
	require.Equal(t, 409, denied.Code, denied.Body.String())
	require.Equal(t, 200, closed.Code, closed.Body.String())
	require.Zero(t, f.count("SELECT count(*) FROM runs"))
}
