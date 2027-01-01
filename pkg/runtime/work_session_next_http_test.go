package runtime_test

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

type nextSessionWeb struct {
	*workSessionWeb
	workerFixture *interactionFixture
}

func nextSessionTest(t *testing.T, features ...string) *nextSessionWeb {
	t.Helper()
	return nextSessionLeaseTest(t, runtime.DefaultRuntimeLeaseConfig(), features...)
}

func nextSessionLeaseTest(t *testing.T, lease runtime.RuntimeLeaseConfig, features ...string) *nextSessionWeb {
	t.Helper()
	return nextSessionWithHandover(t, lease, false, features...)
}

func nextSessionWithHandover(t *testing.T, lease runtime.RuntimeLeaseConfig, handover bool, features ...string) *nextSessionWeb {
	t.Helper()
	return nativeSessionFixture(t, lease, handover, sessionNativeFixture, features...)
}

func nativeSessionFixture(t *testing.T, lease runtime.RuntimeLeaseConfig, handover bool, binding string, features ...string) *nextSessionWeb {
	t.Helper()
	dsn := os.Getenv("SESSION_TEST_DATABASE_URL")
	if dsn == "" || dsn != os.Getenv("TEST_DATABASE_URL") {
		t.Skip("requires the same isolated SESSION_TEST_DATABASE_URL and TEST_DATABASE_URL")
	}
	t.Setenv("DATABASE_URL", dsn)
	t.Setenv("JWT_SECRET", presenceJWTSecret)
	t.Setenv("WORK_ITEMS_MODE", "on")
	t.Setenv("WORK_PILOT_USERS", "*")
	t.Setenv("WORK_BINDING_SECRET", strings.Repeat("session-next-test-", 4))
	t.Setenv("WORK_EXTENSIONS", "sessions:on,files:on,interactions:on")
	nextFeatures := "desk:on,snapshots:on,fresh_sessions:on,proposal_files:on"
	if handover {
		nextFeatures += ",handover:on"
	}
	t.Setenv("WORK_NEXT_FEATURES", nextFeatures)
	t.Setenv("WORK_NEXT_PILOT_USERS", "*")
	t.Setenv("AGENT_SHARING_MODE", "on")
	t.Setenv("ALLOW_LOCAL_HTTP_ENDPOINTS", "true")
	cfg, err := config.Load()
	require.NoError(t, err)
	cfg.FrontendURL = "https://platform.example.test"
	cfg.RunTimeoutSeconds = 180
	if binding != "" {
		for _, feature := range features {
			if feature == "fresh_session.v1" {
				features = append(features, "native_isolation.v1", binding)
				break
			}
		}
	}
	w := newInteractionLeaseFixture(t, lease, features...)
	*w.cfg = *cfg
	f := &nextSessionWeb{workSessionWeb: &workSessionWeb{presenceHarness: w.presenceHarness, owner: w.owner, observer: w.other, proposer: w.caller, stranger: insertRuntimeUser(t, w.pool), agent: presenceAgent{id: w.agent, creatorID: w.owner}, logins: map[uuid.UUID]string{}}, workerFixture: w}
	if binding != "" {
		f.execNext(`INSERT INTO runtime_native_bindings(agent_id,operator_id,native_binding,enabled)
			VALUES($1,$2,$3,true)`, f.agent.id, f.owner, binding)
	}
	for _, user := range []uuid.UUID{f.owner, f.observer, f.proposer, f.stranger} {
		f.logins[user] = presenceJWT(t, user)
	}
	f.execNext(`UPDATE work_mode SET mode='on',ready=true,verified=true,pilot_users=NULL,extensions='{"sessions":"on","files":"on","interactions":"on"}' WHERE singleton`)
	if f.count("SELECT count(*) WHERE to_regclass('public.work_next_policies') IS NOT NULL") == 1 {
		f.execNext(`UPDATE work_next_policies SET mode='on' WHERE feature IN ('desk','snapshots','fresh_sessions','proposal_files') AND mode<>'on'`)
		if handover {
			f.execNext(`UPDATE work_next_policies SET mode='on' WHERE feature='handover' AND mode<>'on'`)
		}
	}
	handler := collaboration.NewHandler(f.pool, f.cfg, w.svc)
	require.NoError(t, handler.Prepare(t.Context()))
	handler.Start(t.Context())
	f.retireNext(handler)
	handler.Register(f.echo.Group("/api/v1"), auth.JWTMiddlewareWithUserStatus(presenceJWTSecret, auth.NewDBUserStatusChecker(f.pool)))
	return f
}

func (f *nextSessionWeb) retireNext(h *collaboration.Handler) {
	f.t.Helper()
	f.t.Cleanup(func() {
		if instance := h.NextInstanceID(); instance != "" {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err := f.pool.Exec(ctx, `DELETE FROM work_next_instances WHERE instance_id=$1`, instance)
			require.NoError(f.t, err)
		}
	})
}

func (f *nextSessionWeb) execNext(query string, args ...any) {
	f.t.Helper()
	_, err := f.pool.Exec(f.t.Context(), query, args...)
	require.NoError(f.t, err)
}

func (f *nextSessionWeb) next(user uuid.UUID, method, path string, body any, headers map[string]string) *httptest.ResponseRecorder {
	f.t.Helper()
	if headers == nil {
		headers = map[string]string{}
	}
	headers["Origin"] = f.cfg.FrontendURL
	headers["X-Collaboration-Schema"] = "2"
	return f.do(presenceCall{method: method, path: sessionAPI + "/next" + path, body: body, token: f.logins[user], headers: headers})
}

func (f *nextSessionWeb) result(rec *httptest.ResponseRecorder, code int) sessionJSON {
	f.t.Helper()
	if rec.Code != code {
		f.t.Fatalf("expected HTTP %d, got %d %.140s", code, rec.Code, rec.Body.String())
	}
	require.Contains(f.t, rec.Header().Get("Cache-Control"), "no-store")
	return decodePresenceObject(f.t, rec.Body.Bytes())
}

func (f *nextSessionWeb) view(user uuid.UUID, path string) sessionJSON {
	f.t.Helper()
	return f.result(f.next(user, "GET", path, nil, nil), 200)
}

func (f *nextSessionWeb) issueNext(user uuid.UUID, kind string, target sessionJSON, rev string, input sessionJSON) *httptest.ResponseRecorder {
	f.t.Helper()
	caps := f.view(user, "/capabilities?schema=2")
	window, _ := caps["intent_window"].(string)
	if detail, ok := caps["intent_window"].(sessionJSON); ok {
		window, _ = detail["ref"].(string)
	}
	require.NotEmpty(f.t, window)
	var condition any
	if rev != "" {
		condition = rev
	}
	return f.next(user, "POST", "/operations", sessionJSON{"schema": 2, "kind": kind, "target": target, "condition": condition, "input": input, "intent_id": window + "." + uuid.NewString()}, nil)
}

func (f *nextSessionWeb) prepareNext(user uuid.UUID, kind, path string, target sessionJSON, rev string, input sessionJSON, raw ...[]byte) func() *httptest.ResponseRecorder {
	f.t.Helper()
	ticket := f.result(f.issueNext(user, kind, target, rev, input), 201)
	key := ticket["key"].(string)
	require.NotEmpty(f.t, key)
	return func() *httptest.ResponseRecorder {
		headers := map[string]string{"Idempotency-Key": key}
		if rev != "" {
			headers["If-Match"] = strconv.Quote(rev)
		}
		if len(raw) > 0 {
			d, err := json.Marshal(input["descriptor"])
			require.NoError(f.t, err)
			headers["Content-Type"] = "application/octet-stream"
			headers["X-Collaboration-Descriptor"] = base64.RawURLEncoding.EncodeToString(d)
			return f.next(user, "PUT", path, string(raw[0]), headers)
		}
		return f.next(user, "POST", path, input, headers)
	}
}

func (f *nextSessionWeb) actionNext(user uuid.UUID, kind, path string, target sessionJSON, rev string, input sessionJSON, code int) sessionJSON {
	f.t.Helper()
	out := f.result(f.prepareNext(user, kind, path, target, rev, input)(), code)
	require.Equal(f.t, "committed", out["state"])
	require.Equal(f.t, kind, out["kind"])
	return out["result"].(sessionJSON)
}

func (f *nextSessionWeb) scope() sessionJSON { f.t.Helper(); return f.view(f.owner, f.path()+"/scope") }

func (f *nextSessionWeb) fresh() {
	f.t.Helper()
	f.createFreshRoot(func(input sessionJSON) sessionJSON {
		return f.actionNext(f.owner, "fresh.create", "/sessions/fresh", sessionJSON{}, "", input, 201)
	})
}

func (f *nextSessionWeb) createFreshRoot(create func(sessionJSON) sessionJSON) {
	f.t.Helper()
	agent := f.agent.id.String()
	options := f.view(f.owner, "/agents/"+agent+"/isolation")
	require.Equal(f.t, agent, options["agent_ref"])
	require.Len(f.t, options["items"], 1)
	option := options["items"].([]any)[0].(sessionJSON)
	require.Equal(f.t, "native_readonly_v1", option["environment"])
	require.EqualValues(f.t, 1, option["policy_version"])
	require.GreaterOrEqual(f.t, option["cost_cents"].(float64), float64(0))
	res := create(sessionJSON{"agent_ref": agent, "isolation_ref": option["isolation_ref"]})
	f.session = res["session_id"].(string)
	scope := f.scope()
	require.Equal(f.t, true, scope["protected"])
	require.Equal(f.t, res["revision"], scope["revision"])
	require.Equal(f.t, "native_readonly_v1", scope["environment"])
	require.Equal(f.t, "gathering", scope["state"])
	require.Empty(f.t, scope["members"])
	require.Empty(f.t, f.read(f.owner, f.path())["turns"])
}

func (f *nextSessionWeb) seal() {
	f.t.Helper()
	scope := f.scope()
	res := f.actionNext(f.owner, "fresh.seal", f.path()+"/seal-audience", f.target(), scope["revision"].(string), sessionJSON{"audience_ref": scope["audience_ref"]}, 200)
	after := f.scope()
	require.Equal(f.t, "sealed", after["state"])
	require.NotEqual(f.t, scope["revision"], res["revision"])
	require.Equal(f.t, res["revision"], after["revision"])
	require.Zero(f.t, after["pending_count"])
}

func nextText(message string) sessionJSON {
	return sessionJSON{"message": message, "proposal_ref": nil, "origin_turn": nil}
}

func (f *nextSessionWeb) frozen(input sessionJSON) (sessionJSON, string) {
	f.t.Helper()
	rev := f.scope()["revision"].(string)
	show := f.prepareNext(f.owner, "fresh.preview", f.path()+"/send-previews", f.target(), rev, input)
	preview := f.result(show(), 201)["result"].(sessionJSON)
	require.NotEmpty(f.t, preview["display"])
	display := preview["display"].(sessionJSON)
	require.Equal(f.t, "native_readonly_v1", display["environment"])
	require.Equal(f.t, input["message"], display["message"])
	require.Equal(f.t, f.scope()["members"], display["members"])
	require.NotContains(f.t, f.result(show(), 200)["result"], "display")
	send := sessionJSON{"message": input["message"], "origin_turn": input["origin_turn"], "proposal_ref": input["proposal_ref"], "preview_ref": preview["preview_ref"]}
	return send, rev
}

func (f *nextSessionWeb) sendFresh(input sessionJSON) string {
	f.t.Helper()
	frozen, rev := f.frozen(input)
	send := f.prepareNext(f.owner, "fresh.send", f.path()+"/messages", f.target(), rev, frozen)
	result := f.result(send(), 201)["result"].(sessionJSON)
	require.Equal(f.t, result, f.result(send(), 200)["result"])
	require.Equal(f.t, f.session, result["session_id"])
	return result["turn_id"].(string)
}

func (f *nextSessionWeb) deny(rec *httptest.ResponseRecorder) {
	f.t.Helper()
	require.Contains(f.t, []int{400, 403, 404, 409, 410, 413, 422, 428, 429}, rec.Code)
}

func (f *nextSessionWeb) leave(actor uuid.UUID, member string) {
	f.t.Helper()
	f.act(actor, "leave", "/session-invitations/"+member+"/leave", sessionJSON{"member_id": member}, "G3", sessionJSON{})
}

func (f *nextSessionWeb) active() (string, string) {
	f.t.Helper()
	f.fresh()
	author := f.add(f.proposer, "proposer")
	observer := f.add(f.observer, "observer")
	f.seal()
	return author, observer
}

func TestWorkSessionNextLegacyScopeAndIneligibleHost(t *testing.T) {
	f := nextSessionTest(t)
	f.create()
	f.act(f.owner, "send", f.path()+"/messages", f.target(), "", sessionJSON{"text": "private-history-marker", "reference": nil})
	require.Equal(t, false, f.scope()["protected"])
	require.Empty(t, f.view(f.owner, "/agents/"+f.agent.id.String()+"/isolation")["items"])
	f.deny(f.issueNext(f.owner, "fresh.create", sessionJSON{}, "", sessionJSON{"agent_ref": f.agent.id.String(), "isolation_ref": uuid.NewString()}))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_session_turns WHERE session_id=$1", f.session))
}

func TestWorkSessionNextSealLegacyGuardsAndTextPreview(t *testing.T) {
	f := nextSessionTest(t, "fresh_session.v1", "readonly_input.v1")
	f.create()
	f.act(f.owner, "send", f.path()+"/messages", f.target(), "", sessionJSON{"text": "previous-root-marker", "reference": nil})
	old := f.session
	f.fresh()
	require.NotEqual(t, old, f.session)
	before := f.scope()
	f.deny(f.issueNext(f.owner, "fresh.seal", f.target(), before["revision"].(string), sessionJSON{"audience_ref": before["audience_ref"]}))
	author := f.add(f.proposer, "proposer")
	s := f.scope()
	pending := f.act(f.owner, "invite", f.path()+"/invitations", f.target(), s["revision"].(string), sessionJSON{"role": "observer", "share_history": true})
	stale := f.scope()
	require.NotEqual(t, s["audience_ref"], stale["audience_ref"])
	require.EqualValues(t, 1, stale["pending_count"])
	f.deny(f.issueNext(f.owner, "fresh.seal", f.target(), stale["revision"].(string), sessionJSON{"audience_ref": stale["audience_ref"]}))
	member := pending["member_id"].(string)
	late := f.command(f.observer, "apply", "/session-invitations/apply", sessionJSON{}, "", sessionJSON{"token": pending["fragment"]})
	f.act(f.owner, "remove", f.path()+"/members/"+member+"/remove", sessionJSON{"session_id": f.session, "member_id": member}, "G1", sessionJSON{})
	f.deny(f.issueNext(f.owner, "fresh.seal", f.target(), f.scope()["revision"].(string), sessionJSON{"audience_ref": s["audience_ref"]}))
	f.seal()
	f.deny(late())
	f.deny(f.ticket(f.owner, "invite", f.target(), f.scope()["revision"].(string), sessionJSON{"role": "observer", "share_history": true}))
	f.deny(f.ticket(f.owner, "send", f.target(), "", sessionJSON{"text": "bypass", "reference": nil}))
	f.deny(f.issueNext(f.proposer, "fresh.preview", f.target(), f.scope()["revision"].(string), nextText("not my run")))
	turn := f.sendFresh(nextText("  direct\n本根保留空格  "))
	require.Contains(t, f.scope()["resendable_turns"], turn)
	f.deny(f.ticket(f.owner, "resend", sessionJSON{"session_id": f.session, "turn_id": turn}, "", sessionJSON{}))
	resend := nextText("rewritten")
	resend["origin_turn"] = turn
	f.deny(f.issueNext(f.owner, "fresh.preview", f.target(), f.scope()["revision"].(string), resend))
	resend["message"] = "  direct\n本根保留空格  "
	require.NotEqual(t, turn, f.sendFresh(resend))
	p := f.propose(author, "future suggestion")
	pid := p["proposal_id"].(string)
	f.deny(f.ticket(f.owner, "adopt", sessionJSON{"session_id": f.session, "proposal_id": pid}, "Q1", sessionJSON{"text": "future suggestion", "member_id": author}))
	adopt := nextText("future suggestion")
	adopt["proposal_ref"] = pid
	adopt["origin_turn"] = turn
	f.deny(f.issueNext(f.owner, "fresh.preview", f.target(), f.scope()["revision"].(string), adopt))
	adopt["origin_turn"] = nil
	adopted := f.sendFresh(adopt)
	require.NotContains(t, f.scope()["resendable_turns"], adopted)
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_session_turns WHERE id=$1 AND proposal_id=$2 AND proposer_id=$3 AND confirmer_id=$4 AND executor_id=$4", adopted, pid, f.proposer, f.owner))
	require.Equal(t, 3, f.count("SELECT count(*) FROM work_session_turns WHERE session_id=$1", f.session))
	require.NotContains(t, fmt.Sprint(f.read(f.proposer, f.path())), "previous-root-marker")
	f.leave(f.proposer, author)
	f.deny(f.next(f.proposer, "GET", f.path()+"/scope", nil, nil))
	f.deny(f.ticket(f.owner, "invite", f.target(), f.scope()["revision"].(string), sessionJSON{"role": "proposer", "share_history": true}))
}

func TestWorkSessionNextWithdrawalAndDoubleSend(t *testing.T) {
	f := nextSessionTest(t, "fresh_session.v1", "readonly_input.v1")
	author, observer := f.active()
	proposal := f.propose(author, "invalidate on audience change")
	input, rev := f.frozen(nextText("not sent"))
	send := f.prepareNext(f.owner, "fresh.send", f.path()+"/messages", f.target(), rev, input)
	f.leave(f.observer, observer)
	f.deny(send())
	require.Zero(t, f.count("SELECT count(*) FROM work_session_turns WHERE session_id=$1", f.session))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_session_proposals WHERE id=$1 AND state='revoked' AND body IS NULL", proposal["proposal_id"]))
	input, rev = f.frozen(nextText("once"))
	changed := sessionJSON{"message": "twice", "origin_turn": nil, "proposal_ref": nil, "preview_ref": input["preview_ref"]}
	f.deny(f.issueNext(f.owner, "fresh.send", f.target(), rev, changed))
	first := f.prepareNext(f.owner, "fresh.send", f.path()+"/messages", f.target(), rev, input)
	second := f.prepareNext(f.owner, "fresh.send", f.path()+"/messages", f.target(), rev, input)
	responses := make(chan int, 2)
	var wg sync.WaitGroup
	for _, submit := range []func() *httptest.ResponseRecorder{first, second} {
		wg.Go(func() { responses <- submit().Code })
	}
	wg.Wait()
	require.ElementsMatch(t, []int{201, 409}, []int{<-responses, <-responses})
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_session_turns WHERE session_id=$1", f.session))
	require.Equal(t, 1, f.count("SELECT count(*) FROM runs WHERE agent_id=$1", f.agent.id))
}

func nextSHA(raw []byte) string { h := sha256.Sum256(raw); return hex.EncodeToString(h[:]) }

func (f *nextSessionWeb) machine(action string, body sessionJSON, want int) sessionJSON {
	f.t.Helper()
	w := f.workerFixture
	rec := f.do(presenceCall{method: "POST", path: "/api/v1/agent-runtime/runs/" + w.offer.AttemptIdentity.RunID.String() + "/" + action, token: w.token, body: body, headers: map[string]string{runtime.RuntimeNodeIDHeader: w.principal.NodeID.String(), runtime.RuntimeAttachmentIDHeader: w.principal.AttachmentID.String()}})
	require.Equal(f.t, want, rec.Code, "machine %s", action)
	require.Contains(f.t, rec.Header().Get("Cache-Control"), "no-store")
	return decodePresenceObject(f.t, rec.Body.Bytes())
}

func (f *nextSessionWeb) claimFresh(turn string) sessionJSON {
	f.t.Helper()
	w := f.workerFixture
	var err error
	w.offer, err = w.leases.ClaimOffer(f.t.Context(), w.principal)
	require.NoError(f.t, err)
	require.NotNil(f.t, w.offer)
	require.Equal(f.t, 1, f.count("SELECT count(*) FROM work_session_turns WHERE id=$1 AND run_id=$2", turn, w.offer.AttemptIdentity.RunID))
	again, err := w.leases.ClaimOffer(f.t.Context(), w.principal)
	require.NoError(f.t, err)
	require.Equal(f.t, w.offer, again)
	_, err = w.leases.AckAssignment(f.t.Context(), w.principal, runtime.RunAssignmentAckPayload{AttemptIdentity: w.offer.AttemptIdentity})
	require.NoError(f.t, err)
	raw, err := json.Marshal(w.offer.Metadata)
	require.NoError(f.t, err)
	var meta sessionJSON
	require.NoError(f.t, json.Unmarshal(raw, &meta))
	authority := meta["_openlinker_runtime_authority"].(sessionJSON)
	require.Equal(f.t, "core", authority["source"])
	require.Equal(f.t, "standard", authority["execution_profile"])
	require.NotEmpty(f.t, authority["principal_scope_id"])
	fresh := authority["fresh_session"].(sessionJSON)
	require.Equal(f.t, turn, fresh["turn_ref"])
	require.Equal(f.t, w.offer.AttemptIdentity.RunID.String(), fresh["run_id"])
	require.Equal(f.t, w.offer.AttemptIdentity.AttemptID.String(), fresh["attempt_id"])
	require.EqualValues(f.t, w.offer.AttemptIdentity.FencingToken, fresh["fencing_token"])
	require.NotContains(f.t, authority, "delegation_batch")
	return fresh
}

func (f *nextSessionWeb) attest() {
	f.t.Helper()
	w := f.workerFixture
	request := sessionJSON{"attempt_identity": w.offer.AttemptIdentity, "session_sha256": nextSHA([]byte(f.session)), "channel": "node_readonly_v1", "policy_version": 1}
	require.Equal(f.t, true, f.machine("session-start", request, 200)["accepted"])
	require.Equal(f.t, true, f.machine("session-start", request, 200)["accepted"])
	request["session_sha256"] = nextSHA([]byte("changed"))
	f.machine("session-start", request, 409)
}

func TestWorkSessionNextRuntimeBoundToRootAndCurrentRights(t *testing.T) {
	f := nextSessionTest(t, "fresh_session.v1", "readonly_input.v1")
	_, observer := f.active()
	turn := f.sendFresh(nextText("isolated only"))
	fresh := f.claimFresh(turn)
	w := f.workerFixture
	require.Empty(t, fresh["history"])
	require.Empty(t, fresh["inputs"])
	require.NotEmpty(t, fresh["root_ref"])
	require.NotEmpty(t, fresh["audience_ref"])
	require.Equal(t, "isolated only", w.offer.Input["message"])
	f.attest()
	f.leave(f.observer, observer)
	f.machine("session-start", sessionJSON{"attempt_identity": w.offer.AttemptIdentity, "session_sha256": nextSHA([]byte(f.session)), "channel": "node_readonly_v1", "policy_version": 1}, 409)
	_, err := w.leases.RenewLease(t.Context(), w.principal, runtime.RunLeaseRenewPayload{AttemptIdentity: w.offer.AttemptIdentity, Capacity: 8, Inflight: 1})
	require.Error(t, err)
	require.Eventually(t, func() bool {
		return f.count(`SELECT count(*) FROM work_session_executions WHERE turn_id=$1 AND revoked_at IS NOT NULL`, turn) == 1
	}, time.Second, 10*time.Millisecond)
}
