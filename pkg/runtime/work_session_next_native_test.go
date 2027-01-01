package runtime_test

import (
	"strings"
	"testing"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

const sessionNativeFixture = "native_binding.v1.bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

func TestWorkSessionNextNativeDiscovery(t *testing.T) {
	f := nextSessionTest(t, "fresh_session.v1", "readonly_input.v1")
	w := f.workerFixture
	view := func() []any {
		t.Helper()
		path := "/agents/" + f.agent.id.String() + "/isolation"
		found := f.view(f.owner, path)
		require.NotContains(t, found, "native_binding")
		return found["items"].([]any)
	}
	items := view()
	require.Len(t, items, 1)
	old := items[0].(sessionJSON)["isolation_ref"]
	require.NotContains(t, items[0].(sessionJSON), "native_binding")
	require.NotContains(t, items[0].(sessionJSON), "native_generation")
	change := func(enabled bool) {
		f.execNext("UPDATE runtime_native_bindings SET enabled=$2 WHERE agent_id=$1", w.agent, enabled)
	}
	change(false)
	require.Empty(t, view())
	change(true)
	require.NotEqual(t, old, view()[0].(sessionJSON)["isolation_ref"])
	stale := sessionJSON{"agent_ref": f.agent.id.String(), "isolation_ref": old}
	ticket := f.issueNext(f.owner, "fresh.create", sessionJSON{}, "", stale)
	if ticket.Code == 201 {
		key := f.result(ticket, 201)["key"].(string)
		f.deny(f.next(f.owner, "POST", "/sessions/fresh", stale, map[string]string{"Idempotency-Key": key}))
	} else {
		f.deny(ticket)
	}
	require.Zero(t, f.count("SELECT count(*) FROM work_sessions WHERE agent_id=$1", w.agent))
	for _, table := range []string{"runtime_nodes", "runtime_sessions"} {
		for _, feature := range []string{"native_isolation.v1", sessionNativeFixture} {
			_, err := f.pool.Exec(t.Context(), "UPDATE "+table+" SET features=array_remove(features,$1) WHERE node_id=$2", feature, w.principal.NodeID)
			require.Error(t, err)
			require.Len(t, view(), 1)
		}
	}
}

func TestWorkSessionNextNativeEligibility(t *testing.T) {
	for _, kind := range []string{"legacy", "only_marker", "only_hash", "mismatch", "unregistered"} {
		t.Run(kind, func(t *testing.T) {
			features := []string{"fresh_session.v1", "readonly_input.v1"}
			if kind == "only_marker" || kind == "mismatch" || kind == "unregistered" {
				features = append(features, "native_isolation.v1")
			}
			if kind == "only_hash" || kind == "unregistered" {
				features = append(features, sessionNativeFixture)
			}
			if kind == "mismatch" {
				features = append(features, "native_binding.v1."+strings.Repeat("d", 64))
			}
			f := nativeSessionFixture(t, runtime.DefaultRuntimeLeaseConfig(), false, "", features...)
			view := func() []any { return f.view(f.owner, "/agents/"+f.agent.id.String()+"/isolation")["items"].([]any) }
			require.Empty(t, view())
			f.execNext(`INSERT INTO runtime_native_bindings(agent_id,operator_id,native_binding,enabled)
    VALUES($1,$2,$3,true)`, f.agent.id, f.owner, sessionNativeFixture)
			if kind == "unregistered" {
				require.Len(t, view(), 1)
			} else {
				require.Empty(t, view())
			}
		})
	}
}

func TestWorkSessionNextNativeRights(t *testing.T) {
	for _, stage := range []string{"before_create", "before_send", "before_claim", "before_ack", "before_start", "before_result", "other_connection"} {
		t.Run(stage, func(t *testing.T) {
			f := nextSessionTest(t, "fresh_session.v1", "readonly_input.v1")
			w := f.workerFixture
			rotate := func() {
				for _, b := range []string{"native_binding.v1." + strings.Repeat("d", 64), sessionNativeFixture} {
					f.execNext("UPDATE runtime_native_bindings SET native_binding=$2 WHERE agent_id=$1", w.agent, b)
				}
			}
			if stage == "before_create" {
				agent := f.agent.id.String()
				item := f.view(f.owner, "/agents/"+agent+"/isolation")["items"].([]any)[0].(sessionJSON)
				value := sessionJSON{"agent_ref": agent, "isolation_ref": item["isolation_ref"]}
				ticket := f.result(f.issueNext(f.owner, "fresh.create", sessionJSON{}, "", value), 201)
				rotate()
				f.deny(f.next(f.owner, "POST", "/sessions/fresh", value, map[string]string{"Idempotency-Key": ticket["key"].(string)}))
				require.Zero(t, f.count("SELECT count(*) FROM work_sessions WHERE agent_id=$1", w.agent))
				return
			}
			f.active()
			if stage == "before_send" {
				frozen, rev := f.frozen(nextText("rotation before send"))
				post := f.prepareNext(f.owner, "fresh.send", f.path()+"/messages", f.target(), rev, frozen)
				rotate()
				f.deny(post())
				require.Zero(t, f.count("SELECT count(*) FROM work_session_turns WHERE session_id=$1", f.session))
				return
			}
			turn := f.sendFresh(nextText("not for another deployment"))
			if stage == "before_claim" {
				rotate()
				offer, err := w.leases.ClaimOffer(t.Context(), w.principal)
				require.NoError(t, err)
				require.Nil(t, offer)
				require.Zero(t, f.count("SELECT count(*) FROM run_attempts WHERE agent_id=$1", w.agent))
				return
			}
			if stage == "before_ack" {
				offer, err := w.leases.ClaimOffer(t.Context(), w.principal)
				require.NoError(t, err)
				require.NotNil(t, offer)
				rotate()
				_, err = w.leases.AckAssignment(t.Context(), w.principal, runtime.RunAssignmentAckPayload{AttemptIdentity: offer.AttemptIdentity})
				require.Error(t, err)
				require.Zero(t, f.count("SELECT count(*) FROM run_attempts WHERE agent_id=$1 AND accepted_at IS NOT NULL", w.agent))
				return
			}
			f.claimFresh(turn)
			id := w.offer.AttemptIdentity
			if stage == "before_start" {
				rotate()
				f.machine("session-start", sessionJSON{"attempt_identity": id, "session_sha256": nextSHA([]byte(f.session)), "channel": "node_readonly_v1", "policy_version": 1}, 409)
				require.Zero(t, f.count("SELECT count(*) FROM work_session_executions WHERE run_id=$1 AND started_at IS NOT NULL", id.RunID))
				return
			}
			f.attest()
			p := w.principal
			if stage == "other_connection" {
				p.Features = []string{"fresh_session.v1", "native_isolation.v1", "native_binding.v1." + strings.Repeat("d", 64)}
			} else {
				rotate()
			}
			_, err := runtime.NewEventStore(f.pool).Append(t.Context(), p.EventPrincipal(), id.RuntimeIdentity(), eventStoreRequest(1))
			require.Error(t, err)
			finish := runtime.NewResultFinalizer(f.pool, nil, nil)
			_, err = finish.Finalize(t.Context(), p.EventPrincipal(), runtime.RuntimeResultRequest{AttemptIdentity: id.RuntimeIdentity(), ResultID: uuid.New(), Status: "success", Output: sessionJSON{"summary": "rejected"}})
			require.Error(t, err)
			require.Equal(t, 1, f.count("SELECT count(*) FROM runs WHERE id=$1 AND status='running'", id.RunID))
		})
	}
}
