package runtime_test

import (
	"encoding/json"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

const batchNativeMarker = "native_isolation.v1"
const batchNativePrefix = "native_binding.v1."
const batchNativeProof = batchNativePrefix + "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

func batchNativeOther() string {
	return batchNativePrefix + strings.Repeat("d", 64)
}

func batchNativeFeatures(binding string) []string {
	return []string{runtime.RuntimeDelegatedRunReadFeature, batchParentFeature, batchPendingFeature, batchReadonlyFeature, batchNativeMarker, binding}
}

func batchNativeHello(w *batchWorker, features []string, epoch int64) runtime.RuntimeHelloPayload {
	all := append(runtime.RuntimeRequiredFeatures(), features...)
	sort.Strings(all)
	return runtime.RuntimeHelloPayload{NodeID: w.node, AgentID: w.agent.id, RuntimeSessionID: w.session, SessionEpoch: epoch, WorkerID: "batch-" + w.node.String(), NodeVersion: "batch-1", Capacity: 4, Features: all, ContractDigest: runtime.RuntimeContractDigest}
}

func TestNextBatchNativeSQL(t *testing.T) {
	f := batchTestCore(t)
	for name, extra := range map[string][]string{
		"complete":                    {batchNativeMarker, batchNativeProof},
		"additional":                  {"unrelated.v1", batchNativeProof, batchNativeMarker},
		"missing_marker":              {batchNativeProof},
		"missing_proof":               {batchNativeMarker},
		"wrong_proof":                 {batchNativeMarker, batchNativeOther()},
		"short_proof":                 {batchNativeMarker, batchNativeProof[:len(batchNativeProof)-1]},
		"duplicate_marker":            {batchNativeMarker, batchNativeMarker, batchNativeProof},
		"duplicate_proof":             {batchNativeMarker, batchNativeProof, batchNativeProof},
		"two_proofs":                  {batchNativeMarker, batchNativeProof, batchNativeOther()},
		"bad_second":                  {batchNativeMarker, batchNativeProof, batchNativePrefix + "z"},
		"other_version":               {batchNativeMarker, batchNativeProof, "native_binding.v2." + strings.Repeat("a", 64)},
		"bad_marker":                  {batchNativeMarker, batchNativeProof, "native_isolation.vX"},
		"duplicate_leading_tab":       {batchNativeMarker, batchNativeProof, "\tnative_binding.v2"},
		"duplicate_leading_newline":   {batchNativeMarker, batchNativeProof, "\r\nNATIVE_ISOLATION.v1"},
		"duplicate_leading_nbsp":      {batchNativeMarker, batchNativeProof, "\u00a0native_binding"},
		"duplicate_leading_fullwidth": {batchNativeMarker, batchNativeProof, "\u3000native_isolation.v2"},
		"duplicate_leading_mixed":     {batchNativeMarker, batchNativeProof, " \u2005\tNATIVE_BINDING.v1"},
		"duplicate_case":              {batchNativeMarker, batchNativeProof, "NAT\u0130VE_ISOLATION.v1"},
	} {
		t.Run(name, func(t *testing.T) {
			var valid bool
			require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT public.runtime_native_matches($1::text[],$2)", extra, batchNativeProof).Scan(&valid))
			require.Equal(t, name == "complete" || name == "additional", valid)
			binding, accepted := runtime.NativeIsolationBinding(extra)
			require.Equal(t, accepted && binding == batchNativeProof, valid)
		})
	}
	for _, proof := range []string{"", batchNativePrefix + strings.Repeat("0", 64), batchNativePrefix + strings.Repeat("A", 64), batchNativeProof + "\n"} {
		require.Zero(t, f.number("SELECT count(*) WHERE public.runtime_native_matches($1::text[],$2)", []string{batchNativeMarker, proof}, proof))
	}
}

func TestNextBatchNativeAuthorizationHTTP(t *testing.T) {
	for _, swapped := range []bool{false, true} {
		t.Run(map[bool]string{false: "operator_per_agent", true: "operator_swap"}[swapped], func(t *testing.T) {
			f := batchTestCore(t)
			first, second := f.children[0], f.children[1]
			f.nativeBindings = map[uuid.UUID]string{first.agent.id: batchNativeProof, second.agent.id: batchNativeOther()}
			f.enable()
			for _, worker := range f.children {
				require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_native_bindings WHERE enabled AND agent_id=$1 AND native_binding=$2", worker.agent.id, f.nativeBindings[worker.agent.id]))
			}
			f.parent.connect(batchFeatures(false)...)
			if swapped {
				first, second = second, first
			}
			first.connect(batchNativeFeatures(batchNativeProof)...)
			second.connect(batchNativeFeatures(batchNativeOther())...)
			if swapped {
				f.post("delegation-previews", f.plan, 409)
				f.requireNoWork()
				return
			}
			f.begin()
			batch := f.delegate()
			for _, worker := range f.children {
				worker.accept("child")
				worker.finish(worker.result(true), 200)
			}
			require.Equal(t, "succeeded", f.poll(batch)["state"])
			require.Equal(t, 2, f.number("SELECT count(*) FROM runtime_delegation_slots WHERE state='succeeded'"))
		})
	}
	for _, name := range []string{"child_only_legacy", "other_provider", "two_proofs", "lost_operator", "binding_disabled", "missing_node", "missing_session", "old_generation", "old_generation_restored", "old_preview", "old_authorization", "old_attempt"} {
		t.Run(name, func(t *testing.T) {
			f := batchTestCore(t)
			c := f.children[0]
			f.enable()
			f.parent.connect(batchFeatures(false)...)
			f.children[1].connect(batchFeatures(true)...)
			features := batchNativeFeatures(batchNativeProof)
			switch name {
			case "child_only_legacy":
				features = features[:4]
			case "other_provider":
				features = batchNativeFeatures(batchNativeOther())
			case "two_proofs":
				features = append(features, batchNativeOther())
			}
			ready := c.connect(features...)
			if name == "child_only_legacy" || name == "two_proofs" {
				require.NotContains(t, ready["features"], batchParentFeature)
				require.NotContains(t, ready["features"], batchReadonlyFeature)
				require.NotContains(t, ready["features"], batchNativeMarker)
				require.Contains(t, ready["features"], runtime.RuntimeDelegatedRunReadFeature)
			}
			switch name {
			case "lost_operator":
				other := insertCreator(t, f.pool)
				_, err := f.pool.Exec(t.Context(), "UPDATE runtime_delegation_targets SET operator_id=$2 WHERE target_agent_id=$1", c.agent.id, other)
				require.ErrorContains(t, err, "23514")
				f.exec("UPDATE agents SET creator_id=$2 WHERE id=$1", c.agent.id, other)
			case "binding_disabled":
				f.exec("UPDATE runtime_native_bindings SET enabled=false WHERE agent_id=$1", c.agent.id)
			case "missing_node", "missing_session":
				assertBatchNativeImmutable(c, name == "missing_node")
				f.exec("UPDATE runtime_native_bindings SET enabled=false WHERE agent_id=$1", c.agent.id)
			case "old_generation", "old_generation_restored":
				f.exec("UPDATE runtime_native_bindings SET native_binding=$2 WHERE agent_id=$1", c.agent.id, batchNativeOther())
				if name == "old_generation_restored" {
					f.exec("UPDATE runtime_native_bindings SET native_binding=$2 WHERE agent_id=$1", c.agent.id, batchNativeProof)
				}
			case "old_preview", "old_authorization", "old_attempt":
				var prior batchBody
				switch name {
				case "old_preview":
					prior = f.post("delegation-previews", f.plan, 201)
				case "old_authorization":
					prior = f.approve()
				case "old_attempt":
					prior = f.begin()
				}
				batchNativeRotate(f, c)
				switch name {
				case "old_preview":
					f.post("delegation-authorizations", batchBody{"preview_ref": prior["preview_ref"], "plan": f.plan}, 409)
				case "old_authorization":
					f.post("authorized-runs", f.launchBody(prior), 409)
				case "old_attempt":
					f.parent.tool("delegate_batch", f.machine, 409)
				}
				f.requireNoWork()
				require.Len(t, f.web(f.actor, "delegation-options", "", nil, 200)["parents"], 1)
				return
			}
			require.Empty(t, f.web(f.actor, "delegation-options", "", nil, 200)["parents"])
			f.post("delegation-previews", f.plan, 409)
			f.requireNoWork()
			require.Zero(t, f.number("SELECT count(*) FROM runtime_delegation_authorizations"))
			if name == "child_only_legacy" {
				id := f.startRunID(f.actor, c.agent.id, uuid.NewString())
				c.accept("")
				require.Equal(t, id, c.offer.AttemptIdentity.RunID)
				c.finish(c.result(true), 200)
			}
		})
	}
}

func batchNativeRotate(f *batchFixture, w *batchWorker) {
	f.t.Helper()
	f.exec("UPDATE runtime_native_bindings SET native_binding=$2 WHERE agent_id=$1", w.agent.id, batchNativeOther())
	f.exec("UPDATE runtime_native_bindings SET native_binding=$2 WHERE agent_id=$1", w.agent.id, batchNativeProof)
	f.exec("UPDATE runtime_delegation_targets x SET native_generation=b.generation FROM runtime_native_bindings b WHERE b.agent_id=x.target_agent_id AND x.target_agent_id=$1", w.agent.id)
}

func assertBatchNativeImmutable(c *batchWorker, node bool) {
	f := c.f
	f.t.Helper()
	query, id, message := "UPDATE runtime_sessions SET features=array_remove(features,$2) WHERE runtime_session_id=$1", c.session, "runtime session immutable identity cannot change"
	if node {
		query, id, message = "UPDATE runtime_nodes SET features=array_remove(features,$2) WHERE node_id=$1", c.node, "active runtime sessions do not match their Node contract"
	}
	_, err := f.pool.Exec(f.t.Context(), query, id, batchNativeProof)
	require.ErrorContains(f.t, err, message)
	require.Equal(f.t, 1, f.number(`SELECT count(*) FROM runtime_sessions s JOIN runtime_nodes n ON n.node_id=s.node_id WHERE s.runtime_session_id=$1 AND public.runtime_native_matches(s.features,$2) AND public.runtime_native_matches(n.features,$2)`, c.session, batchNativeProof))
}

func batchNativeResume(w *batchWorker, pending *runtime.RunResultPayload) batchBody {
	w.f.t.Helper()
	items := []runtime.ResumeAttempt{{AttemptIdentity: w.offer.AttemptIdentity, PendingClientEventRanges: []runtime.EventRange{}}}
	if pending != nil {
		items[0].PendingResultID = &pending.ResultID
		items[0].FinalClientEventSeq = &pending.FinalClientEventSeq
	}
	rec := w.request("runs/resume", runtime.RuntimeResumePayload{NodeID: w.node, AgentID: w.agent.id, WorkerID: "batch-" + w.node.String(), RuntimeSessionID: w.session, Attempts: items}, 200)
	return rec["decisions"].([]any)[0].(batchBody)
}

func batchNativeChild(t *testing.T) (*batchFixture, *batchWorker) {
	t.Helper()
	f := newBatchFixture(t)
	f.begin()
	f.delegate()
	child := f.children[0]
	child.accept("child")
	return f, child
}

func TestNextBatchNativeLeaseHTTP(t *testing.T) {
	for _, name := range []string{"misbound_first", "legacy_first", "stale_first", "normal_drain", "changed_during_offer", "changed_before_ack", "changed_after_ack", "changed_after_drain", "changed_before_resume", "stored", "reconnect", "other_session", "other_node"} {
		t.Run(name, func(t *testing.T) {
			f := newBatchFixture(t)
			c := f.children[0]
			f.begin()
			f.delegate()
			claim := runtime.RuntimeClaimRequest{RuntimeSessionID: c.session, Capacity: 4}
			if name == "stale_first" {
				batchNativeRotate(f, c)
				later := f.startRunID(f.actor, c.agent.id, uuid.NewString())
				c.accept("")
				require.Equal(t, later, c.offer.AttemptIdentity.RunID)
				c.finish(c.result(true), 200)
				c.request("runs/claim", claim, 204)
				require.Zero(t, f.number("SELECT count(*) FROM run_attempts a JOIN runtime_delegation_slots s ON s.child_run_id=a.run_id WHERE s.target_agent_id=$1", c.agent.id))
				require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_capacity c JOIN runtime_delegation_slots s USING(batch_ref,work_ref) WHERE s.target_agent_id=$1 AND c.active AND c.released_at IS NULL", c.agent.id))
				return
			}
			if name == "legacy_first" || name == "misbound_first" {
				peer := f.workerFor(c.agent)
				features := batchNativeFeatures(batchNativeOther())
				if name == "legacy_first" {
					features = features[:4]
				}
				peer.connect(features...)
				later := f.startRunID(f.actor, c.agent.id, uuid.NewString())
				peer.accept("")
				require.Equal(t, later, peer.offer.AttemptIdentity.RunID)
				peer.finish(peer.result(true), 200)
				peer.request("runs/claim", runtime.RuntimeClaimRequest{RuntimeSessionID: peer.session, Capacity: 4}, 204)
				c.accept("child")
				c.finish(c.result(true), 200)
				return
			}
			if name == "changed_during_offer" || name == "changed_before_ack" {
				rec := f.do(c.call("runs/claim", claim))
				require.Equal(t, 200, rec.Code)
				require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &c.offer))
				batchNativeRotate(f, c)
				id := c.offer.AttemptIdentity
				if name == "changed_during_offer" {
					c.request("runs/claim", claim, 409)
				} else {
					c.request("runs/"+id.RunID.String()+"/assignment-ack", runtime.RunAssignmentAckPayload{AttemptIdentity: id}, 409)
				}
				require.Zero(t, f.number("SELECT count(*) FROM run_attempts WHERE id=$1 AND accepted_at IS NOT NULL", id.AttemptID))
				return
			}
			c.accept("child")
			id := c.offer.AttemptIdentity
			path := "runs/" + id.RunID.String() + "/"
			require.Equal(t, "continue_execution", batchNativeResume(c, nil)["decision"])
			if name == "reconnect" {
				before := c.attachment
				rec := f.do(c.call("sessions", batchNativeHello(c, batchNativeFeatures(batchNativeOther()), 1)))
				require.Equal(t, 426, rec.Code)
				c.connect(batchFeatures(true)...)
				require.NotEqual(t, before, c.attachment)
				require.Equal(t, "continue_execution", batchNativeResume(c, nil)["decision"])
				c.finish(c.result(true), 200)
				return
			}
			event := runtime.RunEventPayload{AttemptIdentity: id, ClientEventID: uuid.New(), ClientEventSeq: 1, EventType: "progress.updated", Payload: batchBody{"percent": 50}}
			c.request(path+"events", event, 200)
			result := c.result(true)
			result.FinalClientEventSeq = 1
			if name == "changed_after_drain" || name == "normal_drain" {
				receipt := c.request("sessions/"+c.session.String()+"/drain", runtime.RuntimeDrainPayload{DeadlineAt: time.Now().UTC().Add(time.Minute), ReasonCode: "OPERATOR_REQUEST"}, 200)
				require.EqualValues(t, 1, receipt["inflight"])
				require.Equal(t, "continue_execution", batchNativeResume(c, nil)["decision"])
				if name == "normal_drain" {
					c.finish(result, 200)
					require.Equal(t, "result_already_acked", batchNativeResume(c, &result)["decision"])
					c.finish(result, 200)
					return
				}
			}
			if name == "stored" {
				c.finish(result, 200)
			}
			switch name {
			case "other_session", "other_node":
				assertBatchNativeImmutable(c, name == "other_node")
				f.exec("UPDATE runtime_native_bindings SET native_binding=$2 WHERE agent_id=$1", c.agent.id, batchNativeOther())
			default:
				batchNativeRotate(f, c)
			}
			c.request(path+"events", event, 200)
			if name == "stored" {
				require.Equal(t, "result_already_acked", batchNativeResume(c, &result)["decision"])
				c.finish(result, 200)
				return
			}
			require.Equal(t, "lease_revoked", batchNativeResume(c, nil)["decision"])
			if name == "changed_before_resume" {
				require.Equal(t, "lease_revoked", batchNativeResume(c, &result)["decision"])
			}
			c.request(path+"lease-renew", runtime.RunLeaseRenewPayload{AttemptIdentity: id, Capacity: 4, Inflight: 1, LastClientEventSeq: 1}, 409)
			c.request(path+"assignment-ack", runtime.RunAssignmentAckPayload{AttemptIdentity: id}, 409)
			event.ClientEventSeq++
			event.ClientEventID = uuid.New()
			c.request(path+"events", event, 409)
			c.finish(result, 409)
			require.Equal(t, 1, f.number("SELECT count(*) FROM run_attempts WHERE id=$1 AND result_id IS NULL AND last_client_event_seq=1", id.AttemptID))
			require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE child_run_id=$1 AND active AND released_at IS NULL", id.RunID))
		})
	}
}
