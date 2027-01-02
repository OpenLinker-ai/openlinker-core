package runtime_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func (f *batchFixture) reconcile() {
	f.t.Helper()
	ctl, ok := any(f.services.Runtime).(interface{ ReconcileDelegationBatches(context.Context) error })
	require.True(f.t, ok)
	require.NoError(f.t, ctl.ReconcileDelegationBatches(f.t.Context()))
}

func (f *batchFixture) cancelParent() {
	f.t.Helper()
	id := f.parent.offer.AttemptIdentity.RunID.String()
	rec := f.do(presenceCall{method: "POST", path: "/api/v1/runs/" + id + "/cancel", token: presenceJWT(f.t, f.actor), body: batchBody{}})
	require.Equal(f.t, 200, rec.Code, rec.Body.String())
}

func (w *batchWorker) stopped() {
	w.f.t.Helper()
	id := w.offer.AttemptIdentity
	call := w.call("commands?runtime_session_id="+w.session.String(), nil)
	call.method = "GET"
	rec := w.f.do(call)
	require.Equal(w.f.t, 200, rec.Code, rec.Body.String())
	var response runtime.RuntimeCommandsResponse
	require.NoError(w.f.t, json.Unmarshal(rec.Body.Bytes(), &response))
	require.NotEmpty(w.f.t, response.Commands)
	var cid uuid.UUID
	require.NoError(w.f.t, w.f.pool.QueryRow(w.f.t.Context(), "SELECT id FROM run_cancellations WHERE run_id=$1 AND target_attempt_id=$2", id.RunID, id.AttemptID).Scan(&cid))
	w.request("runs/"+id.RunID.String()+"/cancel-ack", runtime.RunCancelAckPayload{CancellationID: cid, AttemptIdentity: id, CancelState: runtime.RuntimeCancelStopped}, 200)
}

func TestNextBatchUnconfirmedRemoteStop(t *testing.T) {
	for _, reason := range []string{"failed", "cancel"} {
		t.Run(reason, func(t *testing.T) {
			f := newBatchFixture(t)
			receipt := f.begin()
			view := f.delegate()
			for _, w := range f.children {
				w.accept("child")
			}
			f.children[1].finish(f.children[1].result(true), 200)
			w := f.children[0]
			id := w.offer.AttemptIdentity
			if reason == "failed" {
				failed := w.result(false)
				failed.Error.ErrorCode = "STOP_UNCONFIRMED"
				w.finish(failed, 200)
			} else {
				f.post("delegation-authorizations/"+receipt["authorization_ref"].(string)+"/revoke", batchBody{}, 200)
				f.reconcile()
				call := w.call("commands?runtime_session_id="+w.session.String(), nil)
				call.method = "GET"
				require.Equal(t, 200, f.do(call).Code)
				var cid uuid.UUID
				require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT id FROM run_cancellations WHERE run_id=$1", id.RunID).Scan(&cid))
				w.request("runs/"+id.RunID.String()+"/cancel-ack", batchBody{"cancellation_id": cid, "attempt_identity": id, "cancel_state": "failed", "error_code": "STOP_UNCONFIRMED"}, 200)
			}
			f.reconcile()
			f.reconcile()
			require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active AND child_run_id=$1 AND released_at IS NULL", id.RunID))
			require.Equal(t, true, f.receipt()["pending_stop"])
			if reason == "failed" {
				slot := batchSlot(f.poll(view), 0)
				require.Equal(t, "unknown", slot["state"])
				require.Equal(t, "child_unknown", slot["error_code"])
				f.parent.finish(f.parent.result(true), 409)
			}
		})
	}
}

func TestNextBatchLegacyReplayRequiresLiveParent(t *testing.T) {
	f := batchTestCore(t)
	f.parent.connect(runtime.RuntimeDelegatedRunReadFeature)
	f.children[0].connect(runtime.RuntimeDelegatedRunReadFeature)
	f.startRunID(f.actor, f.parent.agent.id, uuid.NewString())
	f.parent.accept("")
	key := uuid.NewString()
	input := runtime.CallAgentRequest{TargetAgentID: f.children[0].agent.id, Input: batchBody{"message": "single"}}
	rec := f.parent.single(key, input, false)
	require.Equal(t, 202, rec.Code, rec.Body.String())
	child := decodePresenceObject(t, rec.Body.Bytes())["run_id"].(string)
	require.Equal(t, 202, f.parent.single(key, input, false).Code)
	require.Equal(t, 200, f.parent.single(uuid.NewString(), batchBody{"run_id": child}, true).Code)
	f.cancelParent()
	replay := f.parent.single(key, input, false)
	require.NotContains(t, replay.Body.String(), child)
	require.Contains(t, []int{403, 409}, replay.Code)
	require.NotEqual(t, 200, f.parent.single(uuid.NewString(), batchBody{"run_id": child}, true).Code)
	require.Equal(t, 1, f.number("SELECT count(*) FROM run_delegations"))
}

func TestNextBatchWaitWatermarksAndLostAuthority(t *testing.T) {
	f := newBatchFixture(t)
	f.begin()
	view := f.delegate()
	req := batchBody{"batch_ref": view["batch_ref"], "after_seq": view["next_seq"], "timeout_ms": 30001}
	f.parent.tool("wait_delegated_batch", req, 422)
	req["timeout_ms"] = 20
	first := f.parent.tool("wait_delegated_batch", req, 200)
	require.Equal(t, view["next_seq"], first["next_seq"])
	require.Empty(t, first["events"])
	req["timeout_ms"] = 30000
	call := f.parent.toolCall("wait_delegated_batch", req)
	waited := make(chan *httptest.ResponseRecorder, 1)
	go func() { waited <- f.do(call) }()
	f.children[0].accept("child")
	f.children[0].finish(f.children[0].result(true), 200)
	select {
	case rec := <-waited:
		next := f.checkTool(rec, 200)
		require.Greater(t, next["next_seq"].(float64), view["next_seq"].(float64))
		require.NotEmpty(t, next["events"])
	case <-time.After(3 * time.Second):
		t.Fatal("long wait missed committed result")
	}
	latest := f.poll(view)
	req["after_seq"] = latest["next_seq"]
	fault := f.parent.toolCall("get_delegated_batch", batchBody{"batch_ref": view["batch_ref"], "after_seq": 0})
	fault.headers[runtime.RuntimeAttachmentIDHeader] = uuid.NewString()
	require.GreaterOrEqual(t, f.do(fault).Code, 400)
	for _, field := range []string{"LeaseID", "AttemptID", "FencingToken"} {
		fault = f.parent.toolCall("get_delegated_batch", batchBody{"batch_ref": view["batch_ref"], "after_seq": 0})
		id := f.parent.offer.AttemptIdentity
		switch field {
		case "LeaseID":
			id.LeaseID = uuid.New()
		case "AttemptID":
			id.AttemptID = uuid.New()
		case "FencingToken":
			id.FencingToken++
		}
		fault.body.(batchBody)["attempt_identity"] = id
		f.checkTool(f.do(fault), 409)
	}
	call = f.parent.toolCall("wait_delegated_batch", req)
	go func() { waited <- f.do(call) }()
	f.exec("UPDATE runtime_delegation_pilots SET enabled=false")
	select {
	case rec := <-waited:
		require.GreaterOrEqual(t, rec.Code, 400)
		require.NotContains(t, rec.Body.String(), "batch-allowed")
	case <-time.After(3 * time.Second):
		t.Fatal("wait bypassed revocation")
	}
	f.parent.tool("delegate_batch", f.machine, 409)
	f.parent.tool("get_delegated_batch", batchBody{"batch_ref": view["batch_ref"], "after_seq": 0}, 409)
	single := f.parent.single(uuid.NewString(), batchBody{"run_id": batchSlot(latest, 0)["run_id"]}, true)
	require.GreaterOrEqual(t, single.Code, 400)
	require.NotContains(t, single.Body.String(), "batch-allowed")
}

func TestNextBatchRevokeWithPhysicalStop(t *testing.T) {
	for _, reason := range []string{"revoke", "cancel_parent", "one_target", "lease_lost"} {
		t.Run(reason, func(t *testing.T) {
			f := newBatchFixture(t)
			restore := func() {}
			if reason == "lease_lost" {
				restore = f.services.RuntimeController.UseBatchLeaseForTesting(3 * time.Second)
			}
			receipt := f.begin()
			restore()
			batch := f.delegate()
			for _, w := range f.children {
				w.accept("child")
			}
			unrelated := f.worker()
			unrelated.connect()
			independent := f.startRunID(f.actor, unrelated.agent.id, uuid.NewString())
			switch reason {
			case "revoke":
				path := "delegation-authorizations/" + receipt["authorization_ref"].(string) + "/revoke"
				require.Equal(t, "revoked", f.post(path, batchBody{}, 200)["state"])
			case "cancel_parent":
				f.cancelParent()
			case "one_target":
				f.exec("UPDATE runtime_delegation_targets SET readonly_verified=false WHERE target_agent_id=$1", f.children[1].agent.id)
			case "lease_lost":
				id := f.parent.offer.AttemptIdentity
				require.Eventually(t, func() bool {
					return f.number(`SELECT count(*) FROM runs r JOIN run_attempts t ON t.run_id=r.id
                WHERE r.id=$1 AND t.id=$2 AND r.active_attempt_id=t.id AND r.lease_expires_at=t.lease_expires_at
                AND t.lease_expires_at<=clock_timestamp()`, id.RunID, id.AttemptID) == 1
				}, 6*time.Second, 50*time.Millisecond)
				_, err := runtime.NewRuntimeDeadlineReconciler(f.pool, nil).ReconcileBatch(t.Context(), 10)
				require.NoError(t, err)
			}
			f.reconcile()
			f.reconcile()
			require.Equal(t, 1, f.number("SELECT count(*) FROM runs WHERE id=$1 AND status='running'", independent))
			if reason == "one_target" {
				require.Equal(t, 1, f.number("SELECT count(*) FROM run_cancellations WHERE run_id IN (SELECT child_run_id FROM run_delegations)"))
				f.children[0].finish(f.children[0].result(true), 200)
				f.reconcile()
			} else {
				require.Equal(t, 2, f.number("SELECT count(*) FROM run_cancellations WHERE run_id IN (SELECT child_run_id FROM run_delegations)"))
				f.parent.tool("delegate_batch", f.machine, 409)
				f.parent.tool("get_delegated_batch", batchBody{"batch_ref": batch["batch_ref"], "after_seq": 0}, 409)
				f.children[0].stopped()
				f.reconcile()
			}
			require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
			require.Equal(t, true, f.receipt()["pending_stop"])
			f.children[1].stopped()
			f.reconcile()
			f.reconcile()
			require.Zero(t, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
			require.Equal(t, 2, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE kind='slot' AND consumed_units=1 AND returned_units=0 AND released_at IS NOT NULL"))
			require.Equal(t, false, f.receipt()["pending_stop"])
			if reason == "one_target" {
				require.Equal(t, "failed", f.parent.finish(f.parent.result(true), 200)["run_status"])
			}
		})
	}
}

func TestNextBatchFailureDuringRealCreate(t *testing.T) {
	f := newBatchFixture(t)
	f.begin()
	f.exec(`CREATE FUNCTION batch_test_abort() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
  IF NEW.reason='batch' OR EXISTS (SELECT FROM runtime_delegation_batches b WHERE b.parent_run_id=NEW.parent_run_id) THEN
    RAISE EXCEPTION 'injected aborted creation' USING ERRCODE='40001';
  END IF;
  RETURN NEW;
 END $$;
 CREATE TRIGGER batch_test_abort BEFORE INSERT ON run_delegations FOR EACH ROW EXECUTE FUNCTION batch_test_abort()`)
	drop := func() {
		f.cleanup("DROP TRIGGER IF EXISTS batch_test_abort ON run_delegations; DROP FUNCTION IF EXISTS batch_test_abort()")
	}
	t.Cleanup(drop)
	failed := f.do(f.parent.toolCall("delegate_batch", f.machine))
	require.Contains(t, []int{200, 409, 503}, failed.Code, failed.Body.String())
	require.Zero(t, f.number("SELECT count(*) FROM run_delegations"))
	require.Zero(t, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE kind='slot' AND consumed_units<>0"))
	require.Equal(t, 2, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE kind='slot' AND active"))
	drop()
	f.exec(`UPDATE runtime_delegation_slots SET permit_until=clock_timestamp() WHERE state IN ('admitted','starting','unknown')`)
	f.reconcile()
	recovered := f.delegate()
	require.Equal(t, 2, f.number("SELECT count(*) FROM run_delegations"))
	require.Equal(t, 2, f.number("SELECT count(*) FROM runtime_delegation_slots WHERE fence>=2 AND state='running'"))
	require.Equal(t, recovered["batch_ref"], f.delegate()["batch_ref"])
	require.Equal(t, 2, f.number("SELECT count(*) FROM run_delegations"))
}

func TestNextBatchNoPartialAdmissionAtDeadline(t *testing.T) {
	f := newBatchFixture(t)
	f.exec("UPDATE runtime_delegation_policy SET user_slots=2,global_slots=2")
	f.begin()
	held := f.worker()
	held.connect(runtime.RuntimeDelegatedRunReadFeature)
	single := f.parent.single(uuid.NewString(), runtime.CallAgentRequest{TargetAgentID: held.agent.id, Input: batchBody{"message": "other"}}, false)
	require.Equal(t, 202, single.Code, single.Body.String())
	b := f.delegate()
	require.Equal(t, "reserved", b["state"])
	f.exec(`UPDATE runtime_delegation_batches SET reserved_at=clock_timestamp()-interval '60 seconds',admit_by=clock_timestamp()-interval '1 second'`)
	f.reconcile()
	f.reconcile()
	require.Equal(t, 2, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE kind='slot' AND NOT active AND consumed_units=0 AND returned_units=cost_units AND released_at IS NOT NULL"))
	require.Equal(t, 4, f.number("SELECT count(*) FROM runtime_delegation_capacity"))
	require.Equal(t, 1, f.number("SELECT count(*) FROM run_delegations"))
	require.Equal(t, "failed", f.poll(b)["state"])
	require.Equal(t, "failed", f.parent.finish(f.parent.result(true), 200)["run_status"])
}

func TestNextBatchMachineInputAndReplay(t *testing.T) {
	f := newBatchFixture(t)
	f.begin()
	for _, mutation := range []string{"input", "order", "target", "parallel", "cost", "spoof", "empty", "too_long"} {
		request := batchCopy(t, f.machine)
		rows := request["children"].([]any)
		switch mutation {
		case "input":
			rows[0].(batchBody)["input"] = batchBody{"message": "different"}
		case "order":
			rows[1], rows[0] = rows[0], rows[1]
		case "target":
			rows[0].(batchBody)["target_ref"] = uuid.NewString()
		case "parallel":
			request["min_parallel"] = 1
		case "cost":
			rows[1].(batchBody)["cost_cap"] = 900
		case "spoof":
			request["user_id"] = f.stranger
		case "empty":
			request["request_key"] = ""
		case "too_long":
			request["request_key"] = strings.Repeat("a", 129)
		}
		rec := f.do(f.parent.toolCall("delegate_batch", request))
		require.Contains(t, []int{400, 409, 422}, rec.Code, mutation)
		f.requireNoWork()
	}
	req := f.parent.toolCall("delegate_batch", f.machine)
	results := make(chan *httptest.ResponseRecorder, 4)
	for range 4 {
		go func() { results <- f.do(req) }()
	}
	var first batchBody
	for range 4 {
		view := f.checkTool(<-results, 200)
		if first == nil {
			first = view
		}
		require.Equal(t, first["batch_ref"], view["batch_ref"])
	}
	require.Equal(t, 2, f.number("SELECT count(*) FROM run_delegations"))
	require.Equal(t, 2, f.number("SELECT count(*) FROM runtime_delegation_slots WHERE child_run_id IS NOT NULL"))
	require.Equal(t, 3, f.number("SELECT count(*) FROM runtime_delegation_capacity"))
	require.Equal(t, 2, f.number("SELECT sum(consumed_units) FROM runtime_delegation_capacity"))
	require.Equal(t, 2, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
	again := f.delegate()
	for i, w := range f.children {
		slot := batchSlot(again, i)
		require.Equal(t, "running", slot["state"])
		w.accept("child")
		require.Equal(t, w.offer.AttemptIdentity.RunID.String(), slot["run_id"])
		require.Equal(t, f.machine["children"].([]batchBody)[i]["input"], w.offer.Input)
		require.NotContains(t, w.offer.Metadata, "_openlinker_interaction")
		rec := w.single(uuid.NewString(), runtime.CallAgentRequest{TargetAgentID: f.children[1-i].agent.id, Input: batchBody{"message": "nested"}}, false)
		require.GreaterOrEqual(t, rec.Code, 400)
		w.tool("delegate_batch", f.machine, 409)
	}
	different := batchCopy(t, f.machine)
	different["request_key"] = uuid.NewString()
	f.parent.tool("delegate_batch", different, 409)
	different = batchCopy(t, f.machine)
	different["children"].([]any)[0].(batchBody)["input"] = batchBody{"message": "different"}
	f.parent.tool("delegate_batch", different, 409)
	require.Equal(t, 2, f.number("SELECT count(*) FROM run_delegations"))
	require.Zero(t, f.number(`SELECT count(*) FROM runtime_delegation_slots s WHERE row_to_json(s)::text LIKE '%batch-input-%'`))
}

func TestNextBatchJoinAndReplays(t *testing.T) {
	for _, scenario := range []string{"success", "partial_failure", "timeout", "early_failure"} {
		t.Run(scenario, func(t *testing.T) {
			f := newBatchFixture(t)
			f.begin()
			batch := f.delegate()
			for _, w := range f.children {
				w.accept("child")
			}
			result := f.parent.result(scenario != "early_failure")
			if scenario == "early_failure" {
				ack := f.parent.finish(result, 200)
				require.Equal(t, "failed", ack["run_status"])
				f.reconcile()
				require.Equal(t, 2, f.number("SELECT count(*) FROM run_cancellations WHERE run_id IN (SELECT child_run_id FROM run_delegations)"))
				require.Equal(t, 2, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
				return
			}
			early := f.parent.finish(result, 409)["error"].(batchBody)
			require.Equal(t, "JOIN_PENDING", early["code"])
			require.Equal(t, true, early["retryable"])
			require.Equal(t, result.ResultID.String(), early["result_id"])
			require.Greater(t, early["retry_after_ms"].(float64), float64(0))
			second := f.parent.finish(result, 409)["error"].(batchBody)
			require.Equal(t, early["check_by"], second["check_by"])
			require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_joins WHERE settled_at IS NULL"))
			require.Zero(t, f.number("SELECT count(*) FROM run_attempts WHERE result_id=$1", result.ResultID))
			changed := result
			changed.ResultID = uuid.New()
			require.Equal(t, "RESULT_ID_CONFLICT", f.parent.finish(changed, 409)["error"].(batchBody)["code"])
			changed = result
			changed.Output = batchBody{"summary": "replacement"}
			require.Equal(t, "RESULT_ID_CONFLICT", f.parent.finish(changed, 409)["error"].(batchBody)["code"])
			if scenario == "timeout" {
				f.exec(`UPDATE runtime_delegation_joins SET first_seen=clock_timestamp()-interval '60 seconds',check_by=clock_timestamp()-interval '1 millisecond'`)
			} else {
				for i, w := range f.children {
					childResult := w.result(scenario == "success" || i == 0)
					w.finish(childResult, 200)
					require.Equal(t, true, w.finish(childResult, 200)["replayed"])
				}
				view := f.poll(batch)
				require.Equal(t, "succeeded", batchSlot(view, 0)["state"])
				require.Equal(t, batchBody{"summary": "batch-allowed"}, batchSlot(view, 0)["output"])
				if scenario == "partial_failure" {
					require.Equal(t, "failed", batchSlot(view, 1)["state"])
					require.NotEmpty(t, batchSlot(view, 1)["error_code"])
					require.NotContains(t, batchSlot(view, 1), "output")
				}
				single := f.parent.single(uuid.NewString(), batchBody{"run_id": batchSlot(view, 0)["run_id"]}, true)
				require.Equal(t, 200, single.Code, single.Body.String())
				require.NotContains(t, single.Body.String(), "batch-secret")
				require.Contains(t, single.Body.String(), "batch-allowed")
				require.NotEqual(t, 200, f.children[1].single(uuid.NewString(), batchBody{"run_id": batchSlot(view, 0)["run_id"]}, true).Code)
			}
			ack := f.parent.finish(result, 200)
			require.Equal(t, false, ack["replayed"])
			expected := "success"
			if scenario != "success" {
				expected = "failed"
			}
			require.Equal(t, expected, ack["run_status"])
			replay := f.parent.finish(result, 200)
			require.Equal(t, true, replay["replayed"])
			require.Equal(t, expected, replay["run_status"])
			var code, output string
			require.NoError(t, f.pool.QueryRow(t.Context(), `SELECT COALESCE(error_code,''),COALESCE(output::text,'') FROM runs WHERE id=$1`, result.AttemptIdentity.RunID).Scan(&code, &output))
			if scenario == "partial_failure" {
				require.Equal(t, "child_not_successful", code)
			}
			if scenario == "timeout" {
				require.Equal(t, "join_timeout", code)
			}
			if scenario != "success" {
				require.NotContains(t, output, "batch-allowed")
			}
			require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_joins WHERE settled_at IS NOT NULL"))
			if scenario != "timeout" {
				require.Zero(t, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
			}
			f.parent.tool("get_delegated_batch", batchBody{"batch_ref": batch["batch_ref"], "after_seq": 0}, 409)
		})
	}
}

func TestNextBatchStrictAdmissionAndSerialTail(t *testing.T) {
	f := batchTestCore(t)
	f.children = append(f.children, f.worker())
	f.makePlan()
	f.enable()
	f.parent.connect(batchFeatures(false)...)
	for _, w := range f.children {
		w.connect(batchFeatures(true)...)
	}
	f.exec(`UPDATE runtime_delegation_policy SET user_slots=2,global_slots=2`)
	f.begin()
	held := f.worker()
	held.connect(runtime.RuntimeDelegatedRunReadFeature)
	single := f.parent.single(uuid.NewString(), runtime.CallAgentRequest{TargetAgentID: held.agent.id, Input: batchBody{"message": "independent"}}, false)
	require.Equal(t, 202, single.Code, single.Body.String())
	view := f.delegate()
	require.Equal(t, "reserved", view["state"])
	require.Equal(t, 1, f.number("SELECT count(*) FROM run_delegations"))
	require.Zero(t, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active AND kind='slot'"))
	require.Equal(t, 3, f.number("SELECT sum(cost_units) FROM runtime_delegation_capacity WHERE kind='slot'"))
	held.accept("")
	held.finish(held.result(true), 200)
	next := f.delegate()
	require.Equal(t, view["batch_ref"], next["batch_ref"])
	require.Equal(t, "running", batchSlot(next, 0)["state"])
	require.Equal(t, "running", batchSlot(next, 1)["state"])
	require.Equal(t, "reserved", batchSlot(next, 2)["state"])
	f.children[0].accept("child")
	f.children[0].finish(f.children[0].result(true), 200)
	tail := f.delegate()
	require.Equal(t, "running", batchSlot(tail, 2)["state"])
	require.Equal(t, 4, f.number("SELECT count(*) FROM run_delegations"))
	require.Equal(t, 2, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
	for _, w := range f.children[1:] {
		w.accept("child")
		w.finish(w.result(true), 200)
	}
	require.Equal(t, "success", f.parent.finish(f.parent.result(true), 200)["run_status"])
	require.Zero(t, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
}

func TestNextBatchSharedBudgetAndKeys(t *testing.T) {
	for _, scenario := range []string{"cost", "keys", "minimum", "same_key", "overspend_race"} {
		t.Run(scenario, func(t *testing.T) {
			f := newBatchFixture(t)
			switch scenario {
			case "cost", "overspend_race":
				f.exec("UPDATE runtime_delegation_policy SET global_cost=2,user_cost=2,parent_cost=2")
			case "minimum":
				f.exec("UPDATE runtime_delegation_policy SET max_parallel=1")
			case "keys":
				f.exec("UPDATE runtime_delegation_policy SET global_cost=100,user_cost=100,parent_cost=100")
			}
			if scenario == "minimum" {
				f.post("delegation-previews", f.plan, 409)
				f.requireNoWork()
				return
			}
			f.begin()
			key := uuid.NewString()
			if scenario == "same_key" {
				sum := sha256.Sum256([]byte(f.parent.offer.AttemptIdentity.RunID.String() + "\x00" + f.machine["request_key"].(string)))
				key = "native-delegation-" + hex.EncodeToString(sum[:])
			}
			held := f.worker()
			held.connect(runtime.RuntimeDelegatedRunReadFeature)
			single := func(key string) *httptest.ResponseRecorder {
				return f.parent.single(key, runtime.CallAgentRequest{TargetAgentID: held.agent.id, Input: batchBody{"message": "other"}}, false)
			}
			if scenario == "overspend_race" {
				results := make(chan *httptest.ResponseRecorder, 2)
				go func() { results <- single(key) }()
				go func() { results <- f.do(f.parent.toolCall("delegate_batch", f.machine)) }()
				first, second := <-results, <-results
				if first.Code >= 400 {
					first, second = second, first
				}
				require.Less(t, first.Code, 300, first.Body.String())
				require.Contains(t, []int{409, 429}, second.Code, second.Body.String())
				require.LessOrEqual(t, f.number("SELECT sum(cost_units) FROM runtime_delegation_capacity"), 2)
				return
			}
			if scenario == "keys" {
				for range 62 {
					rec := single(uuid.NewString())
					require.Equal(t, 202, rec.Code, rec.Body.String())
					held.accept("")
					held.finish(held.result(true), 200)
				}
			} else {
				rec := single(key)
				require.Equal(t, 202, rec.Code, rec.Body.String())
			}
			rec := f.do(f.parent.toolCall("delegate_batch", f.machine))
			require.Contains(t, []int{409, 429}, rec.Code, rec.Body.String())
			require.Zero(t, f.number("SELECT count(*) FROM runtime_delegation_batches"))
			require.Zero(t, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE kind<>'single'"))
		})
	}
}

func TestNextBatchResultProjectionAndLateRevocation(t *testing.T) {
	for _, scenario := range []string{"invalid", "revoked"} {
		t.Run(scenario, func(t *testing.T) {
			f := newBatchFixture(t)
			f.begin()
			b := f.delegate()
			for i, w := range f.children {
				w.accept("child")
				result := w.result(true)
				if i == 0 && scenario == "invalid" {
					result.Output = batchBody{"debug": "batch-secret"}
				}
				w.finish(result, 200)
			}
			if scenario == "revoked" {
				require.Equal(t, "succeeded", f.poll(b)["state"])
				f.exec("UPDATE runtime_delegation_targets SET readonly_verified=false WHERE target_agent_id=$1", f.children[0].agent.id)
			}
			v := f.poll(b)
			require.Equal(t, "failed", v["state"])
			require.Contains(t, []string{"denied", "failed"}, batchSlot(v, 0)["state"])
			require.NotContains(t, batchSlot(v, 0), "output")
			require.Equal(t, "succeeded", batchSlot(v, 1)["state"])
			require.Equal(t, "failed", f.parent.finish(f.parent.result(true), 200)["run_status"])
		})
	}
}
