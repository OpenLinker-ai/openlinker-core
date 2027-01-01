package runtime_test

import (
	"fmt"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func batchCrashGate(f *batchFixture, stage string) pgx.Tx {
	f.t.Helper()
	switch stage {
	case "admitted":
		f.exec(`CREATE FUNCTION batch_interrupt_start() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			PERFORM pg_advisory_xact_lock(182086,722);
			RETURN NEW;
		END $$;
		CREATE TRIGGER batch_interrupt_start BEFORE UPDATE OF state ON runtime_delegation_slots
		FOR EACH ROW WHEN (OLD.state='admitted' AND NEW.state='starting') EXECUTE FUNCTION batch_interrupt_start()`)
		f.t.Cleanup(func() {
			f.cleanup("DROP TRIGGER batch_interrupt_start ON runtime_delegation_slots; DROP FUNCTION batch_interrupt_start()")
		})
		return batchWriteGate(f, "SELECT pg_advisory_xact_lock(182086,722)")
	case "creating":
		return batchWriteGate(f, "LOCK TABLE run_delegations IN SHARE MODE")
	}
	return nil
}

func interruptBatchOwner(f *batchFixture, replica *batchReplica, stage string, fallback *presenceHarness) batchBody {
	t := f.t
	t.Helper()
	gate := batchCrashGate(f, stage)
	remote := f.parent.f
	request := f.parent.toolCall("delegate_batch", f.machine)
	replies := make(chan int, 1)
	go func() { replies <- remote.do(request).Code }()
	if gate != nil {
		require.Eventually(t, func() bool {
			return f.number("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock' AND application_name=$1", "batch-replica-"+replica.id.String()) == 1
		}, 8*time.Second, 10*time.Millisecond)
	} else {
		select {
		case <-replica.paused:
		case code := <-replies:
			t.Fatalf("creation returned HTTP %d before interruption", code)
		case <-time.After(10 * time.Second):
			t.Fatal("committed response not observed")
		}
	}
	var ref uuid.UUID
	parent := f.parent.offer.AttemptIdentity.RunID
	require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT batch_ref FROM runtime_delegation_batches WHERE parent_run_id=$1", parent).Scan(&ref))
	states := []string{"reserved", "admitted", "starting", "running"}
	expected := map[string][]int{
		"reserved":  {2, 0, 0, 0},
		"admitted":  {0, 2, 0, 0},
		"creating":  {0, 1, 1, 0},
		"committed": {0, 0, 0, 2},
	}
	for i, state := range states {
		require.Equal(t, expected[stage][i], f.number("SELECT count(*) FROM runtime_delegation_slots WHERE batch_ref=$1 AND state=$2", ref, state), state)
	}
	bound := expected[stage][3]
	active := 2 - expected[stage][0]
	check := func() {
		require.Equal(t, active, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE batch_ref=$1 AND active", ref))
		require.Equal(t, bound, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE batch_ref=$1 AND child_run_id IS NOT NULL AND consumed_units=1", ref))
		require.Equal(t, 1+bound, f.number("SELECT count(*) FROM run_delegations WHERE parent_run_id=$1", parent))
	}
	check()
	replica.kill(t)
	if gate != nil {
		require.NoError(t, gate.Rollback(t.Context()))
	}
	select {
	case code := <-replies:
		require.Equal(t, 502, code)
	case <-time.After(5 * time.Second):
		t.Fatal("interrupted HTTP request remained open")
	}
	replica.drain(f)
	check()
	old := f.parent.attachment
	f.presenceHarness = fallback
	require.Eventually(t, func() bool {
		return f.number("SELECT count(*) FROM runtime_sessions WHERE attached_core_instance_id=$1 AND status='active' AND heartbeat_at < clock_timestamp()-interval '5 milliseconds'", replica.id) == 4
	}, time.Second, 5*time.Millisecond)
	_, err := runtime.NewRuntimeSessionReaper(f.pool, 5*time.Millisecond).ReapStaleSessions(t.Context(), 64)
	require.NoError(t, err)
	require.Zero(t, f.number("SELECT count(*) FROM runtime_sessions WHERE attached_core_instance_id=$1 AND status='active'", replica.id))
	require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_sessions WHERE runtime_session_id=$1 AND status='offline'", f.parent.session))
	for _, w := range f.children {
		w.connect(batchFeatures(true)...)
	}
	f.parent.connect(batchFeatures(false)...)
	require.NotEqual(t, old, f.parent.attachment)
	require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_sessions WHERE runtime_session_id=$1 AND attached_core_instance_id<>$2 AND status='active'", f.parent.session, replica.id))
	t.Logf("killed=1 stage=%s committed_children=%d active_slots=%d old_connections=0", stage, bound, active)
	return f.poll(batchBody{"batch_ref": ref.String()})
}

func replayInterruptedBatch(f *batchFixture, held *batchWorker, previous batchBody, stage string) {
	t := f.t
	t.Helper()
	ref := previous["batch_ref"]
	held.finish(held.result(true), 200)
	if stage == "admitted" || stage == "creating" {
		require.Eventually(t, func() bool {
			return f.number("SELECT count(*) FROM runtime_delegation_slots WHERE batch_ref=$1 AND permit_until IS NOT NULL AND permit_until<=clock_timestamp()", ref) == 2
		}, 13*time.Second, 40*time.Millisecond)
		f.reconcile()
		require.Equal(t, 2, f.number("SELECT count(*) FROM runtime_delegation_slots WHERE batch_ref=$1 AND state='reserved' AND needs_input AND permit_until IS NULL", ref))
		require.Zero(t, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE batch_ref=$1 AND active", ref))
	}
	modified := batchCopy(t, f.machine)
	modified["request_key"] = uuid.NewString()
	f.parent.tool("delegate_batch", modified, 409)
	replayed := f.delegate()
	require.Equal(t, ref, replayed["batch_ref"])
	again := f.delegate()
	require.Equal(t, ref, again["batch_ref"])
	if stage == "admitted" || stage == "creating" {
		require.Equal(t, 2, f.number("SELECT count(*) FROM runtime_delegation_slots WHERE batch_ref=$1 AND fence>1", ref))
	}
	for i, w := range f.children {
		w.accept("child")
		run := w.offer.AttemptIdentity.RunID.String()
		if stage == "committed" {
			require.Equal(t, run, batchSlot(previous, i)["run_id"])
		}
		require.Equal(t, run, batchSlot(replayed, i)["run_id"])
		require.Equal(t, run, batchSlot(again, i)["run_id"])
		result := w.result(true)
		w.finish(result, 200)
		require.Equal(t, true, w.finish(result, 200)["replayed"])
	}
	require.Equal(t, "success", f.parent.finish(f.parent.result(true), 200)["run_status"])
	f.reconcile()
	f.reconcile()
	require.Equal(t, 3, f.number("SELECT count(*) FROM run_delegations"))
	require.Equal(t, 2, f.number(`SELECT count(*) FROM runtime_delegation_capacity c
		JOIN runtime_delegation_slots s USING(work_ref,batch_ref,child_run_id)
		JOIN runs r ON r.id=s.child_run_id WHERE c.batch_ref=$1 AND c.consumed_units=1 AND c.returned_units=0
		AND NOT c.active AND c.released_at IS NOT NULL AND r.status='success' AND s.state='succeeded'`, ref))
	require.Zero(t, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
}

func batchInterruptRace(f *batchFixture, stage, order string, ref any, requests []func() *httptest.ResponseRecorder, succeeded *[3]int) {
	t := f.t
	t.Helper()
	start := make(chan struct{})
	done := make(chan int, len(requests))
	replies := make([]*httptest.ResponseRecorder, len(requests))
	send := func(i int) {
		<-start
		replies[i] = requests[i]()
		done <- i
	}
	remaining := len(requests)
	receive := func() int {
		t.Helper()
		select {
		case i := <-done:
			remaining--
			return i
		case <-time.After(8 * time.Second):
			t.Fatal("cancellation blocked concurrent readers")
			return -1
		}
	}
	switch order {
	case "cancel_first":
		gate := batchWriteGate(f, "LOCK TABLE run_cancellations IN SHARE MODE")
		close(start)
		go send(3)
		batchAwaitBlocked(t, f, 1)
		for i := range 3 {
			go send(i)
		}
		batchAwaitBlocked(t, f, 2)
		require.NoError(t, gate.Commit(t.Context()))
	case "read_first":
		gate := batchWriteGate(f, "LOCK TABLE runtime_delegation_waiters IN SHARE MODE")
		close(start)
		go send(0)
		require.Eventually(t, func() bool {
			return f.number(`SELECT count(*) FROM pg_catalog.pg_locks WHERE database=(SELECT oid FROM pg_catalog.pg_database WHERE datname=current_database())
				AND relation='runtime_delegation_waiters'::regclass AND mode='RowExclusiveLock' AND NOT granted`) == 1
		}, 3*time.Second, 5*time.Millisecond)
		require.NoError(t, gate.Commit(t.Context()))
		go send(1)
		go send(2)
		require.ElementsMatch(t, []int{1, 2}, []int{receive(), receive()})
		waiting := 0
		if stage == "reserved" {
			waiting = 1
		}
		batchObserveWaiter(t, f, ref, waiting)
		go send(3)
	case "free":
		for i := range requests {
			go send(i)
		}
		close(start)
	default:
		t.Fatal("unknown cancellation order")
	}
	for remaining > 0 {
		receive()
	}
	require.Equal(t, 200, replies[3].Code, replies[3].Body.String())
	for i, rec := range replies[:3] {
		for _, value := range []string{"batch-input-", "batch-secret", "invocation_token"} {
			require.NotContains(t, rec.Body.String(), value)
		}
		if order == "read_first" && i > 0 {
			require.Equal(t, 200, rec.Code, rec.Body.String())
		}
		if rec.Code == 200 {
			require.NotEqual(t, "cancel_first", order)
			if i < 2 {
				require.Equal(t, ref, f.checkTool(rec, 200)["batch_ref"])
			}
			succeeded[i]++
		} else {
			require.Contains(t, []int{403, 409}, rec.Code, rec.Body.String())
			require.NotContains(t, rec.Body.String(), ref)
		}
	}
}

func cancelInterruptedBatch(f *batchFixture, held *batchWorker, v batchBody, stage, order string, unconfirmed bool, succeeded *[3]int) {
	t := f.t
	t.Helper()
	committed := stage == "committed"
	ref := v["batch_ref"]
	if committed {
		for _, w := range f.children {
			w.accept("child")
		}
		v = f.poll(v)
	}
	singleID := held.offer.AttemptIdentity.RunID
	read := func() *httptest.ResponseRecorder {
		return f.parent.single(uuid.NewString(), batchBody{"run_id": singleID.String()}, true)
	}
	require.Equal(t, 200, read().Code)
	wait := f.parent.toolCall("wait_delegated_batch", batchBody{"batch_ref": ref, "after_seq": v["next_seq"], "timeout_ms": 30000})
	get := f.parent.toolCall("get_delegated_batch", batchBody{"batch_ref": ref, "after_seq": 0})
	cancel := batchCancelRequest(f)
	requests := []func() *httptest.ResponseRecorder{
		func() *httptest.ResponseRecorder { return f.do(wait) },
		func() *httptest.ResponseRecorder { return f.do(get) },
		read,
		func() *httptest.ResponseRecorder { return f.do(cancel) },
	}
	batchInterruptRace(f, stage, order, ref, requests, succeeded)
	f.parent.stopped()
	f.reconcile()
	f.parent.tool("delegate_batch", f.machine, 409)
	f.checkTool(f.do(wait), 409)
	f.checkTool(f.do(get), 409)
	require.Contains(t, []int{403, 409}, read().Code)
	if f.number("SELECT count(*) FROM run_cancellations WHERE run_id=$1", singleID) == 1 {
		held.stopped()
	} else {
		held.finish(held.result(true), 200)
	}
	consumed, pending := 0, 0
	if committed {
		require.Equal(t, 2, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE batch_ref=$1 AND active", ref))
		f.children[0].stopped()
		consumed = 2
		if unconfirmed {
			batchUnconfirmed(f.children[1])
			pending = 1
		} else {
			f.children[1].stopped()
		}
	}
	f.reconcile()
	f.reconcile()
	require.Equal(t, 1+consumed, f.number("SELECT count(*) FROM run_delegations WHERE parent_run_id=$1", f.parent.offer.AttemptIdentity.RunID))
	require.Equal(t, consumed, f.number("SELECT sum(consumed_units) FROM runtime_delegation_capacity WHERE batch_ref=$1", ref))
	require.Equal(t, 2-consumed, f.number("SELECT sum(returned_units) FROM runtime_delegation_capacity WHERE batch_ref=$1", ref))
	require.Equal(t, pending, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE batch_ref=$1 AND active", ref))
	require.Equal(t, pending, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE active"))
	require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_batches WHERE batch_ref=$1 AND sealed_at IS NOT NULL", ref))
	require.Zero(t, f.number("SELECT count(*) FROM runtime_delegation_slots WHERE batch_ref=$1 AND permit_until IS NOT NULL", ref))
	require.Zero(t, f.number("SELECT count(*) FROM runtime_delegation_waiters WHERE batch_ref=$1", ref))
}

func TestNextBatchInterruptedCreation(t *testing.T) {
	if child := os.Getenv(batchProcessEnv); child != "" {
		value, stage, ok := strings.Cut(child, ":")
		require.True(t, ok)
		id, err := uuid.Parse(value)
		require.NoError(t, err)
		require.Contains(t, []string{"reserved", "admitted", "creating", "committed", "compete"}, stage)
		serveBatchReplica(t, id, stage)
		return
	}
	for _, stage := range []string{"reserved", "admitted", "creating", "committed"} {
		for _, action := range []string{"cancel_first", "read_first", "free", "replay"} {
			t.Run(stage+"/"+action, func(t *testing.T) {
				root := batchTestCore(t)
				root.enable()
				limit := 3
				if stage == "reserved" {
					limit = 2
				}
				root.exec("UPDATE runtime_delegation_policy SET global_slots=$1,user_slots=$1,global_cost=500,user_cost=500", limit)
				deadlocks := func() int {
					return root.number("SELECT deadlocks FROM pg_stat_database WHERE datname=current_database()")
				}
				before := deadlocks()
				rounds, ran := 1, 0
				if action == "free" {
					rounds = 100
				}
				var succeeded [3]int
				for round := range rounds {
					if !t.Run(fmt.Sprintf("%03d", round+1), func(t *testing.T) {
						base := *root
						wire := *root.presenceHarness
						wire.t = t
						base.presenceHarness = &wire
						replica := startBatchReplica(t, stage)
						f := replica.peer(&base, true)
						f.begin()
						held := f.worker()
						held.connect(runtime.RuntimeDelegatedRunReadFeature)
						require.Equal(t, 202, requestSingle(f.parent, held))
						held.accept("")
						view := interruptBatchOwner(f, replica, stage, &wire)
						held.connect(runtime.RuntimeDelegatedRunReadFeature)
						if action == "replay" {
							replayInterruptedBatch(f, held, view, stage)
						} else {
							cancelInterruptedBatch(f, held, view, stage, action, round == rounds-1, &succeeded)
						}
						ran++
					}) {
						return
					}
				}
				t.Logf("stage=%s order=%s rounds=%d kills=%d wait_ok=%d batch_ok=%d direct_ok=%d deadlocks=%d", stage, action, ran, ran, succeeded[0], succeeded[1], succeeded[2], deadlocks()-before)
				require.Equal(t, before, deadlocks())
			})
		}
	}
}
