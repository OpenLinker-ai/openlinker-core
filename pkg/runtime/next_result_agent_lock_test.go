package runtime_test

import (
	"context"
	"net/http/httptest"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func agentLockRounds(t *testing.T) int {
	t.Helper()
	value := os.Getenv("OPENLINKER_TEST_AGENT_LOCK_ROUNDS")
	if value == "" {
		return 15
	}
	rounds, err := strconv.Atoi(value)
	require.NoError(t, err)
	require.Positive(t, rounds)
	return rounds
}

type agentLockReply struct {
	rec  *httptest.ResponseRecorder
	took time.Duration
}

func agentLockPeer(f *batchFixture, shared *batchWorker) *batchWorker {
	f.t.Helper()
	peer := f.workerFor(shared.agent)
	peer.connect(batchFeatures(true)...)
	return peer
}

func agentLockDeliver(f *batchFixture, workers []*batchWorker) ([]agentLockReply, []presenceCall) {
	f.t.Helper()
	calls := []presenceCall{}
	for _, w := range workers {
		calls = append(calls, batchResultRequest(w))
	}
	replies := make([]agentLockReply, len(calls))
	start := make(chan struct{})
	done := make(chan struct{}, len(calls))
	for i := range calls {
		go func() {
			<-start
			at := time.Now()
			rec := f.do(calls[i])
			replies[i] = agentLockReply{rec: rec, took: time.Since(at)}
			done <- struct{}{}
		}()
	}
	close(start)
	for range calls {
		<-done
	}
	return replies, calls
}

func agentLockDeadlocks(f *batchFixture) int {
	f.t.Helper()
	f.exec("SELECT pg_stat_force_next_flush()")
	time.Sleep(20 * time.Millisecond)
	return f.number("SELECT deadlocks FROM pg_stat_database WHERE datname=current_database()")
}

func agentLockResend(f *batchFixture, replies []agentLockReply, calls []presenceCall, codes map[int]int) (time.Duration, string) {
	f.t.Helper()
	var longest time.Duration
	refusal := ""
	for i, reply := range replies {
		codes[reply.rec.Code]++
		longest = max(longest, reply.took)
		if reply.rec.Code == 200 {
			continue
		}
		refusal = reply.rec.Body.String()
		again := f.do(calls[i])
		require.Equal(f.t, 200, again.Code, again.Body.String())
	}
	return longest, refusal
}

func TestNextBatchSharedTargetTwoHosts(t *testing.T) {
	rounds := agentLockRounds(t)
	f := newBatchFixture(t)
	f.exec("UPDATE runtime_delegation_policy SET global_cost=900,user_cost=400")
	first := f.children[0]
	second := agentLockPeer(f, first)
	g := *f
	g.actor = insertCreator(t, f.pool)
	f.exec("INSERT INTO runtime_delegation_pilots(deployment_id,user_id,max_parallel) VALUES($1,$2,4)", f.cfg.WorkDeploymentID, g.actor)
	g.parent = g.worker()
	own := g.worker()
	g.children = []*batchWorker{second, own}
	g.enableTarget(second)
	g.enableTarget(own)
	own.connect(batchFeatures(true)...)
	pairs := []*batchFixture{f, &g}
	shared := []*batchWorker{first, second}
	prior := agentLockDeadlocks(f)
	codes := map[int]int{}
	slow := 0
	var longest time.Duration
	for round := range rounds {
		if round%5 == 0 {
			for _, x := range pairs {
				x.parent.connect(batchFeatures(false)...)
				for _, w := range x.children {
					w.connect(batchFeatures(true)...)
				}
			}
		}
		for _, x := range pairs {
			x.makePlan()
			x.begin()
			x.delegate()
		}
		for _, w := range shared {
			w.accept("child")
		}
		f.children[1].accept("child")
		own.accept("child")
		replies, calls := agentLockDeliver(f, shared)
		took, _ := agentLockResend(f, replies, calls, codes)
		longest = max(longest, took)
		if took > 900*time.Millisecond {
			slow++
		}
		for _, w := range []*batchWorker{f.children[1], own} {
			w.finish(w.result(true), 200)
		}
		for _, x := range pairs {
			require.Equal(t, "success", x.parent.finish(x.parent.result(true), 200)["run_status"])
		}
	}
	diff := agentLockDeadlocks(f) - prior
	t.Logf("two owners, one shared Agent on two hosts, %d pairs: codes=%v deadlocks=%d pairs over 900ms=%d slowest=%s", rounds, codes, diff, slow, longest.Round(time.Millisecond))
	require.Zero(t, diff)
}

func agentLockParents(t *testing.T) (int, map[int]int, time.Duration) {
	t.Helper()
	rounds := agentLockRounds(t)
	f := newBatchFixture(t)
	f.exec("UPDATE runtime_delegation_policy SET global_cost=900,user_cost=400")
	g := *f
	g.actor = insertCreator(t, f.pool)
	f.exec("INSERT INTO runtime_delegation_pilots(deployment_id,user_id,max_parallel) VALUES($1,$2,4)", f.cfg.WorkDeploymentID, g.actor)
	g.parent = f.workerFor(f.parent.agent)
	one, two := g.worker(), g.worker()
	g.children = []*batchWorker{one, two}
	g.enableTarget(one)
	g.enableTarget(two)
	pairs := []*batchFixture{f, &g}
	prior := agentLockDeadlocks(f)
	codes := map[int]int{}
	var longest time.Duration
	for round := range rounds {
		if round%5 == 0 {
			for _, x := range pairs {
				x.parent.connect(batchFeatures(false)...)
				for _, w := range x.children {
					w.connect(batchFeatures(true)...)
				}
			}
		}
		for _, x := range pairs {
			x.makePlan()
			x.begin()
			x.delegate()
		}
		for _, x := range pairs {
			for _, w := range x.children {
				w.accept("child")
				w.finish(w.result(true), 200)
			}
		}
		replies, calls := agentLockDeliver(f, []*batchWorker{f.parent, g.parent})
		took, refusal := agentLockResend(f, replies, calls, codes)
		if refusal != "" && codes[500]+codes[503] <= 1 {
			t.Log(refusal)
		}
		longest = max(longest, took)
	}
	return agentLockDeadlocks(f) - prior, codes, longest
}

func TestNextBatchSharedParentTwoHosts(t *testing.T) {
	diff, codes, longest := agentLockParents(t)
	t.Logf("two owners, one parent Agent on two hosts: codes=%v deadlocks=%d slowest=%s", codes, diff, longest.Round(time.Millisecond))
	require.Zero(t, diff)
}

func TestWorkSessionNextResultsTwoHosts(t *testing.T) {
	rounds := agentLockRounds(t)
	f := nextSessionTest(t, "fresh_session.v1", "readonly_input.v1")
	hosts := func() []string {
		refs := []string{}
		for _, item := range f.view(f.owner, "/agents/"+f.agent.id.String()+"/isolation")["items"].([]any) {
			refs = append(refs, item.(sessionJSON)["isolation_ref"].(string))
		}
		return refs
	}
	f.active()
	sessions := []string{f.session}
	known := hosts()
	require.Len(t, known, 1)
	g := &batchFixture{presenceHarness: f.presenceHarness, actor: f.owner}
	peer := g.workerFor(f.agent)
	peer.connect("fresh_session.v1", "readonly_input.v1", "native_isolation.v1", sessionNativeFixture)
	second := ""
	for _, ref := range hosts() {
		if ref != known[0] {
			second = ref
		}
	}
	require.NotEmpty(t, second)
	created := f.actionNext(f.owner, "fresh.create", "/sessions/fresh", sessionJSON{}, "", sessionJSON{"agent_ref": f.agent.id.String(), "isolation_ref": second}, 201)
	f.session = created["session_id"].(string)
	f.add(f.proposer, "proposer")
	f.seal()
	sessions = append(sessions, f.session)
	w := f.workerFixture
	deadlocks := func() int {
		f.execNext("SELECT pg_stat_force_next_flush()")
		time.Sleep(20 * time.Millisecond)
		return f.count("SELECT deadlocks FROM pg_stat_database WHERE datname=current_database()")
	}
	finish := runtime.NewResultFinalizer(f.pool, nil, nil)
	prior := deadlocks()
	failed, slow := 0, 0
	var longest time.Duration
	refusal := ""
	for range rounds {
		f.execNext("DELETE FROM work_limits")
		f.session = sessions[0]
		f.claimFresh(f.sendFresh(nextText("answer me")))
		f.attest()
		request := runtime.RuntimeResultRequest{AttemptIdentity: w.offer.AttemptIdentity.RuntimeIdentity(), ResultID: uuid.New(), Status: "success", Output: sessionJSON{"summary": "done"}}
		f.session = sessions[1]
		f.sendFresh(nextText("answer me"))
		peer.accept("")
		peer.request("runs/"+peer.offer.AttemptIdentity.RunID.String()+"/session-start", batchBody{"attempt_identity": peer.offer.AttemptIdentity, "session_sha256": nextSHA([]byte(f.session)), "channel": "node_readonly_v1", "policy_version": 1}, 200)
		call := batchResultRequest(peer)
		start := make(chan struct{})
		var wg sync.WaitGroup
		var first error
		var other string
		took := make([]time.Duration, 2)
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			at := time.Now()
			_, first = finish.Finalize(t.Context(), w.principal.EventPrincipal(), request)
			took[0] = time.Since(at)
		}()
		go func() {
			defer wg.Done()
			<-start
			at := time.Now()
			if rec := f.do(call); rec.Code != 200 {
				other = rec.Body.String()
			}
			took[1] = time.Since(at)
		}()
		close(start)
		wg.Wait()
		for _, each := range took {
			longest = max(longest, each)
			if each > 900*time.Millisecond {
				slow++
			}
		}
		if first != nil {
			failed++
			refusal = first.Error()
			_, first = finish.Finalize(t.Context(), w.principal.EventPrincipal(), request)
			require.NoError(t, first)
		}
		if other != "" {
			failed++
			refusal = other
			require.Equal(t, 200, f.do(call).Code)
		}
	}
	diff := deadlocks() - prior
	t.Logf("two protected sessions of one Agent on two hosts, %d pairs: failed=%d deadlocks=%d over 900ms=%d slowest=%s last=%s", rounds, failed, diff, slow, longest.Round(time.Millisecond), refusal)
	require.Zero(t, diff)
	require.Zero(t, failed)
}

func TestNextResultObservesConcurrentAgentStop(t *testing.T) {
	for _, role := range []string{"target", "parent_of_child", "parent"} {
		t.Run(role, func(t *testing.T) {
			f := newBatchFixture(t)
			f.begin()
			f.delegate()
			for _, w := range f.children {
				w.accept("child")
			}
			sender, stopped := f.children[0], f.children[0]
			if role != "target" {
				stopped = f.parent
			}
			if role == "parent" {
				sender = f.parent
				for _, w := range f.children {
					w.finish(w.result(true), 200)
				}
			}
			gate, err := f.pool.Begin(t.Context())
			require.NoError(t, err)
			defer gate.Rollback(context.Background())
			_, err = gate.Exec(t.Context(), "UPDATE agents SET lifecycle_status='disabled' WHERE id=$1", stopped.agent.id)
			require.NoError(t, err)
			reply := make(chan *httptest.ResponseRecorder, 1)
			call := batchResultRequest(sender)
			go func() { reply <- f.do(call) }()
			if role != "parent_of_child" {
				batchAwaitBlocked(t, f, 1)
			} else {
				select {
				case rec := <-reply:
					require.Equal(t, 200, rec.Code, rec.Body.String())
					reply <- rec
				case <-time.After(4 * time.Second):
					t.Fatal("a child result waited for its parent Agent row")
				}
			}
			require.NoError(t, gate.Commit(t.Context()))
			rec := <-reply
			if role == "parent_of_child" {
				return
			}
			require.Equal(t, 409, rec.Code, rec.Body.String())
			require.Zero(t, f.number("SELECT count(*) FROM runs WHERE id=$1 AND status='success'", sender.offer.AttemptIdentity.RunID))
			require.Zero(t, f.number("SELECT count(*) FROM run_accounting_ledger WHERE run_id=$1", sender.offer.AttemptIdentity.RunID))
		})
	}
}

func TestWorkSessionNextResultObservesConcurrentAgentStop(t *testing.T) {
	f := nextSessionTest(t, "fresh_session.v1", "readonly_input.v1")
	f.active()
	run := f.sendFresh(nextText("answer me"))
	f.claimFresh(run)
	f.attest()
	gate, err := f.pool.Begin(t.Context())
	require.NoError(t, err)
	defer gate.Rollback(context.Background())
	_, err = gate.Exec(t.Context(), "UPDATE agents SET lifecycle_status='disabled' WHERE id=$1", f.agent.id)
	require.NoError(t, err)
	request := runtime.RuntimeResultRequest{AttemptIdentity: f.workerFixture.offer.AttemptIdentity.RuntimeIdentity(), ResultID: uuid.New(), Status: "success", Output: sessionJSON{"summary": "done"}}
	finish := runtime.NewResultFinalizer(f.pool, nil, nil)
	done := make(chan error, 1)
	go func() {
		_, err := finish.Finalize(context.Background(), f.workerFixture.principal.EventPrincipal(), request)
		done <- err
	}()
	require.Eventually(t, func() bool {
		return f.count("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock' AND backend_type='client backend'") >= 1 || len(done) == 1
	}, 4*time.Second, 5*time.Millisecond)
	require.NoError(t, gate.Commit(t.Context()))
	require.Error(t, <-done)
	require.Zero(t, f.count("SELECT count(*) FROM runs WHERE id=$1 AND status='success'", f.workerFixture.offer.AttemptIdentity.RunID))
}
