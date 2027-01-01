package runtime_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func TestNextBatchWebsocketJoinPending(t *testing.T) {
	f := configuredBatchCore(t, true)
	f.enable()
	server := httptest.NewServer(f.echo)
	defer server.Close()
	w := f.parent
	ws, res, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+batchMachinePath+"ws", http.Header{"Authorization": []string{"Bearer " + w.token}, runtime.RuntimeNodeIDHeader: []string{w.node.String()}})
	if res != nil && res.Body != nil {
		_ = res.Body.Close()
	}
	require.NoError(t, err)
	defer ws.Close()
	features := append(runtime.RuntimeRequiredFeatures(), batchFeatures(false)...)
	sort.Strings(features)
	hello := runtime.RuntimeHelloPayload{NodeID: w.node, AgentID: w.agent.id, RuntimeSessionID: w.session, SessionEpoch: 1, WorkerID: "batch-" + w.node.String(), NodeVersion: "batch-1", Capacity: 4, Features: features, ContractDigest: runtime.RuntimeContractDigest}
	require.NoError(t, sendDispatchIntegrationMessage(ws, runtime.RuntimeMessageHello, hello))
	read := func(kind runtime.RuntimeMessageType) runtime.RuntimeEnvelope {
		t.Helper()
		require.NoError(t, ws.SetReadDeadline(time.Now().Add(10*time.Second)))
		var msg runtime.RuntimeEnvelope
		require.NoError(t, ws.ReadJSON(&msg))
		require.Equal(t, kind, msg.Type)
		return msg
	}
	ready := decodePresenceObject(t, read(runtime.RuntimeMessageReady).Payload)
	require.Contains(t, ready["features"], batchPendingFeature)
	w.attachment = ready["attachment_id"].(string)
	for _, child := range f.children {
		child.connect(batchFeatures(true)...)
	}
	receipt := f.post("authorized-runs", f.launchBody(f.approve()), 202)
	offer := read(runtime.RuntimeMessageRunAssigned)
	require.NoError(t, json.Unmarshal(offer.Payload, &w.offer))
	require.Equal(t, receipt["run_id"], w.offer.AttemptIdentity.RunID.String())
	require.NoError(t, sendDispatchIntegrationMessage(ws, runtime.RuntimeMessageAssignmentAck, runtime.RunAssignmentAckPayload{AttemptIdentity: w.offer.AttemptIdentity}, &offer.MessageID))
	read(runtime.RuntimeMessageAssignmentConfirmed)
	require.Equal(t, "running", f.delegate()["state"])
	result := w.result(true)
	message, err := runtime.NewRuntimeTypedMessage(runtime.RuntimeMessageRunResult, nil, result)
	require.NoError(t, err)
	require.NoError(t, ws.WriteJSON(message))
	pending := read(runtime.RuntimeMessageError)
	require.Equal(t, &message.MessageID, pending.ReplyToMessageID)
	detail := decodePresenceObject(t, pending.Payload)
	require.Equal(t, "JOIN_PENDING", detail["code"])
	require.Equal(t, result.ResultID.String(), detail["result_id"])
	require.Equal(t, true, detail["retryable"])
	require.NotEmpty(t, detail["check_by"])
	for _, child := range f.children {
		child.accept("child")
		child.finish(child.result(true), 200)
	}
	require.NoError(t, sendDispatchIntegrationMessage(ws, runtime.RuntimeMessageRunResult, result))
	ack := decodePresenceObject(t, read(runtime.RuntimeMessageRunResultAck).Payload)
	require.Equal(t, "success", ack["classification"])
	require.Equal(t, result.ResultID.String(), ack["result_id"])
}

type batchWorkInterval struct {
	start, end time.Time
	slot       int
}

const batchClockBound = time.Millisecond
const batchWorkSize = 32_000_000

func TestNextBatchProductionHost(t *testing.T) {
	for _, plan := range batchNativeHosts() {
		name, mode, parallel := plan.product, plan.transport, plan.parallel
		binary := os.Getenv("OPENLINKER_TEST_NEXT_" + name)
		t.Run(plan.key, func(t *testing.T) {
			if binary == "" {
				t.Skip("requires OPENLINKER_TEST_NEXT_" + name)
			}
			require.True(t, filepath.IsAbs(binary))
			buildMode := batchBuildMode(t, binary, name)
			disruption := &batchDisruption{transport: mode}
			disruption.plugin = name == "PLUGIN"
			t.Cleanup(disruption.sockets.Wait)
			platform := httptest.NewUnstartedServer(nil)
			t.Setenv("API_URL", "http://"+platform.Listener.Addr().String())
			t.Setenv("RUN_TIMEOUT_SECONDS", "100")
			f := configuredBatchCore(t, true)
			f.nativeHost = plan
			for _, value := range []batchBody{f.plan, f.machine} {
				value["min_parallel"] = parallel
				value["max_parallel"] = parallel
			}
			disruption.f = f
			disruption.attach(platform)
			platform.Start()
			t.Cleanup(platform.Close)
			var mu sync.Mutex
			var work []batchWorkInterval
			arrivals := newBatchWorkGate(parallel)
			var requests batchNativeRequests
			provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				turn, ok := readNativeTurn(t, w, r, plan.child)
				if !ok {
					t.Error("unexpected native request")
					return
				}
				slot, ok := requests.accept(disruption.revoking.Load(), turn)
				if !ok {
					t.Error("repeated or mixed native child workload")
					w.WriteHeader(400)
					return
				}
				if disruption.stop(r.Context()) {
					return
				}
				select {
				case <-disruption.waiting:
				case <-r.Context().Done():
					return
				case <-time.After(12 * time.Second):
					t.Error("parent did not wait for the active group")
					w.WriteHeader(503)
					return
				}
				wait, cancel := context.WithTimeout(r.Context(), 12*time.Second)
				err := arrivals.enter(wait, slot)
				cancel()
				if err != nil {
					t.Errorf("batch work could not start: %v", err)
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				start := time.Now()
				count := batchWorkload(batchWorkSize)
				end := time.Now()
				mu.Lock()
				work = append(work, batchWorkInterval{start, end, slot})
				mu.Unlock()
				if slot == 0 {
					disruption.disconnect()
				}
				turn.respond(w, fmt.Sprint(count), true)
			}))
			t.Cleanup(provider.Close)
			f.nativeBinding = nativeFixtureBinding(t, strings.ToLower(name), plan.child, "child", provider.URL)
			require.NotEmpty(t, f.nativeBinding)
			f.enable()
			for _, worker := range f.children {
				disruption.stops = append(disruption.stops, worker.startHost(binary, platform.URL, provider.URL, mode, "child", false, disruption.plugin))
			}
			disruption.stops = append(disruption.stops, f.parent.startHost(binary, platform.URL, "", mode, "parent", true, false))
			require.Eventually(t, func() bool {
				return f.number("SELECT count(*) FROM runtime_sessions WHERE status='active' AND features @> ARRAY['delegation_batch.v1','delegation_join_pending.v1']") == 3
			}, 30*time.Second, 100*time.Millisecond)
			require.Equal(t, 2, f.number(`SELECT count(DISTINCT s.agent_id) FROM runtime_sessions s JOIN runtime_nodes n USING(node_id)
                         JOIN runtime_native_bindings b ON b.agent_id=s.agent_id AND b.enabled AND b.native_binding=$1
                         JOIN runtime_delegation_targets t ON t.target_agent_id=b.agent_id AND t.operator_id=b.operator_id AND t.native_generation=b.generation
                         WHERE s.status='active' AND s.features @> ARRAY['delegation_readonly.v1'] AND t.parent_agent_id=$2 AND t.readonly_verified
                         AND public.runtime_native_matches(s.features,b.native_binding) AND public.runtime_native_matches(n.features,b.native_binding)`, f.nativeBinding, f.parent.agent.id))
			anchor := f.measureClock(t)
			receipt := f.post("authorized-runs", f.launchBody(f.approve()), 202)
			require.Eventually(t, func() bool {
				return f.number("SELECT count(*) FROM runs WHERE id=$1 AND status<>'running'", receipt["run_id"]) == 1
			}, 90*time.Second, 100*time.Millisecond)
			require.Equal(t, 3, f.number("SELECT count(*) FROM runs WHERE status='success'"))
			require.Equal(t, 2, f.number("SELECT count(DISTINCT a.node_id) FROM run_attempts a JOIN run_delegations d ON d.child_run_id=a.run_id WHERE a.accepted_at IS NOT NULL AND a.result_id IS NOT NULL"))
			require.Equal(t, 1, f.number("SELECT count(DISTINCT r.user_id) FROM runs r JOIN run_delegations d ON d.child_run_id=r.id"))
			require.Equal(t, 2, f.number("SELECT sum(consumed_units) FROM runtime_delegation_capacity WHERE kind='slot' AND NOT active"))
			require.True(t, disruption.reconnected(), "the active child did not reconnect")
			finalClock := f.measureClock(t)
			disruption.revoke(t, binary, platform.URL)
			for _, stop := range disruption.stops {
				stop.signal()
			}
			for _, stop := range disruption.stops {
				stop.wait()
			}
			mu.Lock()
			defer mu.Unlock()
			require.Len(t, work, 2)
			if work[1].start.Before(work[0].start) {
				work[1], work[0] = work[0], work[1]
			}
			overlap := min(work[0].end.Sub(work[1].start), work[1].end.Sub(work[1].start))
			const uncertainty = batchClockBound
			t.Logf("product=%s transport=%s limit=%d agents=2 users=1 sessions=2 work_ms=[%d,%d] offset_ms=%d lower_us=%d upper_us=%d clock=same_process_monotonic", name, mode, parallel, work[0].end.Sub(work[0].start).Milliseconds(), work[1].end.Sub(work[1].start).Milliseconds(), work[1].start.Sub(work[0].start).Milliseconds(), (overlap - 2*uncertainty).Microseconds(), (overlap + 2*uncertainty).Microseconds())
			if parallel == 2 {
				require.Positive(t, overlap-2*uncertainty)
			} else {
				require.LessOrEqual(t, overlap+2*uncertainty, time.Duration(0))
			}
			require.True(t, requests.complete())
			t.Logf("native_children=%s parent_provider=%s instructions=separate successful=2 interrupted=2", plan.child, plan.parent)
			disruption.evidence(t, receipt["run_id"], buildMode, anchor, finalClock, work)
		})
	}
}

func batchWorkload(size int) int {
	composite := make([]bool, size)
	count := 0
	for n := 2; n < size; n++ {
		if composite[n] {
			continue
		}
		count++
		if n > size/n {
			continue
		}
		for i := n * n; i < size; i += n {
			composite[i] = true
		}
	}
	return count
}

type batchHostExit struct{ signal, wait func() }

func (w *batchWorker) startHost(binary, platform, provider, mode, role string, waitForGroup, pendingDrain bool) batchHostExit {
	t := w.f.t
	t.Helper()
	home, err := os.MkdirTemp(os.Getenv("TMPDIR"), "bh")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(home)) })
	cfg := batchBody{"Agent": w.agent.id, "Node": w.node, "Token": w.token, "Platform": platform, "Mode": mode, "Role": role}
	client := w.f.nativeHost.child
	if role == "parent" {
		client = w.f.nativeHost.parent
		cfg["Batch"] = w.f.machine
		cfg["Wait"] = waitForGroup
	} else {
		cfg["ProviderURL"] = provider
	}
	require.Contains(t, []string{"codex", "claude"}, client)
	cfg["Provider"] = client
	command := exec.CommandContext(context.WithoutCancel(t.Context()), binary, "-test.run=^TestNextProductionHost$", "-test.v", "-test.timeout=180s")
	command.Dir = home
	command.Env = []string{"HOME=" + home, "TMPDIR=" + home, "OPENLINKER_TEST_NEXT_HOST=1"}
	if pendingDrain {
		command.Env = append(command.Env, "OPENLINKER_TEST_PENDING_DRAIN=1")
	}
	key := "OPENLINKER_TEST_NATIVE_" + strings.ToUpper(client)
	if role == "parent" {
		key += "_BIN"
	} else {
		key += "_EXECUTABLE"
	}
	require.True(t, filepath.IsAbs(os.Getenv(key)))
	for _, key := range []string{"PATH", key} {
		if value := os.Getenv(key); value != "" {
			command.Env = append(command.Env, key+"="+value)
		}
	}
	stdin, err := command.StdinPipe()
	require.NoError(t, err)
	var log bytes.Buffer
	command.Stdout = &log
	command.Stderr = &log
	require.NoError(t, command.Start())
	type completion struct {
		err error
		at  time.Time
	}
	done := make(chan completion, 1)
	go func() { done <- completion{command.Wait(), time.Now()} }()
	var started time.Time
	stop := sync.OnceFunc(func() { started = time.Now(); _ = stdin.Close() })
	wait := sync.OnceFunc(func() {
		stop()
		select {
		case result := <-done:
			if result.err == nil {
				batchHostTranscript(t, role, filepath.Base(home), pendingDrain, log.Bytes())
			}
			if result.err != nil {
				t.Errorf("%s exited %v (%d output bytes)", role, result.err, log.Len())
			}
			if pendingDrain {
				elapsed := result.at.Sub(started)
				if elapsed < 14*time.Second || elapsed > 24*time.Second || !strings.Contains(log.String(), "acknowledged RuntimeDrainTimeoutError after 15s") {
					t.Errorf("%s unresolved work did not produce the expected bounded drain failure in %v", role, elapsed)
				} else {
					t.Logf("role=%s drain=RuntimeDrainTimeoutError elapsed_ms=%d", role, elapsed.Milliseconds())
				}
			}
		case <-time.After(25 * time.Second):
			_ = command.Process.Kill()
			<-done
			t.Errorf("%s did not stop", role)
		}
	})
	t.Cleanup(wait)
	require.NoError(t, json.NewEncoder(stdin).Encode(cfg))
	return batchHostExit{signal: stop, wait: wait}
}
