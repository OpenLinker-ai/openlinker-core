package runtime_test

import (
	"bytes"
	"context"
	"debug/buildinfo"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func (w *batchWorker) startBatchSDK(binary, platform, transport, role string) batchHostExit {
	t := w.f.t
	t.Helper()
	home := t.TempDir()
	options := batchBody{"Node": w.node, "Agent": w.agent.id, "Token": w.token, "Dir": home, "Mode": transport, "Platform": platform, "Role": role}
	if role == "parent" {
		options["Batch"] = w.f.machine
	}
	ctx, finish := context.WithTimeout(context.WithoutCancel(t.Context()), 70*time.Second)
	cmd := exec.CommandContext(ctx, binary)
	cmd.Dir = home
	cmd.Env = []string{"HOME=" + home, "TMPDIR=" + home}
	stdin, err := cmd.StdinPipe()
	require.NoError(t, err)
	var output bytes.Buffer
	cmd.Stdout = &output
	cmd.Stderr = &output
	require.NoError(t, cmd.Start())
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	stop := sync.OnceFunc(func() { _ = stdin.Close() })
	wait := sync.OnceFunc(func() {
		defer finish()
		stop()
		select {
		case err := <-done:
			require.NoError(t, err, "%s SDK worker", role)
			require.NotContains(t, output.String(), w.token)
			require.Contains(t, output.String(), "sdk_worker_stopped")
			if !t.Failed() {
				require.Equal(t, 1, strings.Count(output.String(), "sdk_completed_"+role))
				if role == "parent" {
					require.Equal(t, 1, strings.Count(output.String(), "sdk_initial_delegate"))
				}
			}
		case <-time.After(12 * time.Second):
			finish()
			<-done
			t.Errorf("%s SDK worker failed to stop", role)
		}
	})
	t.Cleanup(wait)
	require.NoError(t, json.NewEncoder(stdin).Encode(options))
	return batchHostExit{signal: stop, wait: wait}
}

func TestNextBatchSDKWorker(t *testing.T) {
	binary := os.Getenv("OPENLINKER_TEST_BATCH_WORKER")
	if binary == "" {
		t.Skip("requires OPENLINKER_TEST_BATCH_WORKER")
	}
	require.True(t, filepath.IsAbs(binary))
	info, err := buildinfo.ReadFile(binary)
	require.NoError(t, err)
	sdk := ""
	for _, dep := range info.Deps {
		require.NotContains(t, dep.Path, "openlinker-agent-node")
		require.NotContains(t, dep.Path, "openlinker-plugin")
		if dep.Path == "github.com/OpenLinker-ai/openlinker-go" {
			require.Nil(t, dep.Replace)
			sdk = dep.Version
			if os.Getenv("GOWORK") == "off" {
				require.NotEqual(t, "(devel)", sdk)
				require.NotEmpty(t, dep.Sum)
			} else {
				require.Equal(t, "(devel)", sdk)
			}
		}
	}
	require.NotEmpty(t, sdk)
	for _, mode := range []string{"ws", "pull"} {
		for _, limit := range []int{1, 2} {
			t.Run(fmt.Sprintf("%s_%d", mode, limit), func(t *testing.T) {
				platform := httptest.NewUnstartedServer(nil)
				t.Setenv("API_URL", "http://"+platform.Listener.Addr().String())
				t.Setenv("RUN_TIMEOUT_SECONDS", "60")
				f := configuredBatchCore(t, true)
				f.enable()
				for _, b := range []batchBody{f.plan, f.machine} {
					b["min_parallel"], b["max_parallel"] = limit, limit
				}
				var delegates, waits, reads atomic.Int64
				var sockets sync.WaitGroup
				t.Cleanup(sockets.Wait)
				platform.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == batchMachinePath+"ws" {
						sockets.Add(1)
						defer sockets.Done()
					}
					if strings.HasSuffix(r.URL.Path, "/delegation-batches") {
						raw, e := io.ReadAll(io.LimitReader(r.Body, 1<<20))
						_ = r.Body.Close()
						var message struct {
							Action  string          `json:"action"`
							Request json.RawMessage `json:"request"`
						}
						if e != nil || json.Unmarshal(raw, &message) != nil {
							t.Error("cannot decode SDK batch action")
							w.WriteHeader(400)
							return
						}
						switch message.Action {
						case "delegate_batch":
							delegates.Add(1)
							approved, _ := json.Marshal(f.machine)
							if !assertBatchRequestEqual(approved, message.Request) {
								t.Error("SDK changed the approved batch")
								w.WriteHeader(400)
								return
							}
						case "wait_delegated_batch":
							waits.Add(1)
						case "get_delegated_batch":
							reads.Add(1)
						default:
							t.Error("unexpected SDK action")
							w.WriteHeader(400)
							return
						}
						r.Body = io.NopCloser(bytes.NewReader(raw))
					}
					f.echo.ServeHTTP(w, r)
				})
				platform.Start()
				t.Cleanup(platform.Close)
				var workers []batchHostExit
				for _, w := range f.children {
					workers = append(workers, w.startBatchSDK(binary, platform.URL, mode, "child"))
				}
				workers = append(workers, f.parent.startBatchSDK(binary, platform.URL, mode, "parent"))
				require.Eventually(t, func() bool {
					return f.number("SELECT count(*) FROM runtime_sessions WHERE status='active' AND features @> ARRAY['delegation_batch.v1','delegation_join_pending.v1']") == 3
				}, 15*time.Second, 50*time.Millisecond)
				receipt := f.post("authorized-runs", f.launchBody(f.approve()), 202)
				require.Eventually(t, func() bool {
					return f.number("SELECT count(*) FROM runs WHERE id=$1 AND status<>'running'", receipt["run_id"]) == 1
				}, 30*time.Second, 50*time.Millisecond)
				require.Equal(t, 3, f.number("SELECT count(*) FROM runs WHERE status='success'"))
				require.Equal(t, 2, f.number("SELECT count(*) FROM run_delegations WHERE parent_run_id=$1", receipt["run_id"]))
				require.Equal(t, 3, f.number("SELECT count(*) FROM run_attempts WHERE accepted_at IS NOT NULL AND result_id IS NOT NULL AND outcome='success'"))
				require.Equal(t, 2, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE kind='slot' AND consumed_units=1 AND returned_units=0 AND NOT active AND released_at IS NOT NULL"))
				require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_batches WHERE state='succeeded' AND parent_run_id=$1", receipt["run_id"]))
				require.Equal(t, 2, f.number("SELECT count(*) FROM runtime_delegation_events WHERE state='running' AND seq IN (SELECT min(seq) FROM runtime_delegation_events WHERE state='running' GROUP BY slot)"))
				if limit == 1 {
					require.Positive(t, waits.Load())
					require.GreaterOrEqual(t, delegates.Load(), int64(2))
					require.Equal(t, 1, f.number("SELECT count(*) FROM runtime_delegation_slots a JOIN runtime_delegation_slots b USING(batch_ref) WHERE a.ordinal=1 AND b.ordinal=2 AND a.finished_at<=b.started_at"))
				}
				for _, w := range workers {
					w.signal()
				}
				for _, w := range workers {
					w.wait()
				}
				t.Logf("sdk=%s mode=%s parallel=%d initial=1 wire_delegate=%d wait=%d read=%d workers=3 children=2 accepted_results=3", sdk, mode, limit, delegates.Load(), waits.Load(), reads.Load())
			})
		}
	}
}

func assertBatchRequestEqual(a, b []byte) bool {
	var first, second batchBody
	if json.Unmarshal(a, &first) != nil || json.Unmarshal(b, &second) != nil {
		return false
	}
	x, _ := json.Marshal(first)
	y, _ := json.Marshal(second)
	return bytes.Equal(x, y)
}
