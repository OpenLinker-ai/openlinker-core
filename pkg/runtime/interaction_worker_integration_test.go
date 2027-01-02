package runtime_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/credential"
	"github.com/OpenLinker-ai/openlinker-core/pkg/interaction"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestInteractionRealWorker(t *testing.T) {
	binary := os.Getenv("OPENLINKER_TEST_INTERACTION_WORKER")
	if binary == "" {
		t.Skip("set OPENLINKER_TEST_INTERACTION_WORKER to the compiled Go SDK testdata/interaction-worker")
	}
	for _, scenario := range []string{"pull", "ws", "ws_reconnect"} {
		t.Run(scenario, func(t *testing.T) {
			mode := strings.TrimSuffix(scenario, "_reconnect")
			reconnect := scenario == "ws_reconnect"
			f := newInteractionFixture(t)
			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
			defer cancel()
			token, prefix, err := credential.GenerateAgentToken()
			require.NoError(t, err)
			nodeID := uuid.New()
			_, err = f.pool.Exec(ctx, `INSERT INTO agent_tokens(id,agent_id,creator_user_id,name,prefix,token_hash,scopes,status,redeemed_at)
VALUES ($1,$2,$3,'worker-p3',$4,$5,ARRAY['agent:pull','agent:call'],'active_runtime',clock_timestamp())`, uuid.New(), f.agent, f.owner, prefix, credential.FastTokenHash(token))
			require.NoError(t, err)
			var submits, acks, answers, ws, pulls atomic.Int32
			var failWait atomic.Bool
			var activeSocket atomic.Pointer[net.Conn]
			resume := make(chan struct{})
			var sockets sync.WaitGroup
			defer sockets.Wait()
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/.well-known/openlinker.json" {
					_ = json.NewEncoder(w).Encode(map[string]any{"base_urls": map[string]any{"runtime": "http://" + r.Host}, "runtime": map[string]any{"enabled": true, "mtls_required": false, "transports": []string{"websocket", "long_poll"}, "default_transport": "auto"}})
					return
				}
				if r.URL.Path == "/api/v1/agent-runtime/ws" {
					sockets.Add(1)
					defer sockets.Done()
					if ws.Add(1) > 1 && reconnect {
						select {
						case <-resume:
						case <-ctx.Done():
							return
						case <-r.Context().Done():
							return
						}
					}
				}
				if r.URL.Path == "/api/v1/agent-runtime/runs/claim" {
					pulls.Add(1)
				}
				if strings.HasSuffix(r.URL.Path, "/interactions") {
					raw, _ := io.ReadAll(r.Body)
					r.Body = io.NopCloser(bytes.NewReader(raw))
					var m interaction.Message
					if err := json.Unmarshal(raw, &m); err != nil {
						t.Error(err)
						return
					}
					rec := httptest.NewRecorder()
					replacing := reconnect && m.Action == "wait" && failWait.CompareAndSwap(false, true)
					if replacing {
						defer close(resume)
						previous := activeSocket.Load()
						if previous == nil {
							t.Error("missing websocket")
							return
						}
						_ = (*previous).Close()
						wait, finish := context.WithTimeout(ctx, 2*time.Second)
						defer finish()
						for wait.Err() == nil {
							var disconnected bool
							if f.pool.QueryRow(wait, `SELECT status='offline' FROM runtime_sessions WHERE node_id=$1`, nodeID).Scan(&disconnected) == nil && disconnected {
								break
							}
							time.Sleep(10 * time.Millisecond)
						}
					}
					f.echo.ServeHTTP(rec, r)
					if replacing && rec.Code != 401 && rec.Code != 409 && (rec.Code < 400 || r.Context().Err() == nil) {
						t.Errorf("stale attachment returned HTTP %d", rec.Code)
					}
					if rec.Code != 200 && !replacing {
						t.Errorf("unexpected SDK interaction HTTP %s %d", m.Action, rec.Code)
					}
					if (m.Action == "submit" && submits.Add(1) == 1) || (m.Action == "ack" && acks.Add(1) == 1) {
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(503)
						_ = json.NewEncoder(w).Encode(runtime.NewRuntimeTransportError(runtime.RuntimeErrorServiceUnavailable, "test interruption").Envelope())
						return
					}
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(rec.Code)
					_, _ = w.Write(rec.Body.Bytes())
					return
				}
				f.echo.ServeHTTP(w, r)
			}))
			server.Config.ConnState = func(c net.Conn, state http.ConnState) {
				if state == http.StateHijacked {
					activeSocket.Store(&c)
				}
			}
			server.Start()
			defer server.Close()
			ready := make(chan bool, 1)
			completed := make(chan error, 1)
			process := exec.CommandContext(ctx, binary)
			process.Stderr = os.Stderr
			stdin, err := process.StdinPipe()
			require.NoError(t, err)
			stdout, err := process.StdoutPipe()
			require.NoError(t, err)
			require.NoError(t, process.Start())
			defer func() {
				_ = stdin.Close()
				if err := process.Wait(); err != nil {
					t.Errorf("worker exit: %v", err)
				}
			}()
			go func() {
				scanner := bufio.NewScanner(stdout)
				for scanner.Scan() {
					switch scanner.Text() {
					case "ready":
						select {
						case ready <- true:
						default:
						}
					case "started":
						answers.Add(1)
					case "delivered":
						completed <- nil
					default:
						completed <- errors.New(scanner.Text())
					}
				}
			}()
			require.NoError(t, json.NewEncoder(stdin).Encode(map[string]string{"Platform": server.URL, "Mode": mode,
				"Dir": t.TempDir(), "Agent": f.agent.String(), "Token": token, "Node": nodeID.String()}))
			select {
			case <-ready:
			case err := <-completed:
				t.Fatal(err)
			case <-time.After(8 * time.Second):
				t.Fatal("worker startup timed out")
			}
			f.enable(true, "fixed", "fixed", "owner")
			body := map[string]any{"agent_id": f.agent.String(), "input": map[string]any{"prompt": "ask preference"}}
			rec := f.do(presenceCall{method: "POST", path: "/api/v1/runs", token: presenceJWT(t, f.caller), body: body, headers: map[string]string{"Idempotency-Key": uuid.NewString()}})
			require.Contains(t, []int{200, 201, 202}, rec.Code, rec.Body.String())
			run := decodePresenceObject(t, rec.Body.Bytes())
			f.wake.WakeDispatch(f.agent)
			var items []any
			require.Eventually(t, func() bool {
				select {
				case err := <-completed:
					completed <- err
					return true
				default:
				}
				n := 0
				_ = f.pool.QueryRow(ctx, `SELECT count(*) FROM interaction_requests WHERE status='pending'`).Scan(&n)
				return n == 1 && submits.Load() >= 2 && (!reconnect || failWait.Load() && ws.Load() >= 2)
			}, 15*time.Second, 25*time.Millisecond)
			items = f.pending(f.caller)
			if len(items) != 1 {
				select {
				case err := <-completed:
					t.Fatalf("handler returned early: %v", err)
				default:
					t.Fatal("pending interaction missing")
				}
			}
			item := items[0].(map[string]any)
			require.Equal(t, run["run_id"], item["run_id"])
			require.Equal(t, nodeID.String(), item["node_id"])
			f.web(f.caller, "POST", "/api/v1/interactions/"+item["id"].(string)+"/answer", map[string]any{"decision": "answer", "answer": "private e2e reply", "args_binding": item["args_binding"], "policy_version": 1}, 200)
			select {
			case err := <-completed:
				require.NoError(t, err)
			case <-time.After(8 * time.Second):
				t.Fatal("handler did not obtain answer")
			}
			require.Eventually(t, func() bool {
				var status string
				return f.pool.QueryRow(ctx, `SELECT r.status FROM runs r JOIN interaction_requests i ON i.run_id=r.id WHERE i.status='delivered' AND i.id=$1`, item["id"]).Scan(&status) == nil && status == "success"
			}, 5*time.Second, 25*time.Millisecond)
			require.EqualValues(t, 1, answers.Load())
			require.EqualValues(t, 2, acks.Load())
			require.EqualValues(t, 2, submits.Load())
			ref := item["id"].(string)
			receipt := f.web(f.caller, "GET", "/api/v1/interactions/"+ref+"/receipt", nil, 200)
			aprVerifyReceipt(t, receipt, ref, "question", "responded", "delivered", "not_applicable")
			f.web(f.owner, "GET", "/api/v1/interactions/"+ref+"/receipt", nil, 404)
			if mode == "pull" {
				require.Zero(t, ws.Load())
				require.Positive(t, pulls.Load())
			} else {
				require.Positive(t, ws.Load())
				require.Zero(t, pulls.Load())
				if reconnect {
					require.GreaterOrEqual(t, ws.Load(), int32(2))
				}
			}
			var n int
			var data string
			require.NoError(t, f.pool.QueryRow(ctx, `SELECT count(*) FILTER(WHERE event_type='run.interaction.waiting'), jsonb_agg(payload)::text FROM run_events WHERE run_id=$1`, item["run_id"]).Scan(&n, &data))
			require.Equal(t, 1, n)
			require.NotContains(t, data, "private e2e")
		})
	}
}
