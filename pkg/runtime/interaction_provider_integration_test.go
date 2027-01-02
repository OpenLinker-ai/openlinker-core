package runtime_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/credential"
	"github.com/OpenLinker-ai/openlinker-core/pkg/mcpbinding"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestInteractionProviderThroughCore(t *testing.T) {
	for _, host := range []string{"NODE", "PLUGIN"} {
		bin := os.Getenv("OPENLINKER_TEST_INTERACTION_" + host)
		for _, provider := range []string{"codex", "claude"} {
			mode := "pull"
			if (host == "NODE") == (provider == "codex") {
				mode = "ws"
			}
			t.Run(host+"-"+provider+"-"+mode, func(t *testing.T) {
				if bin == "" || os.Getenv("OPENLINKER_TEST_NATIVE_"+strings.ToUpper(provider)+"_BIN") == "" {
					t.Skip("set OPENLINKER_TEST_INTERACTION_NODE or OPENLINKER_TEST_INTERACTION_PLUGIN to a host test binary and provide the installed local CLI")
				}
				f := newInteractionFixture(t)
				f.cfg.RunTimeoutSeconds = 60
				ctx, cancel := context.WithTimeout(context.Background(), 65*time.Second)
				defer cancel()
				token, prefix, err := credential.GenerateAgentToken()
				require.NoError(t, err)
				node := uuid.New()
				_, err = f.pool.Exec(ctx, `INSERT INTO agent_tokens(id,agent_id,creator_user_id,name,prefix,token_hash,scopes,status,redeemed_at)
VALUES ($1,$2,$3,'provider-p3',$4,$5,ARRAY['agent:pull','agent:call'],'active_runtime',clock_timestamp())`, uuid.New(), f.agent, f.owner, prefix, credential.FastTokenHash(token))
				require.NoError(t, err)
				var hits atomic.Int32
				endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					hits.Add(1)
					body, err := io.ReadAll(io.LimitReader(r.Body, 32768))
					if err != nil || !bytes.Contains(body, []byte("PRIVATE-ARGUMENTS")) || r.Header.Get("Authorization") != "Bearer synthetic-bound-credential" {
						t.Error("MCP target did not receive the approved operation")
						w.WriteHeader(403)
						return
					}
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"jsonrpc":"2.0","result":{"structuredContent":{"text":"TOOL-SUCCEEDED"}}}`))
				}))
				defer endpoint.Close()
				target := insertAgent(t, f.pool, f.owner, endpoint.URL, 0, "approved")
				_, err = f.pool.Exec(ctx, `UPDATE agents SET connection_mode='mcp_server',mcp_tool_name='lookup',visibility='private',endpoint_auth_header='Bearer synthetic-bound-credential' WHERE id=$1`, target)
				require.NoError(t, err)
				mcpbinding.NewHandler(f.pool, f.cfg.EffectiveRuntimeMasterSecret()).Register(f.echo.Group("/api/v1"), auth.JWTMiddlewareWithUserStatus(presenceJWTSecret, auth.NewDBUserStatusChecker(f.pool)))
				base := "/api/v1/creator/agents/" + f.agent.String() + "/mcp-bindings/"
				preview := f.web(f.owner, "GET", base+"candidates/"+target.String(), nil, 200)
				tool := f.web(f.owner, "PUT", base+target.String(), map[string]any{"acknowledge_tool_access": true, "expected_binding_id": "", "expected_tool_digest": preview["digest"]}, 200)
				var sockets sync.WaitGroup
				defer sockets.Wait()
				transfer := &hostTransfer{mode: mode, t: t}
				server := transfer.server(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/.well-known/openlinker.json" {
						_ = json.NewEncoder(w).Encode(map[string]any{"base_urls": map[string]any{"runtime": "http://" + r.Host}, "runtime": map[string]any{"enabled": true, "mtls_required": false, "transports": []string{"websocket", "long_poll"}, "default_transport": "auto"}})
						return
					}
					if r.URL.Path == "/api/v1/agent-runtime/ws" {
						sockets.Add(1)
						defer sockets.Done()
					}
					f.echo.ServeHTTP(w, r)
				}))
				defer server.Close()
				process := exec.CommandContext(ctx, bin, "-test.run=^TestInteractionProductionHost$", "-test.v", "-test.timeout=60s")
				for _, key := range []string{"PATH", "TMPDIR", "HOME", "OPENLINKER_TEST_NATIVE_CODEX_BIN", "OPENLINKER_TEST_NATIVE_CLAUDE_BIN"} {
					process.Env = append(process.Env, key+"="+os.Getenv(key))
				}
				process.Env = append(process.Env, "OPENLINKER_TEST_INTERACTION_HOST=1")
				var output bytes.Buffer
				process.Stdout = &output
				process.Stderr = &output
				stdin, err := process.StdinPipe()
				require.NoError(t, err)
				require.NoError(t, process.Start())
				done := make(chan struct{})
				var exit error
				go func() { exit = process.Wait(); close(done) }()
				defer func() {
					_ = stdin.Close()
					<-done
					if exit != nil || t.Failed() {
						t.Errorf("host exited with %v, output %s", exit, strings.ReplaceAll(output.String(), token, "[redacted]"))
					}
				}()
				require.NoError(t, json.NewEncoder(stdin).Encode(map[string]any{"Agent": f.agent, "Node": node, "Token": token, "Platform": server.URL, "Mode": mode, "Provider": provider, "Tool": tool}))
				until := func(step string, check func() bool) {
					t.Helper()
					timer := time.NewTimer(20 * time.Second)
					defer timer.Stop()
					ticker := time.NewTicker(50 * time.Millisecond)
					defer ticker.Stop()
					for {
						if check() {
							return
						}
						select {
						case <-ctx.Done():
							t.Fatal(ctx.Err())
						case <-done:
							t.Fatal("host exited during " + step)
						case <-timer.C:
							t.Fatal("timed out during " + step)
						case <-ticker.C:
						}
					}
				}
				until("worker enrollment", func() bool {
					var ok bool
					return f.pool.QueryRow(ctx, `SELECT status='active' AND features @> ARRAY['interaction.v1','interaction.question.v1','interaction.bound_mcp.v1']::text[] FROM runtime_sessions WHERE node_id=$1`, node).Scan(&ok) == nil && ok
				})
				f.enable(true, "ask", "fixed", "owner")
				rec := f.do(presenceCall{method: "POST", path: "/api/v1/runs", token: presenceJWT(t, f.caller), body: map[string]any{"agent_id": f.agent, "input": map[string]any{"prompt": "exercise controlled interactions"}}, headers: map[string]string{"Idempotency-Key": uuid.NewString()}})
				require.Contains(t, []int{200, 201, 202}, rec.Code, rec.Body.String())
				run := decodePresenceObject(t, rec.Body.Bytes())["run_id"].(string)
				f.wake.WakeDispatch(f.agent)
				for _, decision := range []string{"answer", "approve", "deny"} {
					actor, other := f.owner, f.caller
					if decision == "answer" {
						actor, other = f.caller, f.owner
					}
					until(decision, func() bool {
						var status string
						var pending bool
						require.NoError(t, f.pool.QueryRow(ctx, `SELECT status,EXISTS(SELECT FROM interaction_requests WHERE run_id=$1 AND status='pending') FROM runs WHERE id=$1`, run).Scan(&status, &pending))
						require.Equal(t, "running", status, "run stopped before %s", decision)
						return pending
					})
					require.Empty(t, f.pending(other))
					items := f.pending(actor)
					require.Len(t, items, 1)
					item := items[0].(map[string]any)
					require.Equal(t, run, item["run_id"])
					require.Equal(t, node.String(), item["node_id"])
					body := map[string]any{"decision": decision, "args_binding": item["args_binding"], "policy_version": 1}
					if decision == "answer" {
						require.Equal(t, "PRIVATE-QUESTION", item["prompt"])
						if mode == "ws" {
							transfer.interrupt()
							until("reattached during pending question", transfer.connected)
						}
						body["answer"] = "PRIVATE-REPLY"
					} else {
						require.Equal(t, "owner_credentials", item["environment"])
						require.Equal(t, f.owner.String(), item["credential_owner"])
						require.Equal(t, target.String(), item["target_agent_id"])
						require.Equal(t, map[string]any{"text": "PRIVATE-ARGUMENTS"}, item["arguments"])
					}
					if decision == "deny" {
						require.EqualValues(t, 1, hits.Load())
					} else {
						require.Zero(t, hits.Load())
					}
					f.web(actor, "POST", "/api/v1/interactions/"+item["id"].(string)+"/answer", body, 200)
				}
				until("confirmed result", func() bool {
					var status string
					require.NoError(t, f.pool.QueryRow(ctx, "SELECT status FROM runs WHERE id=$1", run).Scan(&status))
					if status == "running" {
						return false
					}
					require.Equal(t, "success", status)
					return true
				})
				var started, delivered, markers int
				var contents string
				require.NoError(t, f.pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE status='started'),count(*) FILTER (WHERE status='delivered') FROM interaction_requests WHERE run_id=$1`, run).Scan(&started, &delivered))
				require.Equal(t, 1, started)
				require.Equal(t, 2, delivered)
				require.EqualValues(t, 1, hits.Load())
				require.NoError(t, f.pool.QueryRow(ctx, `SELECT count(*) FILTER(WHERE event_type='run.interaction.waiting'),jsonb_agg(payload)::text FROM run_events WHERE run_id=$1`, run).Scan(&markers, &contents))
				require.Equal(t, 3, markers)
				require.NotContains(t, contents, "PRIVATE-")
				require.NotContains(t, contents, "synthetic-bound-credential")
				require.True(t, transfer.connected())
				var original, legacy bool
				require.NoError(t, f.pool.QueryRow(ctx, `SELECT count(*)=1 AND bool_and(a.node_id=$2 AND a.outcome='success'),bool_and(NOT s.features && ARRAY['fresh_session.v1','readonly_input.v1','delegation_batch.v1','delegation_join_pending.v1']::text[]) FROM run_attempts a JOIN runtime_sessions s USING(runtime_session_id) WHERE a.run_id=$1`, run, node).Scan(&original, &legacy))
				require.True(t, original)
				require.True(t, legacy)
				remove := f.do(presenceCall{method: "DELETE", path: base + target.String(), token: presenceJWT(t, f.owner), body: map[string]any{"expected_binding_id": tool["binding_id"]}})
				require.Equal(t, 204, remove.Code)
				f.web(f.owner, "PUT", base+target.String(), map[string]any{"acknowledge_tool_access": true, "expected_binding_id": tool["binding_id"], "expected_tool_digest": preview["digest"]}, 409)
				after := f.do(presenceCall{method: "POST", path: "/api/v1/runs", token: presenceJWT(t, f.caller), body: map[string]any{"agent_id": f.agent, "input": map[string]any{"prompt": "confirm after unbind"}}, headers: map[string]string{"Idempotency-Key": uuid.NewString()}})
				require.Contains(t, []int{200, 201, 202}, after.Code)
				second := decodePresenceObject(t, after.Body.Bytes())["run_id"].(string)
				require.NotEqual(t, run, second)
				f.wake.WakeDispatch(f.agent)
				until("same host completing after unbind", func() bool {
					var ok bool
					require.NoError(t, f.pool.QueryRow(ctx, `SELECT count(*)=1 FROM run_attempts WHERE run_id=$1 AND node_id=$2 AND outcome='success'`, second, node).Scan(&ok))
					return ok
				})
				var beforeTools, afterTools, interactions int
				require.NoError(t, f.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM run_mcp_binding_snapshots WHERE run_id=$1 AND target_agent_id=$2),(SELECT count(*) FROM run_mcp_binding_snapshots WHERE run_id=$3),(SELECT count(*) FROM interaction_requests WHERE run_id=$3)`, run, target, second).Scan(&beforeTools, &afterTools, &interactions))
				require.Equal(t, 1, beforeTools)
				require.Zero(t, afterTools)
				require.Zero(t, interactions)
				require.EqualValues(t, 1, hits.Load())
				transfer.record(bin, host, "interaction", sessionJSON{"provider": provider, "legacy": legacy, "effects": hits.Load(), "prompts": markers, "denied": 1, "post_revoke_tools": afterTools, "revoked": true})
			})
		}
	}
}
