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
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/credential"
)

func TestArtifactNextProductionNode(t *testing.T) {
	bin := os.Getenv("OPENLINKER_TEST_NEXT_NODE")
	if bin == "" {
		t.Skip("requires the production Node integration test binary in OPENLINKER_TEST_NEXT_NODE")
	}
	require.True(t, filepath.IsAbs(bin))
	for _, mode := range []string{"pull", "ws"} {
		for _, source := range []string{"final_only", "stream_only", "both", ""} {
			t.Run(mode+"-"+source, func(t *testing.T) {
				artifactNodeNext(t, bin, mode, source)
			})
		}
	}
}

func artifactNodeNext(t *testing.T, bin, mode, source string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	var sockets sync.WaitGroup
	defer sockets.Wait()
	platform := httptest.NewUnstartedServer(nil)
	defer platform.Close()
	f := workSessionCoreWeb(t, func(cfg *config.Config) {
		cfg.APIURL = "http://" + platform.Listener.Addr().String()
		cfg.RunTimeoutSeconds = 90
	}, true)
	platform.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/agent-runtime/ws" {
			sockets.Add(1)
			defer sockets.Done()
		}
		f.echo.ServeHTTP(w, r)
	})
	platform.Start()
	token, prefix, err := credential.GenerateAgentToken()
	require.NoError(t, err)
	node := uuid.New()
	_, err = f.pool.Exec(ctx, `INSERT INTO agent_tokens(id,agent_id,creator_user_id,name,prefix,token_hash,scopes,status,redeemed_at)
		VALUES ($1,$2,$3,'artifact-host',$4,$5,ARRAY['agent:pull','agent:call'],'active_runtime',clock_timestamp())`,
		uuid.New(), f.agent.id, f.owner, prefix, credential.FastTokenHash(token))
	require.NoError(t, err)
	var calls atomic.Int32
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/run" {
			http.NotFound(w, r)
			return
		}
		request, err := io.ReadAll(io.LimitReader(r.Body, 1024*1024))
		if err != nil || bytes.Contains(request, []byte(token)) || strings.Contains(r.Header.Get("Authorization"), token) {
			t.Error("failed provider request isolation")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		calls.Add(1)
		out := sessionJSON{"message": "ordinary response"}
		packet := sessionJSON{"output": out}
		if source != "stream_only" {
			values := []any{artifactTextNext("approved", sessionJSON{"text": artifactBodyNext})}
			if source == "both" {
				values = append(values, artifactTextNext("disputed", "different"))
			}
			out["artifacts"] = values
		}
		if source == "both" || source == "stream_only" {
			delta := func(key, body string) sessionJSON {
				x := artifactTextNext(key, body)
				x["append"], x["last_chunk"] = false, true
				return sessionJSON{"event_type": "run.artifact.delta", "payload": x}
			}
			events := []any{delta("approved", artifactBodyNext)}
			if source == "both" {
				events = append(events, delta("disputed", "unverified"))
			}
			packet["events"] = events
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(packet); err != nil {
			t.Error("provider response interrupted")
		}
	}))
	defer provider.Close()
	dir := t.TempDir()
	process := exec.CommandContext(ctx, bin, "-test.run=^TestNextProductionHost$", "-test.v", "-test.timeout=150s")
	process.Dir = dir
	process.Env = []string{"PATH=" + os.Getenv("PATH"), "TMPDIR=" + dir, "HOME=" + dir, "OPENLINKER_TEST_NEXT_HOST=1"}
	in, err := process.StdinPipe()
	require.NoError(t, err)
	require.NoError(t, process.Start())
	done := make(chan struct{})
	var exit error
	go func() {
		exit = process.Wait()
		close(done)
	}()
	defer func() {
		_ = in.Close()
		select {
		case <-done:
		case <-time.After(12 * time.Second):
			cancel()
			<-done
		}
		require.NoError(t, exit)
	}()
	require.NoError(t, json.NewEncoder(in).Encode(sessionJSON{
		"Agent": f.agent.id, "Node": node, "Token": token, "Platform": platform.URL, "Mode": mode,
		"Role": "artifact", "ProviderURL": provider.URL, "Source": source,
	}))
	wait := func(label string, valid func() bool) {
		t.Helper()
		deadline := time.NewTimer(40 * time.Second)
		defer deadline.Stop()
		ticks := time.NewTicker(50 * time.Millisecond)
		defer ticks.Stop()
		for !valid() {
			select {
			case <-done:
				t.Fatal("production host stopped during " + label)
			case <-deadline.C:
				t.Fatal("timed out during " + label)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-ticks.C:
			}
		}
	}
	wait("registration", func() bool {
		return f.count("SELECT count(*) FROM runtime_sessions WHERE node_id=$1 AND agent_id=$2 AND status='active'", node, f.agent.id) == 1
	})
	var negotiated []string
	require.NoError(t, f.pool.QueryRow(ctx, `SELECT ARRAY(SELECT unnest(features) INTERSECT
		SELECT unnest(ARRAY['artifact_text.final_only.v1','artifact_text.stream_only.v1','artifact_text.both.v1']))
		FROM runtime_sessions WHERE node_id=$1 AND status='active'`, node).Scan(&negotiated))
	if source == "" {
		require.Empty(t, negotiated)
	} else {
		require.Equal(t, []string{"artifact_text." + source + ".v1"}, negotiated)
	}
	f.create()
	sent := f.act(f.owner, "send", f.path()+"/messages", f.target(), "", sessionJSON{"text": "artifact host", "reference": nil})
	turn := sent["turn_id"].(string)
	var run uuid.UUID
	require.NoError(t, f.pool.QueryRow(ctx, "SELECT run_id FROM work_session_turns WHERE id=$1", turn).Scan(&run))
	wait("terminal", func() bool {
		var status string
		require.NoError(t, f.pool.QueryRow(ctx, "SELECT status FROM runs WHERE id=$1", run).Scan(&status))
		if status == "running" {
			return false
		}
		require.Equal(t, "success", status)
		return true
	})
	require.Equal(t, int32(1), calls.Load())
	require.Equal(t, 1, f.count(`SELECT count(*) FROM runs r JOIN run_attempts a ON a.id=r.latest_attempt_id AND a.result_id=r.result_id
		WHERE r.id=$1 AND a.node_id=$2 AND a.outcome='success' AND a.final_client_event_seq=a.last_client_event_seq`, run, node))
	member := f.add(f.observer, "observer")
	if source == "" {
		require.Empty(t, artifactLinksNext(t, f, f.observer, turn))
		require.Equal(t, 1, f.count("SELECT count(*) FROM run_artifacts WHERE run_id=$1 AND source_artifact_id='approved'", run))
		return
	}
	wait("publication", func() bool {
		return f.count("SELECT count(*) FROM runtime_artifact_sources WHERE run_id=$1 AND state='ok' AND source_artifact_id='approved'", run) == 1
	})
	if source == "both" {
		require.Equal(t, 1, f.count("SELECT count(*) FROM runtime_artifact_sources WHERE run_id=$1 AND state='conflict' AND source_artifact_id='disputed'", run))
	}
	owner, observer := artifactLinksNext(t, f, f.owner, turn), artifactLinksNext(t, f, f.observer, turn)
	require.Len(t, owner, 1)
	require.Len(t, observer, 1)
	const name = "approved.txt"
	require.NotEqual(t, owner[name], observer[name])
	artifactCheckBytesNext(t, f, f.owner, owner[name], name, artifactBodyNext)
	artifactCheckBytesNext(t, f, f.observer, observer[name], name, artifactBodyNext)
	artifactCheckClosedNext(t, f, f.observer, owner[name], owner[name]+"/preview")
	f.act(f.owner, "remove", f.path()+"/members/"+member+"/remove", sessionJSON{"session_id": f.session, "member_id": member}, "G3", sessionJSON{})
	artifactCheckClosedNext(t, f, f.observer, observer[name], observer[name]+"/preview")
}
