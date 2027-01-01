package runtime_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/coreapi"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
)

const batchProcessEnv = "OPENLINKER_TEST_BATCH_REPLICA"

type batchReplica struct {
	id      uuid.UUID
	api     *echo.Echo
	command *exec.Cmd
	killed  bool
	exited  chan struct{}
	exit    error
	paused  chan struct{}
}

func serveBatchReplica(t *testing.T, id uuid.UUID, stage string) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	settings, err := pgxpool.ParseConfig(os.Getenv("BATCH_TEST_DATABASE_URL"))
	require.NoError(t, err)
	settings.ConnConfig.RuntimeParams["application_name"] = "batch-replica-" + id.String()
	settings.MaxConns = 4
	pool, err := pgxpool.NewWithConfig(ctx, settings)
	require.NoError(t, err)
	defer pool.Close()
	cfg, err := config.Load()
	require.NoError(t, err)
	cfg.FrontendURL = "https://platform.example.test"
	require.NoError(t, pool.QueryRow(ctx, "SELECT deployment::text FROM work_mode WHERE singleton AND ready AND verified").Scan(&cfg.WorkDeploymentID))
	e := echo.New()
	e.HTTPErrorHandler = func(err error, c echo.Context) { _ = httpx.SendError(c, err) }
	workers, stop := context.WithCancel(ctx)
	stop()
	coreapi.Register(workers, e, pool, cfg, coreapi.Options{CoreInstanceID: id})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if (stage == "reserved" || stage == "committed") && strings.HasSuffix(r.URL.Path, "/delegation-batches") {
			rec := httptest.NewRecorder()
			e.ServeHTTP(rec, r)
			if rec.Code == 200 {
				fmt.Fprintln(os.Stdout, "batch-paused-"+id.String())
				select {
				case <-ctx.Done():
				case <-r.Context().Done():
				}
				return
			}
			w.WriteHeader(rec.Code)
			return
		}
		e.ServeHTTP(w, r)
	}))
	fmt.Fprintf(os.Stdout, "batch-ready-%s %s\n", id, server.URL)
	_, _ = io.Copy(io.Discard, os.Stdin)
	cancel()
	server.Close()
}

func startBatchReplica(t *testing.T, stage string) *batchReplica {
	t.Helper()
	program, err := os.Executable()
	require.NoError(t, err)
	id := uuid.New()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, program, "-test.run=^TestNextBatchInterruptedCreation$", "-test.timeout=5m")
	cmd.Env = append(os.Environ(), batchProcessEnv+"="+id.String()+":"+stage, "GOMAXPROCS=1")
	in, err := cmd.StdinPipe()
	require.NoError(t, err)
	out, err := cmd.StdoutPipe()
	require.NoError(t, err)
	child := &batchReplica{id: id, command: cmd, exited: make(chan struct{}), paused: make(chan struct{}, 1)}
	ready := make(chan string, 1)
	require.NoError(t, cmd.Start())
	go func() {
		scanner := bufio.NewScanner(out)
		for scanner.Scan() {
			line := scanner.Text()
			if address, ok := strings.CutPrefix(line, "batch-ready-"+id.String()+" "); ok {
				ready <- address
			}
			if line == "batch-paused-"+id.String() {
				child.paused <- struct{}{}
			}
		}
		child.exit = cmd.Wait()
		close(child.exited)
	}()
	t.Cleanup(func() {
		_ = in.Close()
		select {
		case <-child.exited:
			if !child.killed {
				require.NoError(t, child.exit)
			}
		case <-time.After(5 * time.Second):
			_ = cmd.Process.Kill()
			<-child.exited
			t.Error("replica did not stop")
		}
	})
	select {
	case address := <-ready:
		endpoint, err := url.Parse(address)
		require.NoError(t, err)
		require.Equal(t, "http", endpoint.Scheme)
		require.Contains(t, []string{"127.0.0.1", "::1"}, endpoint.Hostname())
		proxy := httputil.NewSingleHostReverseProxy(endpoint)
		proxy.Transport = &http.Transport{DisableKeepAlives: true}
		proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) { w.WriteHeader(http.StatusBadGateway) }
		child.api = echo.New()
		child.api.Any("/*", echo.WrapHandler(proxy))
	case <-child.exited:
		t.Fatalf("replica exited before serving: %v", child.exit)
	case <-time.After(15 * time.Second):
		t.Fatal("replica did not start")
	}
	return child
}

func (p *batchReplica) peer(f *batchFixture, same bool) *batchFixture {
	f.t.Helper()
	remote := *f
	harness := *f.presenceHarness
	harness.echo = p.api
	remote.presenceHarness = &harness
	g := batchPeer(&remote, same)
	require.Equal(g.t, 1, g.number("SELECT count(*) FROM runtime_sessions WHERE runtime_session_id=$1 AND attached_core_instance_id=$2 AND status='active'", g.parent.session, p.id))
	return g
}

func (p *batchReplica) kill(t *testing.T) {
	t.Helper()
	require.NoError(t, p.command.Process.Kill())
	p.killed = true
	select {
	case <-p.exited:
		var exit *exec.ExitError
		require.ErrorAs(t, p.exit, &exit)
		require.False(t, exit.ProcessState.Success())
	case <-time.After(8 * time.Second):
		t.Fatal("interrupted replica still alive")
	}
}

func (p *batchReplica) drain(f *batchFixture) {
	f.t.Helper()
	require.Eventually(f.t, func() bool {
		return f.number("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name=$1", "batch-replica-"+p.id.String()) == 0
	}, 5*time.Second, 10*time.Millisecond)
}
