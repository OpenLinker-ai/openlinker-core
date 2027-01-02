package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	a2apb "github.com/OpenLinker-ai/openlinker-core/pkg/a2a/pb"
	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/coreapi"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
)

const (
	offHoldHeader    = "X-Hold-After-Admission"
	offNoticeTimeout = 5 * time.Second
)

type offReadiness struct{}

func (offReadiness) Readiness(context.Context) runtime.RuntimeClusterReadiness {
	return runtime.RuntimeClusterReadiness{Ready: true, Status: "ready"}
}

type offCore struct {
	t             *testing.T
	pool          *pgxpool.Pool
	cfg           *config.Config
	server        *httptest.Server
	rpc           a2apb.A2AServiceClient
	stop          context.CancelFunc
	held, resumed chan struct{}
	user, token   string
	agent, run    string
}

func newOffCore(t *testing.T) *offCore {
	t.Helper()
	databaseURL, _, _ := newMigrateCommandDatabase(t)
	assertCoreMigrationCommand(t, databaseURL, "up", "migrate up: ok", true)
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	port := strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)
	require.NoError(t, listener.Close())
	for key, value := range map[string]string{
		"DATABASE_URL": databaseURL, "JWT_SECRET": uuid.NewString(), "FRONTEND_URL": "https://app.example.invalid",
		"AGENT_SHARING_MODE": "off", "WORK_ITEMS_MODE": "off", "ALLOW_LOCAL_HTTP_ENDPOINTS": "true",
		"AVAILABILITY_MONITOR_ENABLED": "false", "WORKFLOW_RUN_WORKER_ENABLED": "false",
		"REGISTRY_PROXY_RUN_WORKER_ENABLED": "false", "A2A_GRPC_ENABLED": "true", "A2A_GRPC_PORT": port,
	} {
		t.Setenv(key, value)
	}
	cfg, err := config.Load()
	require.NoError(t, err)
	pool, err := pgxpool.New(t.Context(), databaseURL)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	c := &offCore{t: t, pool: pool, cfg: cfg, user: uuid.NewString(), agent: uuid.NewString(), held: make(chan struct{}), resumed: make(chan struct{})}
	c.exec(`UPDATE runtime_cluster_control SET mode='normal',expected_replicas=1,reopened_at=clock_timestamp(),
		version=version+1,updated_at=clock_timestamp() WHERE singleton_id=1`)
	c.exec(`INSERT INTO users(id,email,password_hash,display_name,is_creator,creator_verified)
		VALUES($1,$2,'synthetic','Ordinary user',true,true)`, c.user, c.user+"@example.invalid")
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"output":{"text":"synthetic"}}`)
	}))
	t.Cleanup(endpoint.Close)
	c.exec(`INSERT INTO agents(id,creator_id,slug,name,description,endpoint_url,price_per_call_cents,tags,
		lifecycle_status,visibility,certification_status)
		VALUES($1,$2,$3,'Ordinary agent','synthetic',$4,0,'{}','active','public','unreviewed')`,
		c.agent, c.user, "ordinary-"+c.agent[:8], endpoint.URL)
	c.exec(`INSERT INTO agent_availability_snapshots(agent_id,availability_status,last_successful_run_at,last_checked_at,consecutive_failures)
		VALUES($1,'healthy',now(),now(),0)`, c.agent)
	c.exec(`INSERT INTO agent_capabilities(agent_id,input_schema,output_schema,summary,version,published_at,updated_at)
		VALUES($1,'{"type":"object"}','{"type":"object"}','synthetic',1,now(),now())`, c.agent)
	c.token, err = auth.GenerateTokenWithVersion(c.user, cfg.JWTSecret, time.Hour, 0)
	require.NoError(t, err)
	require.NoError(t, collaboration.NewHandler(pool, cfg, nil).Prepare(t.Context()))
	c.serve()
	require.Equal(t, 201, c.start())
	require.NoError(t, pool.QueryRow(t.Context(), "SELECT id::text FROM runs WHERE agent_id=$1", c.agent).Scan(&c.run))
	return c
}

func (c *offCore) serve() {
	c.t.Helper()
	ctx, stop := context.WithCancel(context.Background())
	c.t.Cleanup(stop)
	c.stop = stop
	e := newEcho(c.cfg)
	registerHealthRoutes(e, c.cfg, c.pool, offReadiness{})
	services := coreapi.Register(ctx, e, c.pool, c.cfg, coreapi.Options{
		ManagedCollaboration: true, WorkPrepared: true, CoreInstanceID: uuid.New(),
	})
	e.Use(func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(request echo.Context) error {
			if request.Request().Header.Get(offHoldHeader) != "" {
				c.held <- struct{}{}
				<-c.resumed
			}
			return next(request)
		}
	})
	shutdown, err := coreapi.StartA2AGRPCServer(c.t.Context(), c.cfg, services)
	require.NoError(c.t, err)
	c.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(c.t, shutdown(ctx))
	})
	conn, err := grpc.NewClient("passthrough:///127.0.0.1:"+strconv.Itoa(c.cfg.A2AGRPCPort), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(c.t, err)
	c.t.Cleanup(func() { _ = conn.Close() })
	c.rpc = a2apb.NewA2AServiceClient(conn)
	c.server = httptest.NewServer(e)
	c.t.Cleanup(c.server.Close)
	c.server.Client().Timeout = 20 * time.Second
}

func (c *offCore) exec(query string, args ...any) {
	c.t.Helper()
	_, err := c.pool.Exec(c.t.Context(), query, args...)
	require.NoError(c.t, err)
}

func (c *offCore) send(method, path, hold string, body any) (int, map[string]any) {
	var payload bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&payload).Encode(body); err != nil {
			return 0, nil
		}
	}
	request, err := http.NewRequestWithContext(c.t.Context(), method, c.server.URL+path, &payload)
	if err != nil {
		return 0, nil
	}
	request.Header.Set("Authorization", "Bearer "+c.token)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", uuid.NewString())
	if hold != "" {
		request.Header.Set(offHoldHeader, hold)
	}
	response, err := c.server.Client().Do(request)
	if err != nil {
		return 0, nil
	}
	defer response.Body.Close()
	var result map[string]any
	_ = json.NewDecoder(response.Body).Decode(&result)
	return response.StatusCode, result
}

func (c *offCore) get(path string) int {
	code, _ := c.send(http.MethodGet, path, "", nil)
	return code
}

func (c *offCore) start() int {
	code, body := c.send(http.MethodPost, "/api/v1/run", "", c.input())
	if code != http.StatusCreated {
		c.t.Logf("run response %d %v", code, body["error"])
	}
	return code
}

func (c *offCore) input() map[string]any {
	return map[string]any{"agent_id": c.agent, "input": map[string]any{"text": "synthetic"}}
}

func (c *offCore) runs(want int) {
	c.t.Helper()
	var n int
	require.NoError(c.t, c.pool.QueryRow(c.t.Context(), "SELECT count(*) FROM runs WHERE agent_id=$1", c.agent).Scan(&n))
	require.Equal(c.t, want, n)
}

func (c *offCore) ordinary(want int, rpc codes.Code) {
	c.t.Helper()
	for _, path := range []string{
		"/readyz", "/api/v1/me", "/api/v1/agents", "/api/v1/skills", "/api/v1/creator/agents", "/api/v1/runs",
		"/api/v1/runs/" + c.run, "/api/v1/runs/" + c.run + "/events", "/api/v1/runs/" + c.run + "/artifacts",
	} {
		require.Equal(c.t, want, c.get(path), path)
	}
	require.Equal(c.t, 200, c.get("/healthz"))
	require.Equal(c.t, 200, c.get("/healthz/db"))
	ctx, cancel := context.WithTimeout(c.t.Context(), 10*time.Second)
	defer cancel()
	_, err := c.rpc.GetTask(ctx, &a2apb.GetTaskRequest{})
	require.Equal(c.t, rpc, status.Code(err))
	stream, err := c.rpc.SubscribeToTask(ctx, &a2apb.SubscribeToTaskRequest{})
	if err == nil {
		_, err = stream.Recv()
	}
	require.Equal(c.t, rpc, status.Code(err))
}

func (c *offCore) hideState() func() {
	c.t.Helper()
	tx, err := c.pool.Begin(c.t.Context())
	require.NoError(c.t, err)
	_, err = tx.Exec(c.t.Context(), "LOCK TABLE public.work_mode IN ACCESS EXCLUSIVE MODE")
	require.NoError(c.t, err)
	return func() { _ = tx.Rollback(context.Background()) }
}

func (c *offCore) isolate() {
	c.t.Helper()
	require.NoError(c.t, pgx.BeginFunc(c.t.Context(), c.pool, func(tx pgx.Tx) error {
		if err := workauthority.Isolate(c.t.Context(), tx); err != nil {
			return err
		}
		_, err := tx.Exec(c.t.Context(), `UPDATE public.work_mode SET mode='blocked',verified=false,
			sources_enabled=false,p1_sources_enabled=false,notices_enabled=false,extensions='{}' WHERE singleton`)
		return err
	}))
}

func (c *offCore) reopen() {
	c.t.Helper()
	c.exec("UPDATE public.work_mode SET incarnation=incarnation+1 WHERE singleton AND NOT verified")
	c.exec("UPDATE public.work_mode SET verified=true,mode='drain' WHERE singleton AND mode='blocked' AND NOT verified")
}

func (c *offCore) notices(path string, want int) {
	c.t.Helper()
	require.Eventually(c.t, func() bool { return c.get(path) == want }, offNoticeTimeout, 20*time.Millisecond, path)
}

func (c *offCore) settles(want int) {
	c.t.Helper()
	require.Eventually(c.t, func() bool {
		time.Sleep(offNoticeTimeout / 2)
		release := c.hideState()
		defer release()
		return c.get("/api/v1/me") == want
	}, 6*offNoticeTimeout, 20*time.Millisecond)
}

func TestCollaborationOffRequestsDoNotDependOnRecoveryState(t *testing.T) {
	c := newOffCore(t)
	release := c.hideState()
	defer release()
	for until := time.Now().Add(6 * time.Second); time.Now().Before(until); time.Sleep(200 * time.Millisecond) {
		c.ordinary(200, codes.Unauthenticated)
	}
	require.Equal(t, 503, c.start())
	release()
	c.runs(1)
	require.Equal(t, 201, c.start())
	c.runs(2)
}

func TestCollaborationOffIsolationStillStopsEveryEntry(t *testing.T) {
	c := newOffCore(t)
	c.isolate()
	require.Equal(t, 503, c.start())
	c.runs(1)
	c.notices("/api/v1/me", 503)
	c.ordinary(503, codes.Unavailable)
	_, readiness := c.send(http.MethodGet, "/readyz", "", nil)
	require.Equal(t, []any{"authority_unavailable"}, readiness["reasons"])

	c.reopen()
	c.ordinary(200, codes.Unauthenticated)
	require.Equal(t, 201, c.start())
	c.isolate()
	c.ordinary(503, codes.Unavailable)
	require.Equal(t, 503, c.start())
	c.runs(2)

	c.reopen()
	c.exec("UPDATE public.work_mode SET mode='off' WHERE singleton")
	c.settles(200)
	require.Equal(t, 201, c.start())
	c.runs(3)
}

func TestCollaborationOffFollowsTheStoredMode(t *testing.T) {
	c := newOffCore(t)
	for _, change := range []string{"mode='on'", `mode='off',extensions='{"interactions":"on"}'`} {
		c.exec("UPDATE public.work_mode SET " + change + " WHERE singleton")
		c.settles(503)
		c.exec("UPDATE public.work_mode SET verified=false WHERE singleton")
		c.ordinary(503, codes.Unavailable)
		c.exec("UPDATE public.work_mode SET verified=true WHERE singleton")
		c.ordinary(200, codes.Unauthenticated)
	}
}

func TestCollaborationOffRefusesWritesAdmittedBeforeRecovery(t *testing.T) {
	c := newOffCore(t)
	done := make(chan int, 1)
	go func() {
		code, _ := c.send(http.MethodPost, "/api/v1/run", "true", c.input())
		done <- code
	}()
	select {
	case <-c.held:
	case <-time.After(10 * time.Second):
		t.Fatal("request was not admitted")
	}
	c.isolate()
	c.reopen()
	close(c.resumed)
	require.Equal(t, 503, <-done)
	c.runs(1)
}

func TestCollaborationOffStartsAndStopsWithEveryRequestChecked(t *testing.T) {
	c := newOffCore(t)
	c.stop()
	time.Sleep(200 * time.Millisecond)
	c.isolate()
	require.Equal(t, 503, c.get("/api/v1/me"))
	require.Equal(t, 503, c.get("/api/v1/runs/"+c.run))

	for name, register := range map[string]func(context.Context, *echo.Echo){
		"full": func(ctx context.Context, e *echo.Echo) {
			coreapi.Register(ctx, e, c.pool, c.cfg, coreapi.Options{WorkPrepared: true, CoreInstanceID: uuid.New()})
		},
		"attach-only": func(ctx context.Context, e *echo.Echo) {
			coreapi.RegisterRuntimeAttachOnly(ctx, e, c.pool, c.cfg, coreapi.Options{CoreInstanceID: uuid.New()})
		},
	} {
		ctx, stop := context.WithCancel(t.Context())
		e := newEcho(c.cfg)
		register(ctx, e)
		second := *c
		second.server = httptest.NewServer(e)
		require.Equal(t, 503, second.get("/api/v1/creator/agents"), name)
		second.server.Close()
		stop()
	}

	c.reopen()
	c.exec("UPDATE public.work_mode SET mode='off' WHERE singleton")
	e := newEcho(c.cfg)
	coreapi.RegisterRuntimeAttachOnly(t.Context(), e, c.pool, c.cfg, coreapi.Options{CoreInstanceID: uuid.New()})
	narrow := *c
	narrow.server = httptest.NewServer(e)
	defer narrow.server.Close()
	require.Equal(t, 200, narrow.get("/api/v1/creator/agents"))
	c.isolate()
	require.Equal(t, 503, narrow.get("/api/v1/creator/agents"))
}
