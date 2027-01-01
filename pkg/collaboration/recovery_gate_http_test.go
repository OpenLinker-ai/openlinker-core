package collaboration_test

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	a2apb "github.com/OpenLinker-ai/openlinker-core/pkg/a2a/pb"
	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/coreapi"
)

func TestWorkRecoveryInFlightWritesRecheckAuthority(t *testing.T) {
	for _, entry := range []string{"invite", "sync", "async", "replay"} {
		t.Run(entry, func(t *testing.T) {
			p := newReviewProbe(t, 1)
			agent, _, _ := p.sourceAgent()
			p.exec("UPDATE agents SET visibility='private' WHERE id=$1", agent)
			path, who, key := "/run", "L", uuid.NewString()
			input := reviewJSON{"agent_id": agent, "input": reviewJSON{"text": "synthetic"}}
			count := 0
			switch entry {
			case "invite":
				path = "/creator/agents/" + agent + "/collaborators/invitations"
				who, key = "O", ""
				input = reviewJSON{"role": "caller"}
			case "async":
				path = "/runs"
			case "replay":
				require.Equal(t, 201, p.exchange(1, who, path, key, "", input).status)
				count = 1
			}
			arrived := make(chan struct{})
			restart := make(chan struct{})
			p.api[0].Config.Handler.(*echo.Echo).Use(func(next echo.HandlerFunc) echo.HandlerFunc {
				return func(c echo.Context) error {
					close(arrived)
					select {
					case <-restart:
						return next(c)
					case <-c.Request().Context().Done():
						return c.Request().Context().Err()
					}
				}
			})
			done := make(chan reviewResponse, 1)
			go func() { done <- p.exchange(0, who, path, key, "", input) }()
			select {
			case <-arrived:
			case <-time.After(8 * time.Second):
				close(restart)
				t.Fatal("request did not arrive")
			}
			func() {
				defer close(restart)
				p.exec("UPDATE work_mode SET verified=false WHERE singleton")
				p.exec("UPDATE work_mode SET verified=true WHERE singleton")
			}()
			response := <-done
			require.Equal(t, 503, response.status)
			require.Len(t, response.body, 1)
			require.Contains(t, response.body, "error")
			p.count(count, "SELECT count(*) FROM runs WHERE agent_id=$1", agent)
			p.count(0, "SELECT count(*) FROM collaboration_grants WHERE resource_id=$1 AND status='invited'", agent)
			require.Contains(t, []int{200, 201}, p.exchange(1, who, path, key, "", input).status)
		})
	}
}

func TestWorkRecoveryNeverBackfillsUnverifiedState(t *testing.T) {
	p := newReviewProbe(t, 1)
	defer p.exec("UPDATE work_mode SET ready=true,verified=true WHERE singleton")
	p.exec("UPDATE work_mode SET ready=false,verified=false WHERE singleton")
	require.Error(t, collaboration.NewHandler(p.pool, p.cfg, nil).Prepare(t.Context()))
	p.count(1, "SELECT count(*) FROM work_mode WHERE singleton AND NOT ready AND NOT verified")
}

func TestWorkRecoveryA2AGRPCAdmission(t *testing.T) {
	p := newReviewProbe(t, 1)
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	port := listener.Addr().(*net.TCPAddr).Port
	require.NoError(t, listener.Close())
	cfg := *p.cfg
	cfg.A2AGRPCEnabled = true
	cfg.A2AGRPCPort = port
	workers, stop := context.WithCancel(t.Context())
	stop()
	services := coreapi.Register(workers, echo.New(), p.pool, &cfg, coreapi.Options{CoreInstanceID: uuid.New()})
	shutdown, err := coreapi.StartA2AGRPCServer(t.Context(), &cfg, services)
	require.NoError(t, err)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, shutdown(ctx))
	}()
	conn, err := grpc.NewClient("passthrough:///127.0.0.1:"+strconv.Itoa(port), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	client := a2apb.NewA2AServiceClient(conn)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	probe := func(want codes.Code) {
		t.Helper()
		_, err := client.GetTask(ctx, &a2apb.GetTaskRequest{})
		require.Equal(t, want, status.Code(err))
		stream, err := client.SubscribeToTask(ctx, &a2apb.SubscribeToTaskRequest{})
		if err == nil {
			_, err = stream.Recv()
		}
		require.Equal(t, want, status.Code(err))
	}
	probe(codes.Unauthenticated)
	defer p.exec("UPDATE work_mode SET verified=true WHERE singleton")
	p.exec("UPDATE work_mode SET verified=false WHERE singleton")
	probe(codes.Unavailable)
	p.exec("UPDATE work_mode SET verified=true WHERE singleton")
	probe(codes.Unauthenticated)
}

func TestWorkRecoveryFenceIsIndependentOfItemLocks(t *testing.T) {
	p := newReviewProbe(t, 1)
	agent, _, _ := p.sourceAgent()
	run := func() reviewResponse {
		return p.exchange(1, "L", "/run", uuid.NewString(), "", reviewJSON{"agent_id": agent, "input": reviewJSON{"text": "synthetic"}})
	}
	ctx := t.Context()
	tx, err := p.pool.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock(182086,105)")
	require.NoError(t, err)
	require.Equal(t, 503, run().status)
	p.count(0, "SELECT count(*) FROM runs WHERE agent_id=$1", agent)
	require.NoError(t, tx.Rollback(ctx))

	tx, err = p.pool.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, "SELECT mode FROM work_mode WHERE singleton FOR UPDATE")
	require.NoError(t, err)
	done := make(chan reviewResponse, 1)
	go func() { done <- run() }()
	select {
	case response := <-done:
		require.Equal(t, 201, response.status)
	case <-time.After(3 * time.Second):
		require.NoError(t, tx.Rollback(ctx))
		<-done
		t.Fatal("ordinary run waited for the item mode lock")
	}
	p.count(1, "SELECT count(*) FROM runs WHERE agent_id=$1", agent)
	p.count(0, "SELECT count(*) FROM work_run_origins o JOIN runs r on r.id=o.run_id WHERE r.agent_id=$1", agent)
}
