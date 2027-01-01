package coreapi_test

import (
	"context"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type gateKey struct{}
type beginTrace struct{}

type transactionGate struct {
	entered chan uint32
	*startSignal
}

type startSignal struct {
	resume  chan struct{}
	release sync.Once
}

func transactionPair(order string) [2]*transactionGate {
	var gates [2]*transactionGate
	for i := range gates {
		gates[i] = &transactionGate{entered: make(chan uint32, 1), startSignal: &startSignal{resume: make(chan struct{})}}
	}
	if order == "free" {
		gates[1].startSignal = gates[0].startSignal
	}
	return gates
}

func (g *transactionGate) open() {
	g.release.Do(func() { close(g.resume) })
}

func (beginTrace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}

func (beginTrace) TraceQueryEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryEndData) {
	gate, ok := ctx.Value(gateKey{}).(*transactionGate)
	if !ok || data.Err != nil || data.CommandTag.String() != "BEGIN" {
		return
	}
	select {
	case <-gate.resume:
		return
	case gate.entered <- conn.PgConn().PID():
	case <-ctx.Done():
		return
	}
	select {
	case <-gate.resume:
	case <-ctx.Done():
	}
}

func checkSQL(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		if x, ok := err.(interface{ SQLState() string }); ok {
			t.Fatalf("PostgreSQL error %s", x.SQLState())
		}
		t.Fatalf("test infrastructure error %T", err)
	}
}

func acceptancePools(t *testing.T) ([2]*pgxpool.Pool, string) {
	t.Helper()
	dsn := os.Getenv("DB_ACCEPT")
	if dsn == "" {
		if os.Getenv("COLLABORATION_E2E_DIR") != "" {
			t.Fatal("missing dedicated DB_ACCEPT")
		}
		t.Skip("set DB_ACCEPT to the isolated collaboration acceptance database")
	}
	var pools [2]*pgxpool.Pool
	var pids [2]int32
	var version string
	for i := range pools {
		cfg, err := pgxpool.ParseConfig(dsn)
		if err != nil || cfg.ConnConfig.Database != "ol_v3_accept" || !slices.Contains([]string{"127.0.0.1", "localhost", "::1"}, cfg.ConnConfig.Host) {
			t.Fatal("DB_ACCEPT must identify the dedicated local ol_v3_accept database")
		}
		cfg.MaxConns = 9
		cfg.ConnConfig.ConnectTimeout = 5 * time.Second
		cfg.ConnConfig.RuntimeParams["application_name"] = "accept-" + uuid.NewString()
		cfg.ConnConfig.RuntimeParams["statement_timeout"] = "15000"
		cfg.ConnConfig.Tracer = beginTrace{}
		pools[i], err = pgxpool.NewWithConfig(t.Context(), cfg)
		checkSQL(t, err)
		t.Cleanup(pools[i].Close)
		var own bool
		checkSQL(t, pools[i].QueryRow(t.Context(), `SELECT pg_backend_pid(), current_setting('server_version'),
            current_database()='ol_v3_accept' AND NOT pg_is_in_recovery() AND current_schema()='public'`).Scan(&pids[i], &version, &own))
		if !own {
			t.Fatal("isolated primary database required")
		}
	}
	if pids[0] == pids[1] {
		t.Fatal("expected independent PostgreSQL backends")
	}
	return pools, version
}

func simultaneous(t *testing.T, pool *pgxpool.Pool, gates [2]*transactionGate) time.Time {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	var pids [2]uint32
	for i, g := range gates {
		select {
		case pids[i] = <-g.entered:
		case <-ctx.Done():
			t.Fatalf("Core %d did not enter a real PostgreSQL transaction before the barrier deadline", i)
		}
	}
	var n int
	var stamp time.Time
	checkSQL(t, pool.QueryRow(ctx, `SELECT count(DISTINCT pid),clock_timestamp() FROM pg_stat_activity
        WHERE datname=current_database() AND pid IN ($1,$2) AND xact_start IS NOT NULL`, pids[0], pids[1]).Scan(&n, &stamp))
	if n != 2 {
		t.Fatal("expected two simultaneous transactions on distinct PostgreSQL backends")
	}
	return stamp
}

func TestCollaborationPostgresBarrier(t *testing.T) {
	pools, version := acceptancePools(t)
	gates := transactionPair("free")
	done := make(chan error, 2)
	for i, pool := range pools {
		defer gates[i].open()
		go func() {
			ctx := context.WithValue(t.Context(), gateKey{}, gates[i])
			tx, err := pool.Begin(ctx)
			if err == nil {
				err = tx.Rollback(ctx)
			}
			done <- err
		}()
	}
	stamp := simultaneous(t, pools[0], gates)
	for _, g := range gates {
		g.open()
	}
	for range gates {
		checkSQL(t, <-done)
	}
	t.Logf("PostgreSQL %s two simultaneous BEGINs and two rollbacks, UTC %s", version, stamp.UTC().Format(time.RFC3339Nano))
}
