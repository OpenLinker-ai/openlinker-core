package collaboration_test

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

type checkExitTransport struct {
	parent http.RoundTripper
	phase  string
}

func (trip checkExitTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Scheme != "http" || r.URL.Hostname() != "127.0.0.1" {
		return nil, errors.New("only a controlled local HTTP service is allowed")
	}
	path := r.URL.Path
	if trip.phase == "before_permit" && path == "/v1/identity/verify" || trip.phase == "after_permit" && path == "/v1/create-or-get" {
		os.Exit(86)
	}
	out, e := trip.parent.RoundTrip(r)
	if e == nil && out.StatusCode == 200 && (trip.phase == "after_acceptance" && path == "/v1/create-or-get" || trip.phase == "before_accounting" && path == "/v1/verify") {
		os.Exit(86)
	}
	return out, e
}

func checkExitProcess(t *testing.T, phase string) {
	t.Helper()
	instance := os.Getenv("CHECKS_EXIT_WORKER")
	require.NoError(t, uuid.Validate(instance))
	dsn := os.Getenv("CHECKS_TEST_DATABASE_URL")
	require.NotEmpty(t, dsn)
	require.Equal(t, dsn, os.Getenv("DATABASE_URL"))
	parsed, e := pgxpool.ParseConfig(dsn)
	require.NoError(t, e)
	require.True(t, strings.HasSuffix(parsed.ConnConfig.Database, "_checks_test"))
	require.True(t, parsed.ConnConfig.Host == "127.0.0.1" || strings.HasPrefix(parsed.ConnConfig.Host, "/"))
	cfg, e := config.Load()
	require.NoError(t, e)
	pool, e := pgxpool.NewWithConfig(t.Context(), parsed)
	require.NoError(t, e)
	defer pool.Close()
	var synthetic bool
	require.NoError(t, pool.QueryRow(t.Context(), "SELECT synthetic FROM work_next_control WHERE singleton").Scan(&synthetic))
	require.True(t, synthetic)
	h := collaboration.NewHandler(pool, cfg, nil).WithNextInstance(instance)
	require.NoError(t, h.Prepare(t.Context()))
	http.DefaultTransport = checkExitTransport{parent: http.DefaultTransport, phase: phase}
	h.Start(t.Context())
	require.NoError(t, h.ReconcileChecks(t.Context(), 100))
	t.Fatal("controlled exit did not reach the selected boundary")
}

func TestNextRegressionProcessExitHTTP(t *testing.T) {
	if phase := os.Getenv("CHECKS_EXIT_PHASE"); phase != "" {
		checkExitProcess(t, phase)
		return
	}
	for _, phase := range []string{"before_permit", "after_permit", "after_acceptance", "before_accounting"} {
		t.Run(phase, func(t *testing.T) {
			p := newCheckProbe(t, false)
			p.requiredSetup()
			run := p.start()
			if phase == "before_accounting" {
				p.reconcile()
				p.lab.succeed()
				p.exec("UPDATE work_regression_runs SET next_check_at=clock_timestamp() WHERE id=$1", run)
			}
			worker := uuid.NewString()
			binary, e := os.Executable()
			require.NoError(t, e)
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			task := exec.CommandContext(ctx, binary, "-test.run=^TestNextRegressionProcessExitHTTP$", "-test.timeout=12s")
			task.Env = append(os.Environ(), "CHECKS_EXIT_WORKER="+worker, "CHECKS_EXIT_PHASE="+phase)
			t.Cleanup(func() {
				end, stop := context.WithTimeout(context.Background(), 4*time.Second)
				defer stop()
				_, e := p.pool.Exec(end, "UPDATE work_next_instances SET retired_at=clock_timestamp() WHERE instance_id=$1 AND retired_at IS NULL", worker)
				require.NoError(t, e)
			})
			e = task.Run()
			var exited *exec.ExitError
			require.ErrorAs(t, e, &exited)
			require.Equal(t, 86, exited.ExitCode())
			p.count(1, "SELECT count(*) FROM work_next_instances WHERE instance_id=$1 AND retired_at IS NULL", worker)
			permits, creates, used := 1, 1, 0
			if phase == "before_permit" {
				permits = 0
			}
			if phase == "before_permit" || phase == "after_permit" {
				creates = 0
			}
			if phase == "before_accounting" {
				used = 1
			}
			p.count(permits, "SELECT count(*) FROM work_dispatch_permits WHERE group_id=$1", p.group)
			require.Equal(t, creates, p.lab.count("/v1/create-or-get"))
			p.count(1, "SELECT count(*) FROM work_regression_runs WHERE id=$1 AND cleared_at IS NULL AND NOT applicable", run)
			p.count(1, "SELECT count(*) FROM work_regression_budgets WHERE group_id=$1 AND used=$2 AND reserved=$3", p.group, used, 1-used)
			p.exec("UPDATE work_regression_runs SET lease_until=clock_timestamp()-interval '1 second' WHERE id=$1 AND lease_until IS NOT NULL", run)
			p.reconcile()
			if phase == "after_permit" {
				require.Equal(t, "unknown", p.run(run)["status"])
				require.Equal(t, 0, p.lab.count("/v1/create-or-get"))
				p.stop(run)
				p.reconcile()
				p.count(1, "SELECT count(*) FROM work_regression_runs WHERE id=$1 AND status='canceled' AND sealed_at IS NOT NULL AND cleared_at IS NOT NULL AND accepted_at IS NULL", run)
				p.count(1, "SELECT count(*) FROM work_regression_budgets WHERE group_id=$1 AND reserved=0 AND used=0 AND last_seq=1", p.group)
				return
			}
			p.lab.succeed()
			p.reconcile()
			require.Equal(t, "verified", p.run(run)["status"])
			require.Equal(t, 1, p.lab.count("/v1/create-or-get"))
			p.count(1, "SELECT count(*) FROM work_dispatch_permits WHERE group_id=$1", p.group)
			p.count(1, "SELECT count(*) FROM work_regression_budgets WHERE group_id=$1 AND reserved=0 AND used=1 AND last_seq=1", p.group)
		})
	}
}
