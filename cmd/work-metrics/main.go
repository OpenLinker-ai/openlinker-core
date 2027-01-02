package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/OpenLinker-ai/openlinker-core/pkg/workmetrics"
)

const help = `work-metrics examples
work-metrics evidence < authorized-synthetic.json
WORK_METRICS_DATABASE_URL=... work-metrics report FROM UNTIL
WORK_METRICS_DATABASE_URL=... work-metrics next-report WINDOW
work-metrics next-load < load.json
work-metrics next-probes < probes.json
work-metrics next-parallel < parallel.json
work-metrics next-trial < trial.json
work-metrics next-history < history.json
work-metrics next-gate < gate.json

Dates use YYYY-MM-DD UTC, inclusive FROM and exclusive UNTIL.
`

func main() {
	os.Exit(run(context.Background(), os.Args[1:], os.Stdin, os.Stdout, os.Stderr, os.Getenv))
}

func run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer, getenv func(string) string) int {
	fail := func(code string) int {
		_ = json.NewEncoder(stderr).Encode(map[string]string{"error": code})
		return 1
	}
	var result any
	status := 0
	switch {
	case len(args) == 1 && args[0] == "--help":
		if _, err := fmt.Fprint(stdout, help); err != nil {
			return fail("write_failed")
		}
		return 0
	case len(args) == 1 && args[0] == "examples":
		result = workmetrics.Examples()
	case len(args) == 1 && nextOffline[args[0]] != nil:
		var code string
		result, status, code = nextOffline[args[0]](stdin)
		if code != "" {
			return fail(code)
		}
	case len(args) == 2 && args[0] == "next-report":
		if !validMetricWindow(args[1]) {
			return fail("invalid_arguments")
		}
		report, err := readNextReport(ctx, getenv("WORK_METRICS_DATABASE_URL"), args[1])
		if err != nil {
			return fail("report_unavailable")
		}
		result = report
	case len(args) == 1 && args[0] == "evidence":
		report, err := workmetrics.Evidence(stdin)
		if err != nil {
			return fail("invalid_synthetic_evidence")
		}
		result = report
	case len(args) == 3 && args[0] == "report":
		from, fromErr := time.Parse(time.DateOnly, args[1])
		until, untilErr := time.Parse(time.DateOnly, args[2])
		if fromErr != nil || untilErr != nil || !from.Before(until) {
			return fail("invalid_arguments")
		}
		report, err := readReport(ctx, getenv("WORK_METRICS_DATABASE_URL"), from, until)
		if err != nil {
			return fail("report_unavailable")
		}
		result = report
	default:
		return fail("invalid_arguments")
	}
	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(result); err != nil {
		return fail("write_failed")
	}
	return status
}

func readReport(ctx context.Context, dsn string, from, until time.Time) (workmetrics.Report, error) {
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || u.Hostname() == "" || len(u.Path) < 2 {
		return workmetrics.Report{}, fmt.Errorf("missing database configuration")
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return workmetrics.Report{}, err
	}
	cfg.RuntimeParams["application_name"] = "work-metrics"
	cfg.RuntimeParams["default_transaction_read_only"] = "on"
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return workmetrics.Report{}, err
	}
	defer conn.Close(ctx)
	return workmetrics.Read(ctx, conn, from, until)
}
