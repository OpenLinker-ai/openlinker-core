package main

import (
	"context"
	"errors"
	"io"
	"net/url"
	"strings"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/workmetrics"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type evidenceCommand func(io.Reader) (any, int, string)

func evidenceReader[T interface{ Passed() bool }](code string, read func(io.Reader) (T, error)) evidenceCommand {
	return func(in io.Reader) (any, int, string) {
		result, err := read(in)
		if err != nil {
			return nil, 1, code
		}
		if !result.Passed() {
			return result, 2, ""
		}
		return result, 0, ""
	}
}

var nextOffline = map[string]evidenceCommand{
	"next-load":     evidenceReader("invalid_load_evidence", workmetrics.NextLoad),
	"next-parallel": evidenceReader("invalid_parallel_evidence", workmetrics.NextParallel),
	"next-probes":   evidenceReader("invalid_probe_evidence", workmetrics.NextProbes),
	"next-trial":    evidenceReader("invalid_trial_evidence", workmetrics.NextTrial),
	"next-history":  evidenceReader("invalid_history_evidence", workmetrics.NextHistory),
	"next-gate":     evidenceReader("invalid_gate_evidence", workmetrics.NextGate),
}

func validMetricWindow(window string) bool {
	id, err := uuid.Parse(window)
	return err == nil && id != uuid.Nil && id.String() == window
}

func readNextReport(ctx context.Context, dsn, window string) (workmetrics.NextReport, error) {
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || len(u.Path) < 2 ||
		u.Hostname() == "" && !strings.HasPrefix(u.Query().Get("host"), "/") {
		return workmetrics.NextReport{}, errors.New("missing report connection")
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return workmetrics.NextReport{}, err
	}
	cfg.RuntimeParams["application_name"] = "work-metrics"
	cfg.RuntimeParams["default_transaction_read_only"] = "on"
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return workmetrics.NextReport{}, err
	}
	defer conn.Close(ctx)
	return workmetrics.ReadNext(ctx, conn, window)
}
