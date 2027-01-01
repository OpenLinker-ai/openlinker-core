package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

type metricsOutputFailure struct{}

func (metricsOutputFailure) Write([]byte) (int, error) { return 0, errors.New("private-error") }

func TestWorkMetricsCLIRejectsUnsafeAndAmbiguousInputs(t *testing.T) {
	for _, tc := range []struct {
		args  string
		dsn   string
		input string
	}{
		{"", "", ""},
		{"private-error", "", ""},
		{"examples --source private-error", "", ""},
		{"report", "", ""},
		{"report 2026-01-01 2026-01-31", "", ""},
		{"report 2026-01-01 2026-01-31", "postgres://private-error:missing@localhost:bad-port/test", ""},
		{"report 2026-02-30 2026-04-30", "private-error", ""},
		{"report 2026-02-02 2026-02-02", "private-error", ""},
		{"report 2026-02-02 2026-02-01", "private-error", ""},
		{"report 2026-02-02 2026-02-10 --user private-error", "private-error", ""},
		{"evidence private-error", "", ""},
		{"evidence", "", `{"source":"private-error"}`},
	} {
		var stdout, stderr bytes.Buffer
		code := run(t.Context(), strings.Fields(tc.args), strings.NewReader(tc.input), &stdout, &stderr, func(k string) string {
			if k == "WORK_METRICS_DATABASE_URL" {
				return tc.dsn
			}
			t.Errorf("unexpected environment lookup %q", k)
			return "private-error"
		})
		require.NotZero(t, code, tc.args)
		require.Empty(t, stdout.String())
		require.True(t, json.Valid(stderr.Bytes()))
		require.NotContains(t, stderr.String(), "private-error")
	}
}

func TestWorkMetricsCLIFixedExamplesAndEvidenceAreOffline(t *testing.T) {
	for _, name := range []string{"examples", "evidence", "--help"} {
		var stdout, stderr bytes.Buffer
		body := `{"schema":1,"source":"authorized_synthetic","as_of":"2026-12-25T00:00:00Z","probes":[{"kind":"late_reminder","ages_seconds":[1,2]}]}`
		runOnce := func(w io.Writer) int {
			return run(t.Context(), []string{name}, strings.NewReader(body), w, &stderr, func(k string) string { t.Errorf("offline command read %q", k); return "" })
		}
		require.Zero(t, runOnce(&stdout))
		require.Empty(t, stderr.String())
		if name == "--help" {
			require.Contains(t, stdout.String(), "WORK_METRICS_DATABASE_URL")
		} else {
			var again bytes.Buffer
			require.Zero(t, runOnce(&again))
			require.Equal(t, stdout.String(), again.String())
			require.True(t, json.Valid(stdout.Bytes()))
			if name == "examples" {
				var doc struct {
					Fixed struct {
						Accepted struct{ Numerator, Denominator int } `json:"accepted_14d"`
					} `json:"fixed"`
				}
				require.NoError(t, json.Unmarshal(stdout.Bytes(), &doc))
				require.Equal(t, 2, doc.Fixed.Accepted.Numerator)
				require.Equal(t, 5, doc.Fixed.Accepted.Denominator)
			}
		}
		require.NotZero(t, runOnce(metricsOutputFailure{}))
		require.NotContains(t, stderr.String(), "private-error")
	}
}

func TestWorkMetricsDocumentedProbeFixture(t *testing.T) {
	input, err := os.Open("testdata/authorized-synthetic.json")
	require.NoError(t, err)
	defer input.Close()
	var out, diagnostic bytes.Buffer
	code := run(t.Context(), []string{"evidence"}, input, &out, &diagnostic, func(string) string { t.Fatal("offline fixture attempted a connection"); return "" })
	require.Zero(t, code)
	require.Empty(t, diagnostic.String())
	var result struct {
		Risks map[string]struct {
			Observed *struct {
				Count  int
				Oldest *float64 `json:"oldest_seconds"`
			}
		} `json:"risks"`
		B1 struct{ Executions struct{ Overlap, Serial int } }
	}
	require.NoError(t, json.Unmarshal(out.Bytes(), &result))
	require.Equal(t, 1, result.B1.Executions.Overlap)
	require.Equal(t, 1, result.B1.Executions.Serial)
	require.Len(t, result.Risks, 8)
	for _, k := range []string{"unreachable_action", "duplicate_reminder", "late_reminder", "uncertain_operation", "invalidation_backlog", "pending_media_deletion", "restore_failure", "unknown_stop"} {
		require.NotNil(t, result.Risks[k].Observed, k)
	}
	require.Equal(t, 2, result.Risks["unreachable_action"].Observed.Count)
	require.Equal(t, 75.0, *result.Risks["unreachable_action"].Observed.Oldest)
	require.Zero(t, result.Risks["duplicate_reminder"].Observed.Count)
	require.Nil(t, result.Risks["duplicate_reminder"].Observed.Oldest)
}
