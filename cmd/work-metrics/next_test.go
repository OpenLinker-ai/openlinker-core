package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNextMetricsCommands(t *testing.T) {
	for _, tc := range []struct{ args, input, errorCode string }{
		{"next-load", `{"schema":2,"private":"secret"}`, "invalid_load_evidence"},
		{"next-load", `{"schema":2,"schema":2}`, "invalid_load_evidence"},
		{"next-load secret", "", "invalid_arguments"},
		{"next-gate", `{"source":"authorized_synthetic"}`, "invalid_gate_evidence"},
		{"next-gate --approve", "", "invalid_arguments"},
		{"next-report", "", "invalid_arguments"},
		{"next-report secret", "", "invalid_arguments"},
		{"next-report 151b59bf-8b11-4b52-a08a-d6c5dd9fb735", "", "report_unavailable"},
	} {
		var out, diagnostic bytes.Buffer
		code := run(t.Context(), strings.Fields(tc.args), strings.NewReader(tc.input), &out, &diagnostic, func(k string) string {
			require.Equal(t, "WORK_METRICS_DATABASE_URL", k)
			require.True(t, strings.HasPrefix(tc.args, "next-report "))
			return "secret"
		})
		require.Equal(t, 1, code, tc.args)
		require.Empty(t, out.String())
		require.JSONEq(t, fmt.Sprintf(`{"error":"%s"}`, tc.errorCode), diagnostic.String())
	}
	var helpOut, diag bytes.Buffer
	off := func(string) string { t.Fatal("offline command contacted environment"); return "" }
	require.Zero(t, run(t.Context(), []string{"--help"}, nil, &helpOut, &diag, off))
	for _, name := range []string{"next-load", "next-report", "next-gate", "examples", "evidence", "report"} {
		require.Contains(t, helpOut.String(), name)
	}
	rows := make([]string, 1000)
	for i := range rows {
		rows[i] = fmt.Sprintf(`{"id":%d,"state":"complete","ms":800,"lock_ms":0.1,"sources_ms":[1,2,3,4,5],"actionable":1,"opened":1,"authorized":true}`, i+1)
	}
	body := `{"schema":2,"source":"engineering","entry":"hosted","variant":"normal","page":"first","concurrency":100,"actions_per_login":200,"sources":5,"stable_ms":900000,"timeout_ms":2000,"sent":1000,"rows":[` + strings.Join(rows, ",") + `]}`
	for _, tc := range []struct {
		doc    string
		code   int
		status string
	}{
		{body, 0, "pass"},
		{strings.ReplaceAll(body, `"ms":800`, `"ms":801`), 2, "fail"},
		{strings.ReplaceAll(body, `"sent":1000`, `"sent":1001`), 2, "unknown"},
	} {
		var output, diagnostic bytes.Buffer
		require.Equal(t, tc.code, run(t.Context(), []string{"next-load"}, strings.NewReader(tc.doc), &output, &diagnostic, off), diagnostic.String())
		require.Empty(t, diagnostic.String())
		var report struct {
			Status string
			Total  int
		}
		require.NoError(t, json.Unmarshal(output.Bytes(), &report))
		require.Equal(t, tc.status, report.Status)
		require.Equal(t, 1000, report.Total)
		require.NotContains(t, output.String(), `"rows"`)
		require.NotContains(t, output.String(), `"id"`)
	}
	require.Equal(t, 1, run(t.Context(), []string{"next-load"}, strings.NewReader(body), metricsOutputFailure{}, io.Discard, off))
}

func TestNextMetricsGateDocumentedNegative(t *testing.T) {
	file, err := os.Open("testdata/next-pending.json")
	require.NoError(t, err)
	defer file.Close()
	var out, stderr bytes.Buffer
	code := run(t.Context(), []string{"next-gate"}, file, &out, &stderr, func(string) string { t.Fatal("must be offline"); return "" })
	require.Equal(t, 2, code, stderr.String())
	var result struct {
		Status     string
		Profile    string
		Reasons    []string
		Authorized bool
	}
	require.NoError(t, json.Unmarshal(out.Bytes(), &result))
	require.Equal(t, "unknown", result.Status)
	require.Equal(t, "team", result.Profile)
	require.False(t, result.Authorized)
	require.NotEmpty(t, result.Reasons)
}

func TestNextMetricsOfflineClocks(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		code       int
	}{
		{"next-parallel", `{"schema":2,"source":"engineering","groups":[]}`, 2},
		{"next-parallel", `{"schema":2,"source":"authorized_synthetic","groups":[]}`, 1},
		{"next-trial", `{"schema":2,"source":"trial","profile":"team","as_of":"2026-12-29T00:00:00Z","trial":{},"observations":{}}`, 2},
		{"next-trial", `{"schema":2,"source":"engineering","profile":"team","as_of":"2026-12-29T00:00:00Z","trial":{},"observations":{}}`, 1},
		{"next-history", `{"schema":2,"source":"baseline","profile":"team","as_of":"2026-12-29T00:00:00Z","history":{}}`, 2},
		{"next-history", `{"schema":2,"source":"trial","profile":"lab","as_of":"2026-12-29T00:00:00Z","history":{}}`, 1},
		{"next-probes", `{"schema":2,"source":"engineering","profile":"team","as_of":"2026-12-29T00:00:00Z","observations":{"covered":true,"incidents":[],"cases":[],"expected_cases":0}}`, 2},
		{"next-probes", `{"schema":2,"source":"engineering","profile":"team","as_of":"2026-12-29T00:00:00Z","private":"secret"}`, 1},
	} {
		var out, stderr bytes.Buffer
		code := run(t.Context(), []string{tc.name}, strings.NewReader(tc.body), &out, &stderr, func(string) string { t.Fatal("must be offline"); return "" })
		require.Equal(t, tc.code, code, tc.name)
		require.NotContains(t, stderr.String(), "secret")
		if code == 2 {
			require.True(t, json.Valid(out.Bytes()))
			require.Contains(t, out.String(), `"unknown"`)
		}
	}
}
