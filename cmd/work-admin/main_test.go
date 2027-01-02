package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWorkAdminRefusesAmbiguousCommandsAndRedactsFailures(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		env  map[string]string
		body string
	}{
		{"unknown", []string{"private-raw"}, nil, ""},
		{"arguments", []string{"inventory", "private-raw"}, nil, ""},
		{"no fallback", []string{"inventory"}, map[string]string{"DATABASE_URL": "private-raw", "OPENLINKER_USER_TOKEN": "private-raw"}, ""},
		{"malformed dsn", []string{"pilot-impact"}, map[string]string{"WORK_ADMIN_DATABASE_URL": "://private-raw", "WORK_ADMIN_DIR": "private-raw"}, "private-raw"},
		{"too large", []string{"close"}, nil, strings.Repeat("private-raw", 10000)},
		{"generic admin", []string{"cancel"}, nil, "{}"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out, diagnostic bytes.Buffer
			rc := run(context.Background(), tc.args, strings.NewReader(tc.body), &out, &diagnostic, func(k string) string { return tc.env[k] })
			require.NotZero(t, rc)
			require.Empty(t, out.String())
			require.NotContains(t, diagnostic.String(), "private-raw")
			require.True(t, json.Valid(diagnostic.Bytes()), diagnostic.String())
		})
	}
	var usage bytes.Buffer
	require.Zero(t, run(t.Context(), []string{"--help"}, strings.NewReader(""), &usage, io.Discard, func(string) string { return "" }))
	require.Contains(t, usage.String(), "capacity-check")
	require.Contains(t, usage.String(), "roster-approval")
	require.Contains(t, usage.String(), "roster-report")
	require.Contains(t, usage.String(), "cannot verify physical reservations")
	for _, cmd := range []string{"mode", "inventory", "pilot-impact", "pilot-confirm", "close-impact", "close", "restore-isolate", "restore-begin", "restore-check", "restore-finish", "plan-register", "plan-revoke", "plan-deliver"} {
		require.Contains(t, usage.String(), cmd)
	}
}

type brokenWorkAdminOutput struct{}

func (brokenWorkAdminOutput) Write([]byte) (int, error) { return 0, errors.New("private-raw") }

func TestWorkAdminCannotReportSuccessWhenOutputFails(t *testing.T) {
	var diagnostic bytes.Buffer
	rc := run(t.Context(), []string{"--help"}, strings.NewReader(""), brokenWorkAdminOutput{}, &diagnostic, func(string) string { return "" })
	require.NotZero(t, rc)
	require.NotContains(t, diagnostic.String(), "private-raw")
}
