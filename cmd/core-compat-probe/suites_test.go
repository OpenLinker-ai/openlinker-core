package main

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const suiteModule = "github.com/OpenLinker-ai/openlinker-core/"

func suiteLog(packageResult string, tests ...string) string {
	var out strings.Builder
	write := func(action, test string) {
		name := ""
		if test != "" {
			name = fmt.Sprintf(`,"Test":%q`, test)
		}
		fmt.Fprintf(&out, `{"Action":%q,"Package":%q%s}`+"\n", action, suiteModule+"pkg/runtime", name)
	}
	write("start", "")
	for _, test := range tests {
		name, result, _ := strings.Cut(test, "=")
		write("run", name)
		if result != "" {
			write(result, name)
		}
	}
	if packageResult != "" {
		write(packageResult, "")
	}
	return out.String()
}

func TestCheckSuites(t *testing.T) {
	expected := []string{"pkg/runtime TestIdentity"}
	panicked := `{"Action":"output","Package":"` + suiteModule + `pkg/runtime","Output":"panic: boom\n"}` + "\n"
	for name, test := range map[string]struct {
		log      string
		expected []string
		want     string
	}{
		"all pass":                       {log: suiteLog("pass", "TestA=pass")},
		"exact expected failure":         {log: suiteLog("fail", "TestA=pass", "TestIdentity/sub=fail", "TestIdentity=fail"), expected: expected},
		"unexpected failure":             {log: suiteLog("fail", "TestA=fail", "TestIdentity=fail"), expected: expected, want: "unexpected failure: pkg/runtime TestA"},
		"failure without exceptions":     {log: suiteLog("fail", "TestIdentity=fail"), want: "unexpected failure: pkg/runtime TestIdentity"},
		"expected failure now passes":    {log: suiteLog("pass", "TestIdentity=pass"), expected: expected, want: "expected failure did not happen: pkg/runtime TestIdentity"},
		"expected failure did not run":   {log: suiteLog("pass", "TestA=pass"), expected: expected, want: "expected failure did not happen: pkg/runtime TestIdentity"},
		"same name in another package":   {log: strings.ReplaceAll(suiteLog("fail", "TestIdentity=fail"), "pkg/runtime", "pkg/agent"), expected: expected, want: "unexpected failure: pkg/agent TestIdentity"},
		"skipped test":                   {log: suiteLog("pass", "TestA=pass", "TestB=skip"), want: "skipped: pkg/runtime TestB"},
		"skipped subtest":                {log: suiteLog("pass", "TestA/sub=skip", "TestA=pass"), want: "skipped: pkg/runtime TestA/sub"},
		"package without tests":          {log: suiteLog("skip"), want: "no tests: pkg/runtime"},
		"package with no matching tests": {log: suiteLog("pass"), want: "no tests: pkg/runtime"},
		"build failure":                  {log: suiteLog("fail"), want: "no tests: pkg/runtime"},
		"test did not finish":            {log: suiteLog("fail", "TestIdentity=fail", "TestA="), expected: expected, want: "did not finish: pkg/runtime TestA"},
		"package did not finish":         {log: suiteLog("", "TestA=pass"), want: "did not finish: pkg/runtime"},
		"panic during expected failure":  {log: suiteLog("fail", "TestIdentity=fail") + panicked, expected: expected, want: "panic: pkg/runtime"},
		"package fails on its own":       {log: suiteLog("fail", "TestA=pass"), want: "package failed without a failing test: pkg/runtime"},
		"empty log":                      {want: "no tests ran"},
		"malformed log":                  {log: "FAIL\n", want: "line 1"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := checkSuites(strings.NewReader(test.log), test.expected)
			if test.want == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, test.want)
		})
	}
}

func TestReadExpectedFailures(t *testing.T) {
	path := filepath.Join(t.TempDir(), "expected.txt")
	for content, want := range map[string]string{
		"pkg/runtime TestA\npkg/runtime TestB\n": "",
		"":                                       "is empty",
		"pkg/runtime TestA\npkg/runtime TestA\n": "repeats",
		"TestA\n":                                "line 1",
		"pkg/runtime TestA/sub\n":                "line 1",
		"pkg/runtime Test.*\n":                   "line 1",
	} {
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
		_, err := readExpectedFailures(path)
		if want == "" {
			require.NoError(t, err)
		} else {
			require.ErrorContains(t, err, want)
		}
	}
	_, err := readExpectedFailures(path + ".missing")
	require.Error(t, err)
}

func TestCheckReadiness(t *testing.T) {
	identity := []string{"schema_contract_mismatch", "member_not_ready"}
	for name, test := range map[string]struct {
		status  int
		body    string
		reasons []string
		ok      bool
	}{
		"ready":                {200, `{"ready":true}`, nil, true},
		"expected reasons":     {503, `{"ready":false,"reasons":["schema_contract_mismatch","member_not_ready"]}`, identity, true},
		"other order":          {503, `{"ready":false,"reasons":["member_not_ready","schema_contract_mismatch"]}`, identity, true},
		"additional reason":    {503, `{"ready":false,"reasons":["schema_contract_mismatch","member_not_ready","maintenance"]}`, identity, false},
		"missing reason":       {503, `{"ready":false,"reasons":["schema_contract_mismatch"]}`, identity, false},
		"replaced reason":      {503, `{"ready":false,"reasons":["schema_contract_mismatch","member_contract_mismatch"]}`, identity, false},
		"repeated reason":      {503, `{"ready":false,"reasons":["schema_contract_mismatch","schema_contract_mismatch"]}`, identity, false},
		"unexpectedly ready":   {200, `{"ready":true}`, identity, false},
		"unexpectedly blocked": {503, `{"ready":false,"reasons":["schema_contract_mismatch","member_not_ready"]}`, nil, false},
		"reasons with 200":     {200, `{"ready":false,"reasons":["schema_contract_mismatch","member_not_ready"]}`, identity, false},
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				require.Equal(t, "/readyz", r.URL.Path)
				w.WriteHeader(test.status)
				_, _ = w.Write([]byte(test.body))
			}))
			defer server.Close()
			err := checkReadiness(t.Context(), server.URL, test.reasons, 30*time.Millisecond, &bytes.Buffer{})
			require.Equal(t, test.ok, err == nil, "%v", err)
		})
	}
}
