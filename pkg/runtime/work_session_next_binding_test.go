package runtime_test

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/stretchr/testify/require"
)

func nativeEnrollmentLine(data string) (string, bool) {
	var registration string
	for _, line := range strings.Split(data, "\n") {
		value, ok := strings.CutPrefix(line, "native_enrollment=")
		if !ok {
			continue
		}
		if registration != "" || value == "" {
			return "", false
		}
		registration = value
	}
	return runtime.NativeIsolationBinding([]string{"native_isolation.v1", registration})
}

func TestWorkSessionNextNativeEnrollmentReceipt(t *testing.T) {
	valid := "native_binding.v1." + strings.Repeat("c", 64)
	record := "native_enrollment=" + valid + "\n"
	for _, v := range []string{"", valid, record + record, record + "native_enrollment=x", record + "native_enrollment=", strings.ToUpper(record), strings.ReplaceAll(record, "cc", "00")} {
		_, ok := nativeEnrollmentLine(v)
		require.False(t, ok)
	}
	b, ok := nativeEnrollmentLine(record + "PASS\n")
	require.True(t, ok)
	require.Equal(t, valid, b)
}

func nativeFixtureBinding(t *testing.T, host, provider, role, providerURL string) string {
	t.Helper()
	host = strings.ToLower(host)
	require.Contains(t, []string{"node", "plugin"}, host)
	require.Contains(t, []string{"codex", "claude"}, provider)
	require.Contains(t, []string{"session", "child"}, role)
	path := os.Getenv("OPENLINKER_TEST_NEXT_" + strings.ToUpper(host))
	key := "OPENLINKER_TEST_NATIVE_" + strings.ToUpper(provider) + "_EXECUTABLE"
	require.True(t, filepath.IsAbs(path) && filepath.IsAbs(os.Getenv(key)), "missing independent offline native enrollment inputs")
	req, err := json.Marshal(map[string]string{"Provider": provider, "Role": role, "ProviderURL": providerURL})
	require.NoError(t, err)
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, path, "-test.run=^TestNextProductionHost$", "-test.timeout=25s")
	command.Dir = dir
	command.Env = []string{"HOME=" + dir, "TMPDIR=" + dir, "PATH=" + os.Getenv("PATH"), "OPENLINKER_TEST_NATIVE_ENROLLMENT=" + host, "OPENLINKER_TEST_NEXT_HOST=1", key + "=" + os.Getenv(key)}
	command.Stdin = strings.NewReader(string(req))
	data, err := command.Output()
	require.NoError(t, err, "preauthorizing the native operator failed")
	approval, ok := nativeEnrollmentLine(string(data))
	require.True(t, ok, "no unique operator receipt")
	return approval
}
