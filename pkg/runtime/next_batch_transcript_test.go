package runtime_test

import (
	"regexp"
	"strings"
	"testing"
)

var batchPassLine = regexp.MustCompile("^--- PASS: TestNextProductionHost \\([0-9]+\\.[0-9]+s\\)$")
var batchDrainLine = regexp.MustCompile("^\\s+next_host_test\\.go:[0-9]+: acknowledged RuntimeDrainTimeoutError after 15s$")

func validBatchTranscript(output []byte, pending bool) bool {
	lines := strings.Split(strings.TrimSuffix(string(output), "\n"), "\n")
	n := len(lines)
	if n < 3 || lines[0] != "=== RUN   TestNextProductionHost" || !batchPassLine.MatchString(lines[n-2]) || lines[n-1] != "PASS" {
		return false
	}
	drains := 0
	for _, line := range lines[1 : n-2] {
		if batchDrainLine.MatchString(line) {
			drains++
			continue
		}
		if strings.Contains(line, "acknowledged RuntimeDrainTimeoutError") || strings.Contains(line, "WARNING: DATA RACE") ||
			strings.Contains(line, "--- FAIL:") || strings.Contains(line, "--- SKIP:") || strings.Contains(line, "--- PASS:") ||
			strings.Contains(line, "=== RUN") || strings.TrimSpace(line) == "PASS" || strings.TrimSpace(line) == "FAIL" {
			return false
		}
	}
	return drains == 0 && !pending || drains == 1 && pending
}

func batchHostTranscript(t *testing.T, role, receipt string, pending bool, output []byte) {
	t.Helper()
	if !validBatchTranscript(output, pending) {
		t.Errorf("%s TestNextProductionHost did not yield a complete passing transcript", role)
		return
	}
	t.Logf("verified_host=TestNextProductionHost role=%s receipt=%s pending=%t", role, receipt, pending)
}

func TestBatchChildTranscript(t *testing.T) {
	const start = "=== RUN   TestNextProductionHost\n"
	const drain = "    next_host_test.go:54: acknowledged RuntimeDrainTimeoutError after 15s\n"
	const end = "--- PASS: TestNextProductionHost (16.22s)\nPASS\n"
	if !validBatchTranscript([]byte(start+end), false) || !validBatchTranscript([]byte(start+drain+end), true) {
		t.Fatal("valid host transcript was rejected")
	}
	for _, output := range []string{
		"", "PASS\n", start + end + "PASS\n", start + start + end, end + start, start + drain + end,
		start + "--- SKIP: TestNextProductionHost (0.00s)\n" + end,
		start + "--- FAIL: TestNextProductionHost (0.00s)\n" + end,
		start + "WARNING: DATA RACE\n" + end,
		start + strings.Replace(end, "16.22", "wrong", 1),
		strings.ReplaceAll(start+end, "ProductionHost", "FakeHost"),
		"    helper.go:7: " + start + end,
		start + end + "late output\n",
	} {
		if validBatchTranscript([]byte(output), false) {
			t.Fatal("incomplete or unrelated child reported success")
		}
	}
	for _, output := range []string{start + end, start + drain + drain + end, start + strings.ReplaceAll(drain, "15s", "14s") + end, drain + start + end} {
		if validBatchTranscript([]byte(output), true) {
			t.Fatal("missing or unrelated bounded drain")
		}
	}
}
