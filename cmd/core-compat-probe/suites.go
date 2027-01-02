package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"
)

const suiteModulePrefix = "github.com/OpenLinker-ai/openlinker-core/"

var expectedFailureLine = regexp.MustCompile(`^(pkg/[a-z0-9_/]+) (Test[A-Za-z0-9_]+)$`)

type suiteEvent struct {
	Action  string
	Package string
	Test    string
	Output  string
}

func checkSuitesCommand(args []string, stdout, stderr io.Writer) error {
	flags := flag.NewFlagSet("check-suites", flag.ContinueOnError)
	flags.SetOutput(stderr)
	logPath := flags.String("log", "", "go test -json output")
	expectedPath := flags.String("expected", "", "file that lists the tests that must fail")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *logPath == "" {
		return errors.New("-log is required")
	}
	var expected []string
	if *expectedPath != "" {
		var err error
		if expected, err = readExpectedFailures(*expectedPath); err != nil {
			return err
		}
	}
	log, err := os.Open(*logPath)
	if err != nil {
		return err
	}
	defer log.Close()
	summary, err := checkSuites(log, expected)
	fmt.Fprintln(stdout, summary)
	return err
}

func readExpectedFailures(path string) ([]string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 {
		return nil, fmt.Errorf("%s is empty", path)
	}
	var expected []string
	for index, line := range strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n") {
		if !expectedFailureLine.MatchString(line) {
			return nil, fmt.Errorf("%s line %d must be a package and one top-level test name", path, index+1)
		}
		if slices.Contains(expected, line) {
			return nil, fmt.Errorf("%s repeats %q", path, line)
		}
		expected = append(expected, line)
	}
	return expected, nil
}

func checkSuites(log io.Reader, expected []string) (string, error) {
	packages := map[string]string{}
	tests := map[string]string{}
	testCount := map[string]int{}
	failedIn := map[string]int{}
	problems := []string{}
	passed, failed, skipped := 0, 0, 0
	lines := bufio.NewScanner(log)
	lines.Buffer(nil, 64<<20)
	for number := 1; lines.Scan(); number++ {
		var event suiteEvent
		if err := json.Unmarshal(lines.Bytes(), &event); err != nil {
			return "", fmt.Errorf("go test output line %d is not JSON: %w", number, err)
		}
		if event.Package == "" {
			continue
		}
		name := strings.TrimPrefix(event.Package, suiteModulePrefix)
		if _, seen := packages[name]; !seen {
			packages[name] = ""
		}
		switch event.Action {
		case "output":
			if strings.HasPrefix(event.Output, "panic: ") {
				problems = append(problems, "panic: "+name)
			}
		case "run":
			tests[name+" "+event.Test] = ""
			testCount[name]++
		case "pass", "fail", "skip":
			if event.Test == "" {
				packages[name] = event.Action
				continue
			}
			key := name + " " + event.Test
			tests[key] = event.Action
			if event.Action == "skip" {
				skipped++
				problems = append(problems, "skipped: "+key)
			}
			if strings.Contains(event.Test, "/") {
				continue
			}
			if event.Action == "pass" {
				passed++
			}
			if event.Action == "fail" {
				failed++
				failedIn[name]++
				if !slices.Contains(expected, key) {
					problems = append(problems, "unexpected failure: "+key)
				}
			}
		}
	}
	if err := lines.Err(); err != nil {
		return "", err
	}
	if passed+failed == 0 {
		problems = append(problems, "no tests ran")
	}
	for name, result := range packages {
		if testCount[name] == 0 {
			problems = append(problems, "no tests: "+name)
		}
		if result == "" {
			problems = append(problems, "did not finish: "+name)
		}
		if result == "fail" && failedIn[name] == 0 {
			problems = append(problems, "package failed without a failing test: "+name)
		}
	}
	for key, result := range tests {
		if result == "" {
			problems = append(problems, "did not finish: "+key)
		}
	}
	for _, key := range expected {
		if tests[key] != "fail" {
			problems = append(problems, "expected failure did not happen: "+key)
		}
	}
	summary := fmt.Sprintf("packages=%d top_level_passed=%d top_level_failed=%d expected_failures=%d skipped=%d",
		len(packages), passed, failed, len(expected), skipped)
	if len(problems) > 0 {
		slices.Sort(problems)
		return summary, errors.New(strings.Join(slices.Compact(problems), "\n"))
	}
	return summary, nil
}

func readinessCommand(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	flags := flag.NewFlagSet("readiness", flag.ContinueOnError)
	flags.SetOutput(stderr)
	api := flags.String("api", "", "Core API origin")
	reasons := flags.String("reasons", "", "comma-separated reasons /readyz must report, no more and no fewer; empty requires a ready API")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *api == "" {
		return errors.New("-api is required")
	}
	var expected []string
	if *reasons != "" {
		expected = strings.Split(*reasons, ",")
	}
	return checkReadiness(ctx, strings.TrimRight(*api, "/"), expected, 30*time.Second, stdout)
}

func checkReadiness(ctx context.Context, api string, expected []string, limit time.Duration, stdout io.Writer) error {
	client := &probeClient{api: api, http: &http.Client{Timeout: 5 * time.Second}}
	wanted := slices.Sorted(slices.Values(expected))
	deadline := time.Now().Add(limit)
	for {
		status, body, err := client.call(ctx, http.MethodGet, "/readyz", nil, nil)
		items, _ := body["reasons"].([]any)
		reasons := make([]string, 0, len(items))
		for _, item := range items {
			reasons = append(reasons, fmt.Sprint(item))
		}
		slices.Sort(reasons)
		ready, _ := body["ready"].(bool)
		if err == nil {
			if len(wanted) == 0 && status == http.StatusOK && ready && len(reasons) == 0 {
				fmt.Fprintln(stdout, "readyz: 200 ready")
				return nil
			}
			if len(wanted) > 0 && status == http.StatusServiceUnavailable && !ready && slices.Equal(reasons, wanted) {
				fmt.Fprintf(stdout, "readyz: 503 %s\n", strings.Join(reasons, ","))
				return nil
			}
		}
		if !time.Now().Before(deadline) {
			return fmt.Errorf("/readyz returned %d ready=%t reasons=%v (%v), want reasons %v", status, ready, reasons, err, wanted)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(min(limit, 250*time.Millisecond)):
		}
	}
}
