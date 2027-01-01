package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const (
	exitOK      = 0
	exitFailure = 1
	exitUsage   = 2
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		usage(stderr)
		return exitUsage
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	var err error
	switch args[0] {
	case "free-port":
		err = freePort(stdout)
	case "create-database":
		err = withDatabaseFlags(args[1:], stderr, func(admin, name string) error { return createDatabase(ctx, admin, name, stdout) })
	case "drop-database":
		err = withDatabaseFlags(args[1:], stderr, func(admin, name string) error { return dropDatabase(ctx, admin, name) })
	case "open-cluster":
		err = withDatabaseURL(args[1:], stderr, func(databaseURL string) error { return openCluster(ctx, databaseURL) })
	case "database-version":
		err = withDatabaseURL(args[1:], stderr, func(databaseURL string) error { return databaseVersion(ctx, databaseURL, stdout) })
	case "check-suites":
		err = checkSuitesCommand(args[1:], stdout, stderr)
	case "readiness":
		err = readinessCommand(ctx, args[1:], stdout, stderr)
	case "ordinary-run":
		err = ordinaryRunCommand(ctx, args[1:], stdout, stderr)
	default:
		usage(stderr)
		return exitUsage
	}
	if errors.Is(err, flag.ErrHelp) {
		return exitUsage
	}
	if err != nil {
		fmt.Fprintf(stderr, "core-compat-probe %s: %v\n", args[0], err)
		return exitFailure
	}
	return exitOK
}

func usage(w io.Writer) {
	fmt.Fprintln(w, "usage: core-compat-probe <free-port|create-database|drop-database|open-cluster|database-version|check-suites|readiness|ordinary-run> [flags]")
}

func withDatabaseFlags(args []string, stderr io.Writer, do func(admin, name string) error) error {
	flags := flag.NewFlagSet("database", flag.ContinueOnError)
	flags.SetOutput(stderr)
	admin := flags.String("admin", "", "administrative PostgreSQL URL")
	name := flags.String("name", "", "database name")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *admin == "" || *name == "" {
		return errors.New("-admin and -name are required")
	}
	return do(*admin, *name)
}

func withDatabaseURL(args []string, stderr io.Writer, do func(databaseURL string) error) error {
	flags := flag.NewFlagSet("database", flag.ContinueOnError)
	flags.SetOutput(stderr)
	databaseURL := flags.String("database", "", "PostgreSQL URL")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *databaseURL == "" {
		return errors.New("-database is required")
	}
	return do(*databaseURL)
}

func freePort(stdout io.Writer) error {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	defer listener.Close()
	_, err = fmt.Fprintln(stdout, listener.Addr().(*net.TCPAddr).Port)
	return err
}

func createDatabase(ctx context.Context, admin, name string, stdout io.Writer) error {
	conn, err := pgx.Connect(ctx, admin)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		return err
	}
	parsed, err := url.Parse(admin)
	if err != nil {
		return err
	}
	parsed.Path = "/" + name
	_, err = fmt.Fprintln(stdout, parsed.String())
	return err
}

func dropDatabase(ctx context.Context, admin, name string) error {
	conn, err := pgx.Connect(ctx, admin)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	_, err = conn.Exec(ctx, "DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)")
	return err
}

func openCluster(ctx context.Context, databaseURL string) error {
	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	tag, err := conn.Exec(ctx, `
UPDATE runtime_cluster_control
SET mode = 'normal', expected_replicas = 1, drain_started_at = NULL, drain_deadline_at = NULL,
    reopened_at = clock_timestamp(), version = version + 1, updated_at = clock_timestamp()
WHERE singleton_id = 1`)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("runtime_cluster_control has %d singleton rows", tag.RowsAffected())
	}
	return nil
}

func databaseVersion(ctx context.Context, databaseURL string, stdout io.Writer) error {
	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	var server string
	var schema int64
	var dirty bool
	if err := conn.QueryRow(ctx, `SELECT current_setting('server_version')`).Scan(&server); err != nil {
		return err
	}
	if err := conn.QueryRow(ctx, `SELECT version::bigint, dirty FROM schema_migrations`).Scan(&schema, &dirty); err != nil {
		return err
	}
	_, err = fmt.Fprintf(stdout, "postgresql=%s core_schema=%d dirty=%t\n", server, schema, dirty)
	return err
}

type probeStep struct {
	Name   string         `json:"name"`
	OK     bool           `json:"ok"`
	Detail map[string]any `json:"detail,omitempty"`
	Error  string         `json:"error,omitempty"`
}

type probeReport struct {
	API        string      `json:"api"`
	StartedAt  string      `json:"started_at"`
	FinishedAt string      `json:"finished_at"`
	OK         bool        `json:"ok"`
	Steps      []probeStep `json:"steps"`
}

func ordinaryRunCommand(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	flags := flag.NewFlagSet("ordinary-run", flag.ContinueOnError)
	flags.SetOutput(stderr)
	api := flags.String("api", "", "Core API origin, for example http://127.0.0.1:8080")
	out := flags.String("out", "", "file that receives the JSON report")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *api == "" || *out == "" {
		return errors.New("-api and -out are required")
	}
	report := ordinaryRun(ctx, strings.TrimRight(*api, "/"))
	encoded, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(*out, append(encoded, '\n'), 0o644); err != nil {
		return err
	}
	for _, step := range report.Steps {
		state := "ok"
		if !step.OK {
			state = "FAILED: " + step.Error
		}
		fmt.Fprintf(stdout, "%-28s %s\n", step.Name, state)
	}
	if !report.OK {
		return errors.New("an ordinary Run did not behave as expected")
	}
	return nil
}

type probeClient struct {
	api   string
	token string
	http  *http.Client
}

func (c *probeClient) call(ctx context.Context, method, path string, body any, headers map[string]string) (int, map[string]any, error) {
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		reader = bytes.NewReader(raw)
	}
	request, err := http.NewRequestWithContext(ctx, method, c.api+path, reader)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		request.Header.Set("Authorization", "Bearer "+c.token)
	}
	for key, value := range headers {
		request.Header.Set(key, value)
	}
	response, err := c.http.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(response.Body, 4<<20))
	if err != nil {
		return response.StatusCode, nil, err
	}
	decoded := map[string]any{}
	if len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, &decoded); err != nil {
			return response.StatusCode, nil, fmt.Errorf("%s %s returned %d with a non-object body: %s", method, path, response.StatusCode, truncateText(string(raw)))
		}
	}
	return response.StatusCode, decoded, nil
}

func (c *probeClient) expect(ctx context.Context, method, path string, body any, headers map[string]string, statuses ...int) (map[string]any, error) {
	status, decoded, err := c.call(ctx, method, path, body, headers)
	if err != nil {
		return nil, err
	}
	for _, accepted := range statuses {
		if status == accepted {
			return decoded, nil
		}
	}
	encoded, _ := json.Marshal(decoded)
	return nil, fmt.Errorf("%s %s returned %d, want %v: %s", method, path, status, statuses, truncateText(string(encoded)))
}

func (c *probeClient) waitForStatus(ctx context.Context, runID string, accepted ...string) (map[string]any, error) {
	deadline := time.Now().Add(90 * time.Second)
	last := ""
	for time.Now().Before(deadline) {
		detail, err := c.expect(ctx, http.MethodGet, "/api/v1/runs/"+runID, nil, nil, http.StatusOK)
		if err != nil {
			return nil, err
		}
		last, _ = detail["status"].(string)
		for _, status := range accepted {
			if last == status {
				return detail, nil
			}
		}
		if last != "running" {
			return detail, fmt.Errorf("Run %s ended as %q, want one of %v", runID, last, accepted)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
	return nil, fmt.Errorf("Run %s stayed %q for 90 seconds, want one of %v", runID, last, accepted)
}

func truncateText(text string) string {
	if len(text) > 600 {
		return text[:600] + "..."
	}
	return text
}

func newAgentStub() *httptest.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/fast", func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Input map[string]any `json:"input"`
		}
		_ = json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&request)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"output": map[string]any{"echo": request.Input["text"]}})
	})
	mux.HandleFunc("/slow", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, io.LimitReader(r.Body, 1<<20))
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Minute):
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"output": map[string]any{"echo": "late"}})
		}
	})
	return httptest.NewServer(mux)
}

func ordinaryRun(ctx context.Context, api string) probeReport {
	report := probeReport{API: api, StartedAt: time.Now().UTC().Format(time.RFC3339)}
	stub := newAgentStub()
	defer stub.Close()
	client := &probeClient{api: api, http: &http.Client{Timeout: 60 * time.Second}}
	suffix := strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
	state := map[string]string{}
	step := func(name string, do func() (map[string]any, error)) bool {
		detail, err := do()
		entry := probeStep{Name: name, OK: err == nil, Detail: detail}
		if err != nil {
			entry.Error = err.Error()
		}
		report.Steps = append(report.Steps, entry)
		return err == nil
	}
	createAgent := func(kind, path string) func() (map[string]any, error) {
		return func() (map[string]any, error) {
			created, err := client.expect(ctx, http.MethodPost, "/api/v1/creator/agents", map[string]any{
				"slug": "compat-" + kind + "-" + suffix, "name": "Compatibility " + kind, "description": "baseline compatibility probe",
				"endpoint_url": stub.URL + path, "tags": []string{"compat"}, "visibility": "private", "connection_mode": "direct_http",
			}, nil, http.StatusCreated)
			if err != nil {
				return nil, err
			}
			id, _ := created["id"].(string)
			if id == "" {
				return nil, errors.New("the created Agent has no id")
			}
			state[kind+"_agent"] = id
			return map[string]any{"agent_id": id}, nil
		}
	}
	startRun := func(key, agent, entry, text string) (map[string]any, error) {
		return client.expect(ctx, http.MethodPost, entry, map[string]any{
			"agent_id": state[agent], "input": map[string]any{"text": text},
		}, map[string]string{"Idempotency-Key": key + "-" + suffix}, http.StatusCreated, http.StatusAccepted, http.StatusOK)
	}
	requireEcho := func(detail map[string]any, text string) error {
		output, _ := detail["output"].(map[string]any)
		if output["echo"] != text {
			return fmt.Errorf("output = %v, want echo %q", detail["output"], text)
		}
		return nil
	}

	ok := step("register", func() (map[string]any, error) {
		registered, err := client.expect(ctx, http.MethodPost, "/api/v1/auth/register", map[string]any{
			"email": "compat-" + suffix + "@example.test", "password": "compat-" + suffix + "-password", "display_name": "Compatibility probe",
		}, nil, http.StatusOK, http.StatusCreated)
		if err != nil {
			return nil, err
		}
		client.token, _ = registered["jwt"].(string)
		if client.token == "" {
			return nil, errors.New("registration returned no session")
		}
		return map[string]any{"user_id": registered["user_id"]}, nil
	}) &&
		step("become creator", func() (map[string]any, error) {
			_, err := client.expect(ctx, http.MethodPost, "/api/v1/me/become-creator", nil, nil, http.StatusOK)
			return nil, err
		}) &&
		step("create endpoint Agent", createAgent("fast", "/fast")) &&
		step("create slow endpoint Agent", createAgent("slow", "/slow")) &&
		step("create asynchronous Run", func() (map[string]any, error) {
			created, err := startRun("async", "fast_agent", "/api/v1/runs", "asynchronous")
			if err != nil {
				return nil, err
			}
			state["async_run"], _ = created["run_id"].(string)
			if state["async_run"] == "" {
				return nil, errors.New("the created Run has no run_id")
			}
			return map[string]any{"run_id": state["async_run"], "status": created["status"]}, nil
		}) &&
		step("Run completes", func() (map[string]any, error) {
			detail, err := client.waitForStatus(ctx, state["async_run"], "success")
			if err != nil {
				return nil, err
			}
			return map[string]any{"status": detail["status"], "dispatch_state": detail["dispatch_state"]}, requireEcho(detail, "asynchronous")
		}) &&
		step("Run events", func() (map[string]any, error) {
			page, err := client.expect(ctx, http.MethodGet, "/api/v1/runs/"+state["async_run"]+"/events", nil, nil, http.StatusOK)
			if err != nil {
				return nil, err
			}
			items, _ := page["items"].([]any)
			types := make([]string, 0, len(items))
			seen := map[string]bool{}
			for _, raw := range items {
				item, _ := raw.(map[string]any)
				eventType, _ := item["event_type"].(string)
				types = append(types, eventType)
				seen[eventType] = true
			}
			if !seen["run.created"] || !seen["run.completed"] {
				return map[string]any{"event_types": types}, errors.New("the event list lacks run.created or run.completed")
			}
			return map[string]any{"event_types": types}, nil
		}) &&
		step("idempotent retry", func() (map[string]any, error) {
			replayed, err := startRun("async", "fast_agent", "/api/v1/runs", "asynchronous")
			if err != nil {
				return nil, err
			}
			if replayed["run_id"] != state["async_run"] {
				return nil, fmt.Errorf("a retry with the same key returned Run %v, want %s", replayed["run_id"], state["async_run"])
			}
			return map[string]any{"run_id": replayed["run_id"]}, nil
		}) &&
		step("synchronous Run", func() (map[string]any, error) {
			finished, err := startRun("sync", "fast_agent", "/api/v1/run", "synchronous")
			if err != nil {
				return nil, err
			}
			if finished["status"] != "success" {
				return map[string]any{"status": finished["status"]}, fmt.Errorf("the synchronous Run ended as %v", finished["status"])
			}
			return map[string]any{"run_id": finished["run_id"], "status": finished["status"]}, requireEcho(finished, "synchronous")
		}) &&
		step("cancel a running Run", func() (map[string]any, error) {
			created, err := startRun("cancel", "slow_agent", "/api/v1/runs", "to be canceled")
			if err != nil {
				return nil, err
			}
			runID, _ := created["run_id"].(string)
			if runID == "" {
				return nil, errors.New("the created Run has no run_id")
			}
			if _, err := client.waitForStatus(ctx, runID, "running"); err != nil {
				return nil, err
			}
			if _, err := client.expect(ctx, http.MethodPost, "/api/v1/runs/"+runID+"/cancel", nil, nil, http.StatusOK, http.StatusAccepted); err != nil {
				return nil, err
			}
			detail, err := client.waitForStatus(ctx, runID, "canceled")
			if err != nil {
				return nil, err
			}
			return map[string]any{"run_id": runID, "status": detail["status"], "cancel_state": detail["cancel_state"]}, nil
		})
	report.OK = ok
	report.FinishedAt = time.Now().UTC().Format(time.RFC3339)
	return report
}
