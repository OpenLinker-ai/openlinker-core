package collaboration_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

type checkLabTarget struct {
	state, branch, head, base, landed, method, outcome, gap string
	attempt                                                 int
}

type checkLabJob struct {
	remote, state            string
	manifest                 reviewJSON
	accepted, started, ended string
	sealed                   bool
}

type checkLab struct {
	worker                                   *collaboration.Handler
	executionNow                             func() (time.Time, error)
	t                                        *testing.T
	mu                                       sync.Mutex
	server                                   *httptest.Server
	registry                                 reviewJSON
	path, install, rule, service, disclosure string
	targets                                  []string
	records                                  map[string]*checkLabTarget
	operations                               map[string]int
	jobs                                     map[string]*checkLabJob
	blocked, resume                          chan struct{}
	block, fault, scopes, revoked            string
}

func checkClock(t time.Time) string {
	return t.UTC().Truncate(time.Microsecond).Format(time.RFC3339Nano)
}

func newCheckLab(t *testing.T) *checkLab {
	t.Helper()
	s := &checkLab{t: t, path: filepath.Join(t.TempDir(), "checks.json"), install: uuid.NewString(), service: uuid.NewString(), rule: uuid.NewString(), disclosure: uuid.NewString(), operations: map[string]int{}, records: map[string]*checkLabTarget{}, jobs: map[string]*checkLabJob{}}
	s.server = httptest.NewServer(http.HandlerFunc(s.serve))
	t.Cleanup(s.server.Close)
	for _, key := range []string{"GITHUB", "IDENTITY", "HOOK", "CREATE", "CUSTODY"} {
		t.Setenv("WORK_CHECK_SECRET_"+key, uuid.NewString())
	}
	t.Setenv("WORK_CHECK_REGISTRY", s.path)
	defs := []reviewJSON{}
	for i := range 3 {
		ref := uuid.NewString()
		s.targets = append(s.targets, ref)
		s.records[ref] = &checkLabTarget{state: "open", branch: "main", head: fmt.Sprintf("%040x", 10+i), base: fmt.Sprintf("%040x", 900+i/2), landed: fmt.Sprintf("%040x", 100+i), outcome: "success", method: "merge", attempt: 1}
		defs = append(defs, reviewJSON{"target_ref": ref, "repository": 101 + i/2, "number": 11 + i, "pull_id": 231 + i, "branch": "main", "alias": fmt.Sprintf("change-%d", i+1)})
	}
	s.registry = reviewJSON{
		"required_quota": 200,
		"installations":  []reviewJSON{{"provider_ref": s.install, "label": "read-only GitHub", "installation": 442, "epoch": 1, "endpoint": s.server.URL, "identity_endpoint": s.server.URL, "authorize_url": s.server.URL + "/authorize", "credential_env": "WORK_CHECK_SECRET_GITHUB", "identity_env": "WORK_CHECK_SECRET_IDENTITY", "webhook_env": "WORK_CHECK_SECRET_HOOK", "targets": defs, "rules": []string{s.rule}, "services": []string{s.service}, "disclosures": []string{s.disclosure}}},
		"rules":          []reviewJSON{{"rule_ref": s.rule, "version": 1, "label": "build and review", "checks": []reviewJSON{{"app": 77, "name": "build"}}, "reviews": 1}},
		"disclosures":    []reviewJSON{{"disclosure_ref": s.disclosure, "version": 1, "label": "verified coverage", "fields": []string{"checkouts", "environment", "suites", "result"}}},
		"services":       []reviewJSON{{"provider_ref": s.service, "version": 1, "label": "isolated regression", "endpoint": s.server.URL, "credential_env": "WORK_CHECK_SECRET_CREATE", "custody_env": "WORK_CHECK_SECRET_CUSTODY", "owner": "owner", "oncall": "duty", "escalation": "team", "payer": "fixture", "isolation": "dedicated", "environment": "ci-v1", "configuration": "stable-1", "suites": []string{"smoke", "api"}, "max_cost": 500, "currency": "USD", "concurrency": 10, "daily": 1000, "queue_seconds": 60, "runtime_seconds": 600, "min_seconds": 0, "verification_seconds": 3600, "retention_seconds": 400 * 86400, "recovery_seconds": 30 * 86400, "permit_seconds": 30, "operations": []string{"create-or-get", "lookup", "seal", "stop", "verify"}, "admission_ref": uuid.NewString(), "create_first_ref": uuid.NewString(), "seal_first_ref": uuid.NewString(), "test_environment": "isolated", "scope": ""}},
	}
	s.save()
	return s
}

func (s *checkLab) save() {
	s.t.Helper()
	b, e := json.Marshal(s.registry)
	require.NoError(s.t, e)
	require.NoError(s.t, os.WriteFile(s.path, b, 0600))
}
func (s *checkLab) external(scope string, endpoint ...string) {
	u := s.server.URL
	if len(endpoint) > 0 {
		u = endpoint[0]
	}
	s.registry["proof_sources"] = []reviewJSON{{"scope": scope, "endpoint": u, "credential_env": "WORK_CHECK_SECRET_SYNTHETIC_PROOF_TOKEN"}}
	s.registry["services"].([]reviewJSON)[0]["scope"] = scope
	s.save()
}
func (s *checkLab) set(i int, f func(*checkLabTarget)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f(s.records[s.targets[i]])
}
func (s *checkLab) merge() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.records {
		r.state = "merged"
	}
}
func (s *checkLab) result(outcome string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, j := range s.jobs {
		if j.state == "running" {
			now, err := s.executionNow()
			require.NoError(s.t, err)
			j.state = outcome
			j.started = j.accepted
			j.ended = checkClock(now)
			if outcome == "canceled" {
				j.started = ""
			}
		}
	}
}
func (s *checkLab) succeed() { s.result("passed") }
func (s *checkLab) change(fault string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fault = fault
}
func (s *checkLab) count(operation string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.operations[operation]
}
func (s *checkLab) blockAt(path string) (<-chan struct{}, func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.block = path
	s.blocked = make(chan struct{})
	s.resume = make(chan struct{})
	var once sync.Once
	gate := s.resume
	release := func() { once.Do(func() { close(gate) }) }
	s.t.Cleanup(release)
	return s.blocked, release
}
func (s *checkLab) serve(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	s.mu.Lock()
	s.operations[path]++
	if path == s.block {
		blocked, resume := s.blocked, s.resume
		s.block = ""
		s.mu.Unlock()
		close(blocked)
		select {
		case <-resume:
		case <-r.Context().Done():
			return
		}
		s.mu.Lock()
	}
	defer s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	reply := func(v any) { _ = json.NewEncoder(w).Encode(v) }
	key := "GITHUB"
	if strings.HasPrefix(path, "/v1/identity/") {
		key = "IDENTITY"
	} else if path == "/v1/create-or-get" {
		key = "CREATE"
	} else if strings.HasPrefix(path, "/v1/") {
		key = "CUSTODY"
	}
	if r.Header.Get("Authorization") != "Bearer "+os.Getenv("WORK_CHECK_SECRET_"+key) {
		w.WriteHeader(403)
		return
	}
	if key == "GITHUB" {
		if r.Method != "GET" {
			w.WriteHeader(405)
			return
		}
		s.github(w, r, reply)
		return
	}
	var in reviewJSON
	if r.Method != "POST" || json.NewDecoder(r.Body).Decode(&in) != nil {
		w.WriteHeader(400)
		return
	}
	if key == "IDENTITY" {
		if path == "/v1/identity/landing" {
			for i, ref := range s.targets {
				record := s.records[ref]
				if checkLabSequence(in["pull_id"]) == 231+i {
					reply(reviewJSON{"installation": 442, "pull_id": 231 + i, "repository": 101 + i/2, "method": record.method, "head": record.head, "merge_commit": record.landed, "branch": record.branch, "verified": s.fault != "unverified_merge"})
					return
				}
			}
			w.WriteHeader(404)
			return
		}
		if path == "/v1/identity/confirm" && in["code"] != "accepted" || s.fault == "identity_denied" {
			w.WriteHeader(403)
			return
		}
		actor, _ := in["actor_ref"].(string)
		if s.fault == "different_actor" {
			actor = uuid.NewString()
		}
		grants := []reviewJSON{}
		for _, ref := range s.targets {
			purposes := []string{"read", "configure", "disclose", "execute", "checkout", "charge", "inspect"}
			if s.scopes == "read" {
				purposes = []string{"read"}
			}
			if s.scopes == "configure" {
				purposes = []string{"read", "configure", "disclose"}
			}
			if s.revoked == ref {
				continue
			}
			grants = append(grants, reviewJSON{"target_ref": ref, "purposes": purposes})
		}
		reply(reviewJSON{"actor_ref": actor, "link_ref": in["link_ref"], "installation": 442, "subject": "external-" + actor, "credential_ref": "managed-" + actor, "scope_epoch": 1, "evidence_ref": "confirmation-" + actor, "expires_at": checkClock(time.Now().Add(7 * 24 * time.Hour)), "resources": grants})
		return
	}
	s.execution(w, path, in, reply)
}

func checkLabReviewer(id int) reviewJSON {
	return reviewJSON{"id": id, "login": fmt.Sprintf("fixture-%d", id), "type": "User"}
}

func (s *checkLab) github(w http.ResponseWriter, r *http.Request, reply func(any)) {
	path := r.URL.Path
	if s.fault == "limited" {
		w.Header().Set("Retry-After", "15")
		w.WriteHeader(429)
		return
	}
	if path == "/installation/repositories" {
		reply(reviewJSON{"total_count": 2, "repositories": []reviewJSON{{"id": 101, "full_name": "fixtures/alpha"}, {"id": 102, "full_name": "fixtures/beta"}}})
		return
	}
	for i, ref := range s.targets {
		rec := s.records[ref]
		repo := 101 + i/2
		name := "fixtures/alpha"
		if i == 2 {
			name = "fixtures/beta"
		}
		if s.fault == "rename" {
			name += "-renamed"
		}
		if path == fmt.Sprintf("/repositories/%d", repo) {
			reply(reviewJSON{"id": repo, "full_name": name})
			return
		}
		stem := "/repos/" + name
		permissions := stem + "/collaborators/fixture-"
		if strings.HasPrefix(path, permissions) && strings.HasSuffix(path, "/permission") {
			user, err := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(path, permissions), "/permission"))
			if err != nil || user != 12 && (user < 20 || user >= 120) {
				w.WriteHeader(404)
				return
			}
			reply(reviewJSON{"permission": "write", "role_name": "maintain", "user": checkLabReviewer(user)})
			return
		}
		pr := fmt.Sprintf("%s/pulls/%d", stem, 11+i)
		switch path {
		case pr:
			merged := rec.state == "merged"
			state := "open"
			if merged || rec.state == "closed_unmerged" {
				state = "closed"
			}
			var mergedAt, landing any
			if merged {
				mergedAt = "2026-01-01T01:00:00Z"
				landing = rec.landed
			} else {
				landing = fmt.Sprintf("%040x", 700+i)
			}
			reply(reviewJSON{"id": 231 + i, "number": 11 + i, "state": state, "draft": rec.state == "draft", "merged": merged, "merged_at": mergedAt, "merge_commit_sha": landing, "user": reviewJSON{"id": 1}, "head": reviewJSON{"sha": rec.head}, "base": reviewJSON{"ref": rec.branch, "sha": rec.base, "repo": reviewJSON{"id": repo}}})
			return
		case pr + "/reviews":
			if rec.gap == "late_rejection" {
				if r.URL.Query().Get("page") == "1" {
					var reviews []reviewJSON
					for n := range 100 {
						reviews = append(reviews, reviewJSON{"id": 200 + n, "state": "APPROVED", "user": checkLabReviewer(20 + n), "submitted_at": "2026-01-01T00:50:00Z", "commit_id": rec.head})
					}
					w.Header().Set("Link", `</next>; rel="next"`)
					reply(reviews)
				} else {
					reply([]reviewJSON{{"id": 300, "state": "CHANGES_REQUESTED", "user": checkLabReviewer(20), "submitted_at": "2026-01-01T00:52:00Z", "commit_id": rec.head}})
				}
				return
			}
			if rec.gap == "reviews" {
				reply([]any{})
				return
			}
			reply([]reviewJSON{{"id": 991, "commit_id": rec.head, "state": "APPROVED", "submitted_at": "2026-01-01T00:50:00Z", "user": checkLabReviewer(12)}})
			return
		case stem + "/commits/" + rec.head + "/check-runs":
			runs := []reviewJSON{}
			for j := rec.attempt; j > 0; j-- {
				app, head, outcome := 77, rec.head, "success"
				if rec.gap == "app" {
					app = 78
				}
				if rec.gap == "head" {
					head = rec.base
				}
				if j == rec.attempt {
					outcome = rec.outcome
				}
				status := "completed"
				if outcome == "pending" {
					status = "in_progress"
				}
				runs = append(runs, reviewJSON{"id": 2200 + j, "app": reviewJSON{"id": app}, "name": "build", "head_sha": head, "status": status, "conclusion": outcome, "started_at": fmt.Sprintf("2026-01-01T00:%02d:00Z", j), "completed_at": fmt.Sprintf("2026-01-01T00:%02d:30Z", j)})
			}
			if rec.gap == "two_pages" {
				if r.URL.Query().Get("page") == "1" {
					for n := range 99 {
						runs = append(runs, reviewJSON{"id": 500 + n, "app": reviewJSON{"id": 77}, "name": "other"})
					}
					w.Header().Set("Link", `</next>; rel="next"`)
				} else {
					runs[0]["id"] = 2301
					runs[0]["started_at"] = "2026-01-01T00:12:00Z"
					runs[0]["completed_at"] = "2026-01-01T00:13:00Z"
					runs[0]["conclusion"] = "failure"
				}
				reply(reviewJSON{"total_count": 101, "check_runs": runs})
				return
			}
			if rec.gap == "unknown_app" || rec.gap == "same_start" {
				other := reviewJSON{"id": 2301, "app": reviewJSON{"id": 77}, "name": "build", "head_sha": rec.head, "status": "completed", "conclusion": "failure", "started_at": runs[0]["started_at"], "completed_at": runs[0]["completed_at"]}
				if rec.gap == "unknown_app" {
					delete(other, "app")
				}
				runs = append(runs, other)
			}
			count := len(runs)
			if rec.gap == "page" {
				count++
			}
			reply(reviewJSON{"total_count": count, "check_runs": runs})
			return
		case stem + "/branches/main":
			reply(reviewJSON{"name": "main", "commit": reviewJSON{"sha": rec.base}})
			return
		case stem + "/commits/" + rec.landed:
			parents := []reviewJSON{{"sha": fmt.Sprintf("%040x", 30+i)}, {"sha": rec.head}}
			if rec.method != "merge" {
				parents = parents[:1]
			}
			reply(reviewJSON{"sha": rec.landed, "parents": parents})
			return
		}
		if strings.HasPrefix(path, stem+"/compare/") {
			pair := strings.Split(strings.TrimPrefix(path, stem+"/compare/"), "...")
			if len(pair) != 2 {
				w.WriteHeader(400)
				return
			}
			state := "ahead"
			if pair[0] == pair[1] {
				state = "identical"
			}
			if s.fault == "force_push" || rec.gap == "unreachable" {
				state = "diverged"
			}
			reply(reviewJSON{"status": state, "base_commit": reviewJSON{"sha": pair[0]}, "merge_base_commit": reviewJSON{"sha": pair[0]}, "ahead_by": 5})
			return
		}
	}
	w.WriteHeader(404)
}

func (s *checkLab) execution(w http.ResponseWriter, path string, in reviewJSON, reply func(any)) {
	key, _ := in["business_key"].(string)
	if key == "" {
		w.WriteHeader(400)
		return
	}
	now, err := s.executionNow()
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	job := s.jobs[key]
	switch path {
	case "/v1/create-or-get":
		if job != nil && job.sealed {
			w.WriteHeader(409)
			return
		}
		if job == nil {
			if s.fault == "dropped_create" {
				w.WriteHeader(504)
				return
			}
			manifest, _ := in["manifest"].(reviewJSON)
			until, _ := time.Parse(time.RFC3339Nano, fmt.Sprint(in["permit_until"]))
			if manifest == nil || in["permit_ref"] == nil || !now.Before(until) {
				w.WriteHeader(400)
				return
			}
			job = &checkLabJob{state: "running", accepted: checkClock(now), remote: uuid.NewString(), manifest: manifest}
			s.jobs[key] = job
		} else if fmt.Sprint(in["manifest"]) != fmt.Sprint(job.manifest) {
			w.WriteHeader(409)
			return
		}
		if s.fault == "lost_create" {
			w.WriteHeader(504)
			return
		}
	case "/v1/seal":
		if job == nil {
			job = &checkLabJob{state: "sealed_empty"}
			s.jobs[key] = job
		}
		job.sealed = true
	case "/v1/stop":
		if job == nil || in["remote_ref"] != job.remote {
			w.WriteHeader(409)
			return
		}
		if s.fault == "stop_pending" {
			reply(reviewJSON{"status": "stop_pending", "business_key": key})
			return
		}
		if job.state == "running" {
			job.state = "canceled"
			job.ended = checkClock(now)
		}
	case "/v1/lookup", "/v1/verify":
		if s.fault == "lookup_failed" {
			w.WriteHeader(503)
			return
		}
		if s.fault == "missing" {
			job = nil
		}
	default:
		w.WriteHeader(404)
		return
	}
	if job == nil {
		reply(reviewJSON{"business_key": key, "status": "missing"})
		return
	}
	out := reviewJSON{"business_key": key, "status": job.state, "remote_ref": job.remote, "accepted_at": job.accepted, "started_at": job.started, "ended_at": job.ended, "sealed": job.sealed}
	if path == "/v1/verify" {
		if job.state == "canceled" && job.started == "" && s.fault != "not_started_with_results" {
			out["cost"] = 0
			reply(out)
			return
		}
		suites := []reviewJSON{}
		for _, suite := range []string{"api", "smoke"} {
			suites = append(suites, reviewJSON{"id": suite, "result": "passed"})
		}
		if job.state == "code_failed" {
			suites[0]["result"] = "failed"
		}
		if s.fault == "missing_suite" {
			suites = suites[:1]
		}
		if s.fault == "extra_suite" {
			suites = append(suites, reviewJSON{"id": "unapproved", "result": "passed"})
		}
		if s.fault == "duplicate_suite" {
			suites[0]["id"] = "smoke"
		}
		if s.fault == "skipped" {
			suites[0]["result"] = "skipped"
		}
		out["suites"], out["clean"], out["cost"] = suites, s.fault != "dirty", 12
		for _, field := range []string{"configuration", "environment", "checkouts"} {
			out[field] = job.manifest[field]
		}
		if s.fault == "environment" {
			out["environment"] = "different"
		}
		if s.fault == "configuration" {
			out["configuration"] = "other"
		}
		if s.fault == "checkout" {
			out["checkouts"] = []any{}
		}
		if s.fault == "future" {
			out["ended_at"] = checkClock(now.Add(time.Hour))
		}
		if s.fault == "contradict" {
			out["remote_ref"] = uuid.NewString()
		}
	}
	reply(out)
}

func (s *checkLab) coordination(planning any, n int) reviewJSON {
	windows := []reviewJSON{}
	for range n {
		windows = append(windows, reviewJSON{"start": checkClock(time.Now().Add(-time.Minute)), "end": checkClock(time.Now().Add(12 * time.Hour))})
	}
	return reviewJSON{"planning_ref": planning, "source_count": n, "windows": windows, "margin_seconds": 3600, "acknowledged": true}
}
func (s *checkLab) policy(connection string, n int) reviewJSON {
	return reviewJSON{"connection_ref": connection, "targets": s.targets, "rule_ref": s.rule, "provider_ref": s.service, "disclosure_ref": s.disclosure, "coordination": s.coordination(nil, n)}
}
func (s *checkLab) linkPost(p *reviewProbe, who, path string, body reviewJSON, want int) reviewJSON {
	p.t.Helper()
	return p.check(path, p.exchange(0, who, "/connection-links"+path, "", "", body), want)
}
func (s *checkLab) link(p *reviewProbe, who string) (string, reviewJSON) {
	p.t.Helper()
	out := s.linkPost(p, who, "", reviewJSON{"provider_ref": s.install, "intent_id": uuid.NewString()}, 201)
	u, e := url.Parse(out["authorization_url"].(string))
	require.NoError(p.t, e)
	require.Equal(p.t, s.server.URL+"/authorize", u.Scheme+"://"+u.Host+u.Path)
	require.NotEmpty(p.t, u.Query().Get("state"))
	return "/" + out["link_ref"].(string) + "/confirm", reviewJSON{"state": u.Query().Get("state"), "code": "accepted"}
}
func (s *checkLab) connect(p *reviewProbe, who string) string {
	p.t.Helper()
	if s.worker == nil {
		s.attachWorker(p)
	}
	path, in := s.link(p, who)
	return s.linkPost(p, who, path, in, 200)["connection_ref"].(string)
}
func (s *checkLab) attachWorker(p *reviewProbe) {
	p.t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.executionNow = func() (time.Time, error) {
		ctx, cancel := context.WithTimeout(p.t.Context(), 2*time.Second)
		defer cancel()
		var now time.Time
		err := p.pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now)
		return now, err
	}
	s.worker = newCheckWorker(p)
}
func newCheckWorker(p *reviewProbe) *collaboration.Handler {
	p.t.Helper()
	h := collaboration.NewHandler(p.pool, p.cfg, nil)
	require.NoError(p.t, h.Prepare(p.t.Context()))
	ctx, stop := context.WithCancel(p.t.Context())
	h.Start(ctx)
	p.t.Cleanup(func() {
		stop()
		end, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, e := p.pool.Exec(end, "UPDATE work_next_instances SET retired_at=clock_timestamp() WHERE instance_id=$1 AND retired_at IS NULL", h.NextInstanceID())
		require.NoError(p.t, e)
	})
	return h
}
func (s *checkLab) revoke(p *reviewProbe, who, connection string) {
	p.t.Helper()
	s.linkPost(p, who, "/"+connection+"/disconnect", reviewJSON{"version": 1}, 200)
}
func (s *checkLab) drain(p *reviewProbe) {
	p.t.Helper()
	p.exec("UPDATE work_regression_runs SET next_check_at=clock_timestamp() WHERE provider_ref=$1 AND cleared_at IS NULL", s.service)
	require.NoError(p.t, s.pump(p))
	ctx, cancel := context.WithTimeout(p.t.Context(), 6*time.Second)
	defer cancel()
	for {
		var leased bool
		err := p.pool.QueryRow(ctx, "SELECT EXISTS(SELECT FROM work_regression_runs WHERE provider_ref=$1 AND cleared_at IS NULL AND lease_until IS NOT NULL)", s.service).Scan(&leased)
		require.NoError(p.t, err)
		if !leased {
			return
		}
		select {
		case <-ctx.Done():
			p.t.Fatal("provider reconciliation did not release its lease")
		case <-time.After(10 * time.Millisecond):
		}
	}
}
func (s *checkLab) pump(p *reviewProbe) error {
	return s.worker.ReconcileChecks(p.t.Context(), 100)
}
func (s *checkLab) hook(p *reviewProbe, connection, delivery string, index int, event string, signed bool) int {
	return s.hookAt(p, 0, connection, delivery, index, event, signed)
}
func (s *checkLab) hookAt(p *reviewProbe, instance int, connection, delivery string, index int, event string, signed bool) int {
	p.t.Helper()
	payload := reviewJSON{"action": "synchronize", "installation": reviewJSON{"id": 442}, "repository": reviewJSON{"id": 101 + index/2}, "pull_request": reviewJSON{"number": 11 + index, "id": 231 + index}, "number": 11 + index}
	if event == "check_suite" {
		delete(payload, "pull_request")
		payload["check_suite"] = reviewJSON{"id": 1651, "pull_requests": []any{}}
	}
	raw, e := json.Marshal(payload)
	require.NoError(p.t, e)
	req, e := http.NewRequest(http.MethodPost, p.api[instance].URL+"/api/v1/connection-links/"+connection+"/events", bytes.NewReader(raw))
	require.NoError(p.t, e)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-GitHub-Event", event)
	req.Header.Set("X-GitHub-Delivery", delivery)
	if signed {
		mac := hmac.New(sha256.New, []byte(os.Getenv("WORK_CHECK_SECRET_HOOK")))
		_, _ = mac.Write(raw)
		req.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	}
	res, e := p.api[instance].Client().Do(req)
	require.NoError(p.t, e)
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, res.Body)
	return res.StatusCode
}
func checkLabSequence(v any) int { n, _ := strconv.Atoi(fmt.Sprint(v)); return n }
