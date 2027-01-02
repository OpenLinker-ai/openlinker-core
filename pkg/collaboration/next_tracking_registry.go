package collaboration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
)

type checkCatalog struct {
	installations, targets, rules, services, disclosures map[string]M
	proofSources                                         map[string]M
	quota                                                int64
}

var checkSecretName = regexp.MustCompile("^WORK_CHECK_SECRET_[A-Z0-9_]{1,100}$")
var checkGitName = regexp.MustCompile("^[A-Za-z0-9_.-]{1,100}/[A-Za-z0-9_.-]{1,100}$")
var checkSHA = regexp.MustCompile("^[0-9a-f]{40}$")

func checkSubset(m M, keys ...string) M {
	out := M{}
	for _, k := range keys {
		if v, ok := m[k]; ok {
			out[k] = v
		}
	}
	return out
}

func checkIDs(a []any, maxCount int) ([]string, bool) {
	values := make([]string, 0, len(a))
	if len(a) == 0 || len(a) > maxCount {
		return nil, false
	}
	for _, v := range a {
		s, _ := v.(string)
		if !isID(s) || slices.Contains(values, s) {
			return nil, false
		}
		values = append(values, s)
	}
	return values, true
}
func checkContains(in M, key, value string) bool {
	for _, v := range list(in, key) {
		if s, ok := v.(string); ok && s == value {
			return true
		}
	}
	return false
}

func checkSecret(m M, key string) string {
	name := str(m, key)
	if !checkSecretName.MatchString(name) {
		return ""
	}
	val := os.Getenv(name)
	if len(val) < 16 || len(val) > 8192 || strings.ContainsAny(val, "\n\r\x00") {
		return ""
	}
	return val
}

func checkURL(cfg *config.Config, raw string) bool {
	u, e := url.Parse(raw)
	if e != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.ForceQuery || u.Opaque != "" || strings.HasSuffix(raw, "/") || strings.Contains(u.Path, "..") {
		return false
	}
	return u.Scheme == "https" || cfg.AllowLocalHTTPEndpoints && u.Scheme == "http" && (u.Hostname() == "127.0.0.1" || u.Hostname() == "::1")
}

func checkCatalogLoad(cfg *config.Config) (*checkCatalog, error) {
	cat := &checkCatalog{installations: map[string]M{}, targets: map[string]M{}, rules: map[string]M{}, services: map[string]M{}, disclosures: map[string]M{}, proofSources: map[string]M{}}
	if cfg == nil || cfg.WorkCheckRegistry == "" {
		return cat, nil
	}
	unavailable := fail(503, "check_registry_unavailable")
	file, e := os.Open(cfg.WorkCheckRegistry)
	if e != nil {
		return nil, unavailable
	}
	defer file.Close()
	stat, e := file.Stat()
	if e != nil || !stat.Mode().IsRegular() || stat.Mode().Perm()&0022 != 0 || stat.Size() > maxJSON {
		return nil, unavailable
	}
	raw, e := io.ReadAll(io.LimitReader(file, maxJSON+1))
	if e != nil {
		return nil, unavailable
	}
	in, e := decodeObject(raw)
	if e != nil {
		return nil, unavailable
	}
	cat.quota = num(in, "required_quota")
	for _, value := range list(in, "proof_sources") {
		source, _ := value.(M)
		scope := str(source, "scope")
		if !opaquePattern.MatchString(scope) || cat.proofSources[scope] != nil || !checkURL(cfg, str(source, "endpoint")) || !checkSecretName.MatchString(str(source, "credential_env")) {
			return nil, unavailable
		}
		cat.proofSources[scope] = source
	}
	for _, raw := range list(in, "rules") {
		rule, _ := raw.(M)
		key := str(rule, "rule_ref")
		if !isID(key) || cat.rules[key] != nil || num(rule, "version") < 1 || !validText(str(rule, "label"), 100) || num(rule, "reviews") < 0 || num(rule, "reviews") > 10 || len(list(rule, "checks")) < 1 || len(list(rule, "checks")) > 32 {
			return nil, unavailable
		}
		seen := map[string]bool{}
		for _, r := range list(rule, "checks") {
			x, _ := r.(M)
			k := string(canonical(x))
			if !exact(x, "app", "name") || num(x, "app") < 1 || !validText(str(x, "name"), 150) || seen[k] {
				return nil, unavailable
			}
			seen[k] = true
		}
		cat.rules[key] = rule
	}
	for _, raw := range list(in, "disclosures") {
		d, _ := raw.(M)
		key := str(d, "disclosure_ref")
		if !isID(key) || cat.disclosures[key] != nil || num(d, "version") < 1 || !validText(str(d, "label"), 100) {
			return nil, unavailable
		}
		for _, k := range []string{"checkouts", "environment", "suites", "result"} {
			if !checkContains(d, "fields", k) {
				return nil, unavailable
			}
		}
		if len(list(d, "fields")) != 4 {
			return nil, unavailable
		}
		cat.disclosures[key] = d
	}
	for _, raw := range list(in, "services") {
		svc, _ := raw.(M)
		key := str(svc, "provider_ref")
		if !isID(key) || cat.services[key] != nil || !checkURL(cfg, str(svc, "endpoint")) {
			return nil, unavailable
		}
		cat.services[key] = svc
	}
	for _, raw := range list(in, "installations") {
		inst, _ := raw.(M)
		key := str(inst, "provider_ref")
		if !isID(key) || cat.installations[key] != nil || num(inst, "installation") < 1 || num(inst, "epoch") < 1 || !validText(str(inst, "label"), 100) {
			return nil, unavailable
		}
		for _, name := range []string{"endpoint", "identity_endpoint", "authorize_url"} {
			if !checkURL(cfg, str(inst, name)) {
				return nil, unavailable
			}
		}
		if len(list(inst, "targets")) < 1 || len(list(inst, "targets")) > 500 {
			return nil, unavailable
		}
		for _, r := range list(inst, "targets") {
			x, _ := r.(M)
			id := str(x, "target_ref")
			if !isID(id) || cat.targets[id] != nil || num(x, "repository") < 1 || num(x, "number") < 1 || num(x, "pull_id") < 1 || !validText(str(x, "alias"), 100) || !validText(str(x, "branch"), 200) || strings.Contains(str(x, "branch"), "..") {
				return nil, unavailable
			}
			x["provider_ref"] = key
			cat.targets[id] = x
		}
		cat.installations[key] = inst
	}
	return cat, nil
}

func (cat *checkCatalog) checkServiceAdmitted(svc M) bool {
	if svc == nil || num(svc, "version") < 1 || checkSecret(svc, "credential_env") == "" || checkSecret(svc, "custody_env") == "" || checkSecret(svc, "credential_env") == checkSecret(svc, "custody_env") {
		return false
	}
	for _, key := range []string{"label", "owner", "oncall", "escalation", "payer", "isolation", "environment", "configuration", "currency", "test_environment"} {
		if !validText(str(svc, key), 120) {
			return false
		}
	}
	for _, key := range []string{"admission_ref", "create_first_ref", "seal_first_ref"} {
		if !isID(str(svc, key)) {
			return false
		}
	}
	if str(svc, "create_first_ref") == str(svc, "seal_first_ref") || str(svc, "admission_ref") == str(svc, "create_first_ref") || str(svc, "admission_ref") == str(svc, "seal_first_ref") {
		return false
	}
	if raw, hasScope := svc["scope"]; hasScope {
		scope, ok := raw.(string)
		if !ok || scope != "" && (!opaquePattern.MatchString(scope) || checkSecret(cat.proofSources[scope], "credential_env") == "") {
			return false
		}
	}
	if len(list(svc, "operations")) != 5 {
		return false
	}
	for _, operation := range []string{"create-or-get", "lookup", "seal", "stop", "verify"} {
		if !checkContains(svc, "operations", operation) {
			return false
		}
	}
	for _, key := range []string{"concurrency", "daily", "runtime_seconds", "verification_seconds", "retention_seconds", "recovery_seconds", "permit_seconds"} {
		if num(svc, key) < 1 || num(svc, key) > 10*365*86400 {
			return false
		}
	}
	if num(svc, "max_cost") < 0 || num(svc, "permit_seconds") > 120 || num(svc, "queue_seconds") < 0 || num(svc, "runtime_seconds")+num(svc, "queue_seconds") >= 86400 || num(svc, "min_seconds") < 0 || num(svc, "min_seconds") > num(svc, "runtime_seconds") || num(svc, "retention_seconds") < num(svc, "recovery_seconds")+num(svc, "queue_seconds")+num(svc, "permit_seconds")+num(svc, "verification_seconds") {
		return false
	}
	seen := map[string]bool{}
	for _, v := range list(svc, "suites") {
		s, _ := v.(string)
		if !opaquePattern.MatchString(s) || seen[s] {
			return false
		}
		seen[s] = true
	}
	return len(seen) > 0 && len(seen) <= 100
}

func checkCompletion(svc M, now time.Time) (time.Time, time.Time) {
	return now.Add(time.Duration(num(svc, "min_seconds")) * time.Second), now.Add(time.Duration(num(svc, "runtime_seconds")+num(svc, "queue_seconds")) * time.Second)
}
func checkPublicService(svc M, now time.Time) M {
	svc = checkSubset(svc, "provider_ref", "label", "environment", "suites", "max_cost", "currency", "payer", "runtime_seconds", "queue_seconds", "min_seconds", "configuration")
	first, last := checkCompletion(svc, now)
	svc["completion_range"] = []time.Time{first, last}
	return svc
}

type checkRemoteError struct {
	status  int
	retry   time.Duration
	removed bool
}

func (e *checkRemoteError) Error() string { return "check provider unavailable" }

func checkHTTPFailure(response *http.Response) *checkRemoteError {
	retry := time.Duration(0)
	if s := response.Header.Get("Retry-After"); s != "" {
		if n, err := strconv.ParseInt(s, 10, 32); err == nil && n > 0 {
			retry = time.Duration(n) * time.Second
		} else if t, err := http.ParseTime(s); err == nil {
			retry = time.Until(t)
		}
	}
	if reset, e := strconv.ParseInt(response.Header.Get("X-RateLimit-Reset"), 10, 64); e == nil && response.Header.Get("X-RateLimit-Remaining") == "0" {
		retry = max(retry, time.Until(time.Unix(reset, 0)))
	}
	return &checkRemoteError{status: response.StatusCode, retry: retry}
}

func checkRemote(ctx context.Context, endpoint, secret string, input M) (any, http.Header, error) {
	if secret == "" {
		return nil, nil, fail(503, "check_credential_unavailable")
	}
	method := http.MethodGet
	var body io.Reader
	if input != nil {
		method = http.MethodPost
		body = bytes.NewReader(canonical(input))
	}
	req, e := http.NewRequestWithContext(ctx, method, endpoint, body)
	if e != nil {
		return nil, nil, fail(503, "check_provider_unavailable")
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "Bearer "+secret)
	if input != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	reply, e := checkGitHTTP(req)
	if e != nil {
		return nil, nil, e
	}
	raw := reply.body
	if !utf8.Valid(raw) || !validEscapes(raw) {
		return nil, nil, &checkRemoteError{}
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	v, e := decodeValue(d, 0, "")
	if e != nil {
		return nil, nil, &checkRemoteError{}
	}
	if _, e = d.Token(); !errors.Is(e, io.EOF) {
		return nil, nil, &checkRemoteError{}
	}
	return v, reply.header, nil
}

func checkRemoteObject(ctx context.Context, endpoint, secret string, input M) (M, error) {
	v, _, e := checkRemote(ctx, endpoint, secret, input)
	if e != nil {
		return nil, e
	}
	m, ok := v.(M)
	if !ok {
		return nil, &checkRemoteError{}
	}
	return m, nil
}
