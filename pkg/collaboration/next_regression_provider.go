package collaboration

import (
	"bytes"
	"context"
	"errors"
	"sort"
	"time"
)

type regressionClaim struct {
	run               *regressionRun
	provider, request M
	permit            string
	permitUntil       time.Time
}

type regressionReport struct {
	outcome, reason, remote      string
	sealed, empty, contradiction bool
	accepted, started, ended     *time.Time
	report                       M
}

func regressionCall(ctx context.Context, svc M, operation string, input M) (M, error) {
	credential := "custody_env"
	if operation == "create-or-get" {
		credential = "credential_env"
	}
	if !checkContains(svc, "operations", operation) {
		return nil, fail(503, "provider_unavailable")
	}
	out, e := checkRemoteObject(ctx, str(svc, "endpoint")+"/v1/"+operation, checkSecret(svc, credential), input)
	if e != nil {
		return nil, e
	}
	if str(out, "business_key") != str(input, "business_key") {
		return nil, fail(409, "provider_conflict")
	}
	return out, nil
}

func (r *regressionReport) failure(e error) {
	var p *problem
	var remote *checkRemoteError
	if errors.As(e, &p) && p.status == 409 || errors.As(e, &remote) && remote.status == 409 {
		r.contradiction = true
	}
	r.outcome = ""
}
func regressionTerminal(s string) bool {
	return s == "canceled" || s == "environment_failed" || s == "code_failed" || s == "passed"
}

func (report *regressionReport) bind(job *regressionRun, out M) bool {
	remote := str(out, "remote_ref")
	accepted, e := checkTime(str(out, "accepted_at"))
	if e != nil || !opaquePattern.MatchString(remote) || job.remote != "" && job.remote != remote || report.remote != "" && report.remote != remote || job.accepted != nil && !job.accepted.Equal(accepted) || report.accepted != nil && !report.accepted.Equal(accepted) {
		report.contradiction = true
		return false
	}
	report.remote, report.accepted = remote, &accepted
	return true
}

func (claim *regressionClaim) execute(ctx context.Context) regressionReport {
	var report regressionReport
	r := claim.run
	lookup := M{"business_key": r.key}
	service := claim.provider
	if r.remote != "" {
		lookup["remote_ref"] = r.remote
	}
	operation := "lookup"
	in := lookup
	if claim.permit != "" {
		operation = "create-or-get"
		in = claim.request
	} else if r.stopped != nil {
		operation = "seal"
	}
	response, e := regressionCall(ctx, service, operation, in)
	if e != nil {
		report.failure(e)
		return report
	}
	state := str(response, "status")
	if operation == "seal" {
		if response["sealed"] != true {
			return report
		}
		report.sealed = true
		if state == "sealed_empty" {
			if r.remote != "" || r.accepted != nil || str(response, "remote_ref") != "" || str(response, "accepted_at") != "" {
				report.contradiction = true
			} else {
				report.empty = true
			}
			return report
		}
	}
	if state == "missing" || state == "unknown" || state == "stop_pending" {
		return report
	}
	if state != "running" && !regressionTerminal(state) {
		report.contradiction = true
		return report
	}
	if !report.bind(r, response) {
		return report
	}
	lookup["remote_ref"] = report.remote
	if state == "running" && r.stopped != nil {
		stop, e := regressionCall(ctx, service, "stop", lookup)
		if e != nil {
			report.failure(e)
			return report
		}
		if str(stop, "status") == "stop_pending" {
			report.outcome = "stop_pending"
			return report
		}
		if !report.bind(r, stop) {
			return report
		}
		state = str(stop, "status")
		response = stop
	}
	if state == "running" {
		if start := str(response, "started_at"); start != "" {
			t, e := checkTime(start)
			if e != nil || t.Before(*report.accepted) {
				report.contradiction = true
				return report
			}
			report.started = &t
		}
		report.outcome = state
		return report
	}
	if !regressionTerminal(state) {
		return report
	}
	verified, e := regressionCall(ctx, service, "verify", lookup)
	if e != nil {
		report.failure(e)
		return report
	}
	if !report.bind(r, verified) || str(verified, "status") != state {
		report.contradiction = true
		return report
	}
	end, e := checkTime(str(verified, "ended_at"))
	if e != nil || end.Before(*report.accepted) || str(response, "ended_at") != "" && str(verified, "ended_at") != str(response, "ended_at") {
		report.contradiction = true
		return report
	}
	if state != "canceled" && state != "environment_failed" || str(verified, "started_at") != "" {
		start, e := checkTime(str(verified, "started_at"))
		if e != nil || start.Before(*report.accepted) || end.Before(start) || r.started != nil && !start.Equal(*r.started) || str(response, "started_at") != "" && str(verified, "started_at") != str(response, "started_at") {
			report.contradiction = true
			return report
		}
		report.started = &start
	} else if r.started != nil || str(response, "started_at") != "" {
		report.contradiction = true
		return report
	}
	report.ended, report.report, report.outcome = &end, verified, state
	return report
}

func regressionActual(checkouts []any) ([]M, bool) {
	out := []M{}
	if len(checkouts) == 0 || len(checkouts) > 8 {
		return nil, false
	}
	for _, raw := range checkouts {
		m, _ := raw.(M)
		if num(m, "repository") < 1 || !validText(str(m, "branch"), 200) || !checkSHA.MatchString(str(m, "commit")) {
			return nil, false
		}
		if !exact(m, "repository", "branch", "commit") && !exact(m, "repository", "branch", "commit", "alias", "extra_commits") {
			return nil, false
		}
		out = append(out, checkSubset(m, "repository", "branch", "commit"))
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := num(out[i], "repository"), num(out[j], "repository")
		if a == b {
			return str(out[i], "branch") < str(out[j], "branch")
		}
		return a < b
	})
	for i := 1; i < len(out); i++ {
		if num(out[i-1], "repository") == num(out[i], "repository") && str(out[i-1], "branch") == str(out[i], "branch") {
			return nil, false
		}
	}
	return out, true
}

func (result regressionReport) matches(payload M) bool {
	v := result.report
	if num(v, "cost") < 0 || num(v, "cost") > num(payload, "max_cost") {
		return false
	}
	if result.started == nil {
		return (result.outcome == "canceled" || result.outcome == "environment_failed") && len(list(v, "suites")) == 0 && len(list(v, "checkouts")) == 0 && v["clean"] == nil && v["environment"] == nil && v["configuration"] == nil
	}
	if v["clean"] != true || str(v, "configuration") != str(payload, "configuration") || str(v, "environment") != str(payload, "environment") {
		return false
	}
	actual, ok := regressionActual(list(v, "checkouts"))
	expected, valid := regressionActual(list(payload, "checkouts"))
	if !ok || !valid || !bytes.Equal(canonical(actual), canonical(expected)) {
		return false
	}
	if len(list(v, "suites")) != len(list(payload, "suites")) || len(list(v, "suites")) == 0 {
		return false
	}
	seen := map[string]bool{}
	failed := false
	for _, raw := range list(v, "suites") {
		suite, _ := raw.(M)
		key := str(suite, "id")
		if !exact(suite, "id", "result") || !checkContains(payload, "suites", key) || seen[key] {
			return false
		}
		switch str(suite, "result") {
		case "passed":
		case "failed":
			failed = true
		default:
			return false
		}
		seen[key] = true
	}
	return (result.outcome == "passed" || result.outcome == "environment_failed" || result.outcome == "canceled") && !failed || result.outcome == "code_failed" && failed
}

func regressionProof(c *command, v *checkView, r *regressionRun) (string, M, []string, error) {
	ref := id()
	disclosure := str(obj(v.g.settings, "disclosure"), "disclosure_ref")
	displayed := []M{}
	for _, raw := range list(r.payload, "checkouts") {
		row, _ := raw.(M)
		displayed = append(displayed, checkSubset(row, "alias", "branch", "commit"))
	}
	projection := M{"schema": "proof_projection_v1", "policy_ref": v.g.policy, "policy_version": 1, "execution_ref": c.digest("regression.execution", []any{r.id, r.remote, r.key}), "manifest_ref": r.manifest, "checkouts": displayed, "environment": r.payload["environment"], "suites": r.payload["suites"], "result": "passed", "disclosure_ref": disclosure, "gaps": []string{}}
	dependencies := []string{"local:proof:" + ref, "local:disclosure:" + disclosure}
	if scope := str(obj(v.g.settings, "service"), "scope"); scope != "" {
		if v.cat.proofSources[scope] == nil {
			return "", nil, nil, fail(503, "proof_source_unavailable")
		}
		dependencies = append(dependencies, "external:"+scope)
	}
	sort.Strings(dependencies)
	if e := nextRegisterProof(c, ref, dependencies); e != nil {
		return "", nil, nil, e
	}
	return ref, projection, dependencies, nil
}
