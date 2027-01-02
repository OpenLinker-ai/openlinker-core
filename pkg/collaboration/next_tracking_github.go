package collaboration

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

type checkGitReader struct {
	ctx                   context.Context
	install, target, rule M
	root, token, pin      string
}

func (r checkGitReader) read(path string) (M, error) {
	return checkRemoteObject(r.ctx, r.root+path, r.token, nil)
}

func (r checkGitReader) pages(path, key string) ([]M, error) {
	all := []M{}
	seen := map[int64]bool{}
	expected := int64(-1)
	sep := "?"
	if strings.Contains(path, "?") {
		sep = "&"
	}
	for page := 1; page <= 100; page++ {
		raw, h, e := checkRemote(r.ctx, r.root+path+sep+"per_page=100&page="+strconv.Itoa(page), r.token, nil)
		if e != nil {
			return nil, e
		}
		var values []any
		if key == "" {
			values, _ = raw.([]any)
		} else {
			wrapped, _ := raw.(M)
			values = list(wrapped, key)
			n := num(wrapped, "total_count")
			if n < 0 || n > 10000 || expected >= 0 && expected != n {
				return nil, &checkRemoteError{}
			}
			expected = n
		}
		if values == nil || len(values) > 100 {
			return nil, &checkRemoteError{}
		}
		for _, value := range values {
			x, _ := value.(M)
			k := num(x, "id")
			if k < 1 || seen[k] {
				return nil, &checkRemoteError{}
			}
			all = append(all, x)
			seen[k] = true
		}
		next := strings.Contains(h.Get("Link"), `rel="next"`)
		if expected >= 0 {
			if int64(len(all)) == expected && !next {
				return all, nil
			}
			if int64(len(all)) >= expected || len(values) != 100 {
				return nil, &checkRemoteError{}
			}
		} else if len(values) < 100 {
			if next {
				return nil, &checkRemoteError{}
			}
			return all, nil
		}
	}
	return nil, &checkRemoteError{}
}

func checkGitTime(s string) (time.Time, bool) {
	at, e := time.Parse(time.RFC3339Nano, s)
	return at, e == nil && at.Year() >= 2008 && !at.After(time.Now().Add(time.Minute))
}

func (r checkGitReader) pull(path string) (M, error) {
	x, e := r.read(path)
	if e != nil {
		return nil, e
	}
	base := obj(x, "base")
	head := str(obj(x, "head"), "sha")
	sha := str(base, "sha")
	draft, hasDraft := x["draft"].(bool)
	merged, hasMerge := x["merged"].(bool)
	if num(x, "id") != num(r.target, "pull_id") || num(x, "number") != num(r.target, "number") || num(obj(base, "repo"), "id") != num(r.target, "repository") || str(base, "ref") != str(r.target, "branch") || !checkSHA.MatchString(head) || !checkSHA.MatchString(sha) || !hasDraft || !hasMerge || num(obj(x, "user"), "id") < 1 {
		return nil, &checkRemoteError{}
	}
	snapshot := M{"head": head, "base_commit": sha, "checked_commit": head, "author": num(obj(x, "user"), "id"), "checks": "indeterminate"}
	switch str(x, "state") {
	case "open":
		if merged || x["merged_at"] != nil {
			return nil, &checkRemoteError{}
		}
		snapshot["state"] = "open"
		if draft {
			snapshot["state"] = "draft"
		}
	case "closed":
		snapshot["state"] = "closed_unmerged"
		if merged {
			if _, ok := checkGitTime(str(x, "merged_at")); !ok || !checkSHA.MatchString(str(x, "merge_commit_sha")) {
				return nil, &checkRemoteError{}
			}
			snapshot["state"], snapshot["merged_at"], snapshot["merge_commit"] = "merged", x["merged_at"], x["merge_commit_sha"]
		} else if x["merged_at"] != nil {
			return nil, &checkRemoteError{}
		}
	default:
		return nil, &checkRemoteError{}
	}
	return snapshot, nil
}

func checkGitAttempts(rule M, head string, runs []M) ([]M, string) {
	result := "passed"
	evidence := []M{}
	for _, raw := range list(rule, "checks") {
		required, _ := raw.(M)
		var latest M
		var last time.Time
		for _, run := range runs {
			if str(run, "name") != str(required, "name") {
				continue
			}
			app := num(obj(run, "app"), "id")
			if app < 1 {
				return evidence, "indeterminate"
			}
			if app != num(required, "app") {
				continue
			}
			started, ok := checkGitTime(str(run, "started_at"))
			if !ok || started.Equal(last) || str(run, "head_sha") != head {
				return evidence, "indeterminate"
			}
			if started.After(last) {
				last, latest = started, run
			}
		}
		if latest == nil {
			return evidence, "indeterminate"
		}
		attempt := checkSubset(latest, "id", "name", "head_sha", "status", "conclusion", "started_at", "completed_at")
		attempt["app"] = num(required, "app")
		evidence = append(evidence, attempt)
		switch str(latest, "status") {
		case "in_progress", "queued", "requested", "waiting", "pending":
			if result != "failed" {
				result = "pending"
			}
		case "completed":
			ended, ok := checkGitTime(str(latest, "completed_at"))
			if !ok || ended.Before(last) {
				return evidence, "indeterminate"
			}
			switch str(latest, "conclusion") {
			case "success":
			case "failure", "timed_out", "action_required", "startup_failure":
				result = "failed"
			default:
				return evidence, "indeterminate"
			}
		default:
			return evidence, "indeterminate"
		}
	}
	return evidence, result
}

var checkReviewerLogin = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,99}(\[bot\])?$`)

func (r checkGitReader) reviewerPermission(stem string, user M) (string, error) {
	login := str(user, "login")
	if !checkReviewerLogin.MatchString(login) {
		return "", nil
	}
	x, err := r.read(stem + "/collaborators/" + url.PathEscape(login) + "/permission")
	var absent *checkRemoteError
	if errors.As(err, &absent) && absent.status == http.StatusNotFound {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	account := obj(x, "user")
	if num(account, "id") != num(user, "id") || !strings.EqualFold(str(account, "login"), login) {
		return "", nil
	}
	permission := str(x, "permission")
	switch permission {
	case "admin", "write", "read", "none":
	default:
		return "", nil
	}
	if _, present := account["permissions"]; present {
		flags := obj(account, "permissions")
		if flags["push"] != (permission == "write" || permission == "admin") {
			return "", nil
		}
		if admin, present := flags["admin"]; present && admin != (permission == "admin") {
			return "", nil
		}
	}
	return permission, nil
}

func (r checkGitReader) reviewChecks(stem string, snapshot M, reviews []M) ([]M, string, error) {
	evidence := []M{}
	required := num(r.rule, "reviews")
	if required == 0 {
		return evidence, "passed", nil
	}
	latest := map[int64]M{}
	order := map[int64]time.Time{}
	users := []int64{}
	for _, review := range reviews {
		user := num(obj(review, "user"), "id")
		if user < 1 {
			return evidence, "indeterminate", nil
		}
		if user == num(snapshot, "author") {
			continue
		}
		switch str(review, "state") {
		case "PENDING", "COMMENTED":
			continue
		case "APPROVED", "CHANGES_REQUESTED", "DISMISSED":
		default:
			return evidence, "indeterminate", nil
		}
		submitted, ok := checkGitTime(str(review, "submitted_at"))
		if !ok || !submitted.After(order[user]) || !checkSHA.MatchString(str(review, "commit_id")) {
			return evidence, "indeterminate", nil
		}
		if latest[user] == nil {
			users = append(users, user)
		}
		order[user], latest[user] = submitted, review
	}
	sort.Slice(users, func(i, j int) bool { return users[i] < users[j] })
	for _, user := range users {
		v := latest[user]
		x := checkSubset(v, "id", "commit_id", "state", "submitted_at")
		x["user"] = user
		evidence = append(evidence, x)
	}
	approved, unproven := int64(0), int64(0)
	for _, state := range []string{"CHANGES_REQUESTED", "APPROVED"} {
		for _, vote := range evidence {
			if str(vote, "state") != state || state == "APPROVED" && str(vote, "commit_id") != str(snapshot, "head") {
				continue
			}
			user := obj(latest[num(vote, "user")], "user")
			permission, err := r.reviewerPermission(stem, user)
			if err != nil {
				return nil, "", err
			}
			if permission == "" {
				if state == "CHANGES_REQUESTED" {
					return evidence, "indeterminate", nil
				}
				unproven++
				continue
			}
			eligible := permission == "admin" || permission == "write"
			vote["eligible"] = eligible
			if !eligible {
				continue
			}
			if state == "CHANGES_REQUESTED" {
				return evidence, "failed", nil
			}
			approved++
			if approved == required {
				return evidence, "passed", nil
			}
		}
	}
	if unproven > 0 && approved+unproven >= required {
		return evidence, "indeterminate", nil
	}
	return evidence, "pending", nil
}

func (r checkGitReader) checks(stem, path string, snapshot M) (M, error) {
	runs, e := r.pages(stem+"/commits/"+str(snapshot, "head")+"/check-runs?filter=all", "check_runs")
	if e != nil {
		return nil, e
	}
	reviews, e := r.pages(path+"/reviews", "")
	if e != nil {
		return nil, e
	}
	attempts, checks := checkGitAttempts(r.rule, str(snapshot, "head"), runs)
	votes, review, e := r.reviewChecks(stem, snapshot, reviews)
	if e != nil {
		return nil, e
	}
	for _, state := range []string{"indeterminate", "failed", "pending", "passed"} {
		if checks == state || review == state {
			return M{"attempts": attempts, "reviews": votes, "checks": state}, nil
		}
	}
	return nil, &checkRemoteError{}
}

func (r checkGitReader) ancestor(stem, base, tip string) (bool, error) {
	if !checkSHA.MatchString(base) || !checkSHA.MatchString(tip) {
		return false, &checkRemoteError{}
	}
	x, e := r.read(stem + "/compare/" + base + "..." + tip)
	if e != nil {
		return false, e
	}
	if str(obj(x, "base_commit"), "sha") != base {
		return false, &checkRemoteError{}
	}
	if base != tip && (x["status"] == "diverged" || x["status"] == "behind") {
		return false, nil
	}
	if str(obj(x, "merge_base_commit"), "sha") != base || base == tip && x["status"] != "identical" || base != tip && (x["status"] != "ahead" || num(x, "ahead_by") < 1) {
		return false, &checkRemoteError{}
	}
	return true, nil
}

func (r checkGitReader) landing(stem string, snapshot M) (M, error) {
	point := str(snapshot, "merge_commit")
	x, e := r.read(stem + "/commits/" + point)
	if e != nil {
		return nil, e
	}
	parents := list(x, "parents")
	if str(x, "sha") != point || len(parents) < 1 || len(parents) > 2 {
		return nil, &checkRemoteError{}
	}
	method := "merge"
	if len(parents) == 2 {
		from, _ := parents[1].(M)
		if str(from, "sha") != str(snapshot, "head") {
			return nil, &checkRemoteError{}
		}
	} else {
		in := checkSubset(r.target, "repository", "pull_id", "branch")
		in["installation"], in["head"], in["merge_commit"] = r.install["installation"], snapshot["head"], point
		proof, e := checkRemoteObject(r.ctx, str(r.install, "identity_endpoint")+"/v1/identity/landing", checkSecret(r.install, "identity_env"), in)
		if e != nil {
			return nil, e
		}
		method = str(proof, "method")
		if proof["verified"] != true || method != "squash" && method != "rebase" || !bytes.Equal(canonical(in), canonical(checkSubset(proof, "installation", "repository", "pull_id", "branch", "head", "merge_commit"))) {
			return nil, &checkRemoteError{}
		}
	}
	branch := str(r.target, "branch")
	ref, e := r.read(stem + "/branches/" + url.PathEscape(branch))
	if e != nil {
		return nil, e
	}
	tip := str(obj(ref, "commit"), "sha")
	if str(ref, "name") != branch || !checkSHA.MatchString(tip) {
		return nil, &checkRemoteError{}
	}
	commit := r.pin
	if commit == "" {
		commit = tip
	}
	reachable, e := r.ancestor(stem, point, commit)
	if e != nil {
		return nil, e
	}
	if reachable && commit != tip {
		if reachable, e = r.ancestor(stem, commit, tip); e != nil {
			return nil, e
		}
	}
	return M{"reachable": reachable, "base_commit": commit, "method": method, "tip": tip}, nil
}

func (r checkGitReader) observe() (M, error) {
	r.root, r.token = str(r.install, "endpoint"), checkSecret(r.install, "credential_env")
	repos, e := r.pages("/installation/repositories", "repositories")
	if e != nil {
		return nil, e
	}
	id := num(r.target, "repository")
	visible := false
	for _, repo := range repos {
		if num(repo, "id") == id {
			visible = true
			break
		}
	}
	if !visible {
		return nil, &checkRemoteError{removed: true}
	}
	repo, e := r.read(fmt.Sprintf("/repositories/%d", id))
	if e != nil {
		return nil, e
	}
	name := str(repo, "full_name")
	if num(repo, "id") != id || !checkGitName.MatchString(name) || strings.Contains(name, "..") || strings.HasPrefix(name, "./") || strings.HasSuffix(name, "/.") {
		return nil, &checkRemoteError{}
	}
	stem := "/repos/" + name
	path := fmt.Sprintf("%s/pulls/%d", stem, num(r.target, "number"))
	snapshot, e := r.pull(path)
	if e != nil {
		return nil, e
	}
	partial := checkSubset(snapshot, "head", "base_commit", "checked_commit", "state", "merged_at", "merge_commit", "checks")
	checks, e := r.checks(stem, path, snapshot)
	if e != nil {
		return partial, e
	}
	var landing M
	if snapshot["state"] == "merged" {
		landing, e = r.landing(stem, snapshot)
		if e != nil {
			return partial, e
		}
	}
	end, e := r.pull(path)
	if e != nil {
		return nil, e
	}
	if !bytes.Equal(canonical(snapshot), canonical(end)) {
		return nil, &checkRemoteError{}
	}
	final, e := r.checks(stem, path, end)
	if e != nil {
		return partial, e
	}
	if !bytes.Equal(canonical(checks), canonical(final)) {
		return nil, &checkRemoteError{}
	}
	if landing != nil {
		again, e := r.landing(stem, end)
		if e != nil {
			return partial, e
		}
		if !bytes.Equal(canonical(landing), canonical(again)) {
			return partial, &checkRemoteError{}
		}
		for k, v := range landing {
			snapshot[k] = v
		}
		if landing["reachable"] != true {
			checks["checks"] = "indeterminate"
			snapshot["reason"] = "unreachable"
		}
	}
	for k, v := range checks {
		snapshot[k] = v
	}
	return snapshot, nil
}
