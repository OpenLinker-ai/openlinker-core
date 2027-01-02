package collaboration_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

type trackingReviewLab struct {
	role  atomic.Value
	calls atomic.Int64
}

func trackingVote(user int, state, commit string, n int) reviewJSON {
	return reviewJSON{"id": 1000 + n, "state": state, "commit_id": commit, "submitted_at": fmt.Sprintf("2026-01-01T00:%02d:%02dZ", n/60, n%60), "author_association": "NONE", "user": reviewJSON{"id": user, "type": "User", "login": fmt.Sprintf("review-%d", user)}}
}

func serveTrackingVotes(p *checkProbe, reviews []reviewJSON, role string) *trackingReviewLab {
	p.t.Helper()
	lab := &trackingReviewLab{}
	lab.role.Store(role)
	original := p.lab.server.Config.Handler
	token := os.Getenv("WORK_CHECK_SECRET_GITHUB")
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		const stem = "/repos/fixtures/alpha/"
		const permissions = stem + "collaborators/review-"
		if path != stem+"pulls/11/reviews" && !strings.HasPrefix(path, permissions) {
			original.ServeHTTP(w, r)
			return
		}
		if r.Method != "GET" || token == "" || r.Header.Get("Authorization") != "Bearer "+token {
			w.WriteHeader(403)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if path == stem+"pulls/11/reviews" {
			page, err := strconv.Atoi(r.URL.Query().Get("page"))
			if err != nil || r.URL.Query().Get("per_page") != "100" || page < 1 || page > len(reviews)/100+1 {
				w.WriteHeader(422)
				return
			}
			start, end := (page-1)*100, min(len(reviews), page*100)
			if end < len(reviews) {
				w.Header().Set("Link", "</next>; rel=\"next\"")
			}
			_ = json.NewEncoder(w).Encode(reviews[start:end])
			return
		}
		user, err := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(path, permissions), "/permission"))
		if err != nil || !strings.HasSuffix(path, "/permission") || r.URL.RawQuery != "" {
			w.WriteHeader(422)
			return
		}
		attempt := lab.calls.Add(1)
		permission := lab.role.Load().(string)
		if user != 70 {
			permission = "write"
		}
		account := reviewJSON{"id": user, "login": fmt.Sprintf("review-%d", user), "type": "User"}
		switch permission {
		case "recycled":
			account["id"], permission = 99, "write"
		case "renamed":
			account["login"], permission = "review-new", "admin"
		case "missing":
			_ = json.NewEncoder(w).Encode(reviewJSON{"user": account, "role_name": "admin"})
			return
		case "contradiction":
			account["permissions"], permission = reviewJSON{"push": false}, "write"
		case "unstable":
			permission = "write"
			if attempt%2 == 0 {
				permission = "read"
			}
		case "not-found":
			w.WriteHeader(404)
			return
		case "throttled":
			w.Header().Set("Retry-After", "80")
			w.WriteHeader(429)
			return
		}
		_ = json.NewEncoder(w).Encode(reviewJSON{"permission": permission, "user": account})
	}))
	p.t.Cleanup(front.Close)
	p.lab.registry["installations"].([]reviewJSON)[0]["endpoint"] = front.URL
	p.lab.save()
	return lab
}

func TestNextTrackingUnprovenReviewersHTTP(t *testing.T) {
	for _, trial := range []struct {
		name, state string
		other       int
		required    int
		checks      string
	}{
		{"lower_reviewer_is_enough", "APPROVED", 60, 1, "passed"},
		{"higher_reviewer_is_enough", "APPROVED", 71, 1, "passed"},
		{"unproven_would_decide", "APPROVED", 71, 2, "indeterminate"},
		{"still_short", "APPROVED", 71, 3, "pending"},
		{"unproven_objection", "CHANGES_REQUESTED", 71, 1, "indeterminate"},
	} {
		t.Run(trial.name, func(t *testing.T) {
			p := newCheckProbe(t, true)
			p.lab.registry["rules"].([]reviewJSON)[0]["reviews"] = trial.required
			head := p.lab.records[p.lab.targets[0]].head
			serveTrackingVotes(p, []reviewJSON{trackingVote(70, trial.state, head, 1), trackingVote(trial.other, "APPROVED", head, 2)}, "not-found")
			p.track()
			p.poll()
			row := p.targetRows()[0].(reviewJSON)
			require.Equal(t, trial.checks, row["checks"])
			require.Equal(t, trial.checks == "passed", row["can_acknowledge"])
			require.Equal(t, trial.checks != "indeterminate", row["freshness"] == "current")
			if trial.checks == "indeterminate" {
				return
			}
			for range 6 {
				p.poll()
			}
			p.count(1, "SELECT count(*) FROM work_check_targets WHERE id=$1 AND next_check_at<clock_timestamp()+interval '6 minutes'", row["target_ref"])
			require.Equal(t, trial.checks, p.targetRows()[0].(reviewJSON)["checks"])
		})
	}
}

func TestNextTrackingReviewAuthorityHTTP(t *testing.T) {
	for _, trial := range []struct{ event, role, checks string }{
		{"outside_missing_login", "none", "indeterminate"},
		{"outside_no_access", "none", "pending"},
		{"member_read_only", "read", "pending"},
		{"association_cannot_grant", "missing", "indeterminate"},
		{"unknown_permission", "reviewer", "indeterminate"},
		{"recycled_name", "recycled", "indeterminate"},
		{"changed_name", "renamed", "indeterminate"},
		{"contradiction", "contradiction", "indeterminate"},
		{"unsafe_login", "admin", "indeterminate"},
		{"outside_rejection", "none", "passed"},
		{"outside_only_rejection", "read", "pending"},
		{"write_rejection", "write", "failed"},
		{"prior_head_rejection", "write", "failed"},
		{"permission_changes", "unstable", "indeterminate"},
		{"permission_missing", "not-found", "indeterminate"},
		{"permission_limited", "throttled", "indeterminate"},
		{"writer", "write", "passed"},
		{"administrator", "admin", "passed"},
		{"prior_head", "write", "pending"},
		{"self", "write", "pending"},
		{"dismissed", "write", "pending"},
		{"approved_again", "write", "passed"},
		{"commented", "write", "passed"},
		{"conflicting_time", "write", "indeterminate"},
		{"one_person_twice", "write", "pending"},
		{"late_change", "write", "failed"},
	} {
		t.Run(trial.event, func(t *testing.T) {
			p := newCheckProbe(t, true)
			head := p.lab.records[p.lab.targets[0]].head
			old := strings.Repeat("f", 40)
			first := trackingVote(70, "APPROVED", head, 1)
			user := first["user"].(reviewJSON)
			reviews := []reviewJSON{first}
			switch trial.event {
			case "outside_missing_login":
				delete(user, "login")
			case "member_read_only", "association_cannot_grant":
				first["author_association"] = "MEMBER"
			case "unsafe_login":
				user["login"] = "../other"
			case "outside_rejection", "write_rejection", "prior_head_rejection":
				first["state"] = "CHANGES_REQUESTED"
				if trial.event == "prior_head_rejection" {
					first["commit_id"] = old
				}
				reviews = append(reviews, trackingVote(71, "APPROVED", head, 2))
			case "outside_only_rejection":
				first["state"] = "CHANGES_REQUESTED"
			case "prior_head":
				first["commit_id"] = old
			case "self":
				user["id"] = 1
			case "dismissed":
				reviews = append(reviews, trackingVote(70, "DISMISSED", head, 2))
			case "approved_again":
				first["state"] = "CHANGES_REQUESTED"
				reviews = append(reviews, trackingVote(70, "APPROVED", head, 2))
			case "commented":
				reviews = append(reviews, trackingVote(70, "COMMENTED", head, 2))
			case "conflicting_time":
				second := trackingVote(70, "CHANGES_REQUESTED", head, 2)
				second["submitted_at"] = first["submitted_at"]
				reviews = append(reviews, second)
			case "one_person_twice":
				p.lab.registry["rules"].([]reviewJSON)[0]["reviews"] = 2
				reviews = append(reviews, trackingVote(70, "APPROVED", head, 2))
			case "late_change":
				for i := 2; i <= 200; i++ {
					reviews = append(reviews, trackingVote(100+i, "APPROVED", head, i))
				}
				reviews = append(reviews, trackingVote(70, "CHANGES_REQUESTED", head, 201))
			}
			lab := serveTrackingVotes(p, reviews, trial.role)
			p.track()
			p.poll()
			row := p.targetRows()[0].(reviewJSON)
			require.Equal(t, trial.checks, row["checks"])
			require.Equal(t, trial.checks == "passed", row["can_acknowledge"])
			if trial.checks == "indeterminate" {
				require.NotEqual(t, "current", row["freshness"])
			}
			switch trial.event {
			case "writer", "administrator", "outside_no_access", "member_read_only", "permission_changes", "late_change", "approved_again", "commented":
				require.EqualValues(t, 2, lab.calls.Load())
			case "outside_rejection":
				require.EqualValues(t, 4, lab.calls.Load())
			case "self", "prior_head", "outside_missing_login", "unsafe_login", "dismissed":
				require.Zero(t, lab.calls.Load())
			case "permission_limited":
				p.count(1, "SELECT count(*) FROM work_check_targets WHERE group_id=$1 AND next_check_at > clock_timestamp()+interval '65 seconds'", p.group)
			}
			p.count(0, "SELECT count(*) FROM work_check_targets WHERE group_id=$1 AND snapshot::text LIKE '%review-70%'", p.group)
		})
	}
	for _, event := range []string{"legacy", "modified", "required_legacy"} {
		t.Run(event, func(t *testing.T) {
			required := event == "required_legacy"
			p := newCheckProbe(t, !required)
			if required {
				p.requiredSetup()
				require.NotEmpty(t, p.groupRead()["manifest_ref"])
			} else {
				p.track()
				p.poll()
			}
			before := p.targetRows()[0].(reviewJSON)
			require.Equal(t, "passed", before["checks"])
			p.count(1, "SELECT count(*) FROM work_check_targets WHERE id=$1 AND snapshot #>> '{reviews,0,eligible}'='true'", before["target_ref"])
			if event == "modified" {
				p.exec("UPDATE work_check_targets SET snapshot=jsonb_set(snapshot,'{reviews,0,user}','75') WHERE id=$1", before["target_ref"])
			} else {
				p.exec("UPDATE work_check_targets SET snapshot=snapshot #- '{reviews,0,eligible}' WHERE id=$1", before["target_ref"])
			}
			now := p.targetRows()[0].(reviewJSON)
			if required {
				require.NotContains(t, p.groupRead(), "manifest_ref")
			}
			require.Equal(t, false, now["can_acknowledge"])
			require.Equal(t, "incomplete", now["freshness"])
			require.Equal(t, "indeterminate", now["checks"])
			p.poll()
			current := p.targetRows()[0].(reviewJSON)
			require.Equal(t, "current", current["freshness"])
			require.Equal(t, "passed", current["checks"])
			if required {
				require.NotEmpty(t, p.groupRead()["manifest_ref"])
			}
		})
	}
	for _, required := range []bool{false, true} {
		t.Run(fmt.Sprintf("revoked_required_%t", required), func(t *testing.T) {
			p := newCheckProbe(t, !required)
			head := p.lab.records[p.lab.targets[0]].head
			lab := serveTrackingVotes(p, []reviewJSON{trackingVote(70, "APPROVED", head, 1)}, "write")
			if required {
				p.requiredSetup()
			} else {
				p.track()
				p.poll()
			}
			before := p.targetRows()[0].(reviewJSON)
			require.Equal(t, "passed", before["checks"])
			var action reviewWrite
			if required {
				action = p.execStart()
			} else {
				action = p.ack(before, nil)
				p.actNext(action, 200)
			}
			lab.role.Store("read")
			p.poll()
			now := p.targetRows()[0].(reviewJSON)
			require.Equal(t, "pending", now["checks"])
			require.NotEqual(t, before["observation_ref"], now["observation_ref"])
			require.Equal(t, false, now["can_acknowledge"])
			require.Equal(t, false, now["contacted"])
			if required {
				require.NotContains(t, p.groupRead(), "manifest_ref")
				p.noDisclosure(action, 409, 410)
			}
			lab.role.Store("write")
			p.poll()
			restored := p.targetRows()[0].(reviewJSON)
			require.Equal(t, "passed", restored["checks"])
			require.NotEqual(t, before["observation_ref"], restored["observation_ref"])
			require.Equal(t, false, restored["contacted"])
		})
	}
}
