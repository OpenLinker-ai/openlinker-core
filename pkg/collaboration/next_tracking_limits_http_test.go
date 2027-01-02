package collaboration_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func (p *checkProbe) observeGit(intercept func(http.ResponseWriter, *http.Request) bool) *atomic.Int64 {
	p.t.Helper()
	requests := new(atomic.Int64)
	provider := p.lab.server.Config.Handler
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if intercept == nil || !intercept(w, r) {
			provider.ServeHTTP(w, r)
		}
	}))
	p.t.Cleanup(api.Close)
	p.lab.registry["installations"].([]reviewJSON)[0]["endpoint"] = api.URL
	p.lab.save()
	return requests
}

func TestNextTrackingTemporaryDenialHTTP(t *testing.T) {
	for _, status := range []int{401, 403, 404, 429} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			p := newCheckProbe(t, true)
			var limited atomic.Bool
			calls := p.observeGit(func(w http.ResponseWriter, r *http.Request) bool {
				if !limited.Load() || !strings.Contains(r.URL.Path, "/pulls/") {
					return false
				}
				w.Header().Set("X-RateLimit-Remaining", "4281")
				w.WriteHeader(status)
				return true
			})
			p.track()
			p.poll()
			first := p.targetRows()[0].(reviewJSON)
			require.Equal(t, "current", first["freshness"])
			limited.Store(true)
			p.poll()
			row := p.targetRows()[0].(reviewJSON)
			require.Equal(t, "incomplete", row["freshness"])
			require.Equal(t, "indeterminate", row["checks"])
			require.Equal(t, false, row["can_acknowledge"])
			p.count(2, "SELECT count(*) FROM work_check_targets WHERE group_id=$1 AND attempts=1 AND next_check_at>clock_timestamp()+interval '57 seconds'", p.group)
			before := calls.Load()
			p.actNext(p.groupAction("tracking.refresh", "refresh", reviewJSON{}), 200)
			p.checkHook(0)
			p.lab.drain(p.reviewProbe)
			require.Equal(t, before, calls.Load())
			p.poll()
			p.count(2, "SELECT count(*) FROM work_check_targets WHERE group_id=$1 AND attempts=2 AND next_check_at>clock_timestamp()+interval '117 seconds'", p.group)
			limited.Store(false)
			p.poll()
			for _, v := range p.targetRows() {
				require.Equal(t, "current", v.(reviewJSON)["freshness"])
			}
			require.Equal(t, first["observation_ref"], p.targetRows()[0].(reviewJSON)["observation_ref"])
		})
	}
}

func TestNextTrackingVerifiedRemovalHTTP(t *testing.T) {
	for _, missing := range []bool{true, false} {
		t.Run(fmt.Sprint("complete_", missing), func(t *testing.T) {
			p := newCheckProbe(t, true)
			var block atomic.Bool
			p.observeGit(func(w http.ResponseWriter, r *http.Request) bool {
				if !block.Load() || r.URL.Path != "/installation/repositories" {
					return false
				}
				n := 1
				if !missing {
					n = 2
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(reviewJSON{"total_count": n, "repositories": []reviewJSON{{"id": 102, "full_name": "fixtures/beta"}}})
				return true
			})
			p.track()
			p.poll()
			block.Store(true)
			p.poll()
			row := p.targetRows()[0].(reviewJSON)
			if missing {
				require.Equal(t, "unauthorized", row["freshness"])
				require.NotContains(t, row, "head")
				p.exec("UPDATE work_check_targets SET planned_at=clock_timestamp()-interval '5 minutes' WHERE group_id=$1", p.group)
				require.NotContains(t, p.targetRows()[0].(reviewJSON), "head")
			} else {
				require.Equal(t, "incomplete", row["freshness"])
			}
			block.Store(false)
			p.poll()
			require.Equal(t, "current", p.targetRows()[0].(reviewJSON)["freshness"])
			p.exec("UPDATE work_check_targets SET freshness='unauthorized' WHERE group_id=$1", p.group)
			p.poll()
			require.Equal(t, "current", p.targetRows()[0].(reviewJSON)["freshness"])
		})
	}
}

func TestNextTrackingRequiredReadBudgetHTTP(t *testing.T) {
	for _, kind := range []string{"temporary", "removed", "stable", "primary"} {
		t.Run(kind, func(t *testing.T) {
			p := newCheckProbe(t, false)
			var block atomic.Bool
			requests := p.observeGit(func(w http.ResponseWriter, r *http.Request) bool {
				if !block.Load() {
					return false
				}
				if kind == "removed" && r.URL.Path == "/installation/repositories" {
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(reviewJSON{"total_count": 0, "repositories": []reviewJSON{}})
					return true
				}
				if !strings.Contains(r.URL.Path, "/pulls/") {
					return false
				}
				if kind == "primary" {
					w.Header().Set("X-RateLimit-Remaining", "0")
					w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(time.Now().Unix()+320, 10))
					w.Header().Set("Retry-After", "79")
				}
				w.WriteHeader(403)
				return true
			})
			p.requiredSetup()
			if kind == "stable" {
				p.poll()
				before := requests.Load()
				p.poll()
				n := int64(len(p.lab.targets))
				p.count(int(n), "SELECT count(*) FROM work_check_targets WHERE group_id=$1 AND planned_at-observed_at=interval '5 minutes'", p.group)
				total := (requests.Load() - before) * 8 * 12 / n
				t.Logf("stable projected reads per hour with eight targets=%d", total)
				require.Positive(t, total)
				require.LessOrEqual(t, total, int64(5000))
				return
			}
			run := p.start()
			p.reconcile()
			require.Equal(t, "running", p.run(run)["status"])
			const inFlight = "SELECT count(*) FROM work_regression_runs WHERE id=$1 AND status='running' AND NOT applicable AND stop_requested_at IS NULL AND superseded_at IS NULL AND cleared_at IS NULL AND reason<>'scope_changed'"
			p.count(1, inFlight, run)
			used := p.groupRead()["used"]
			block.Store(true)
			p.poll()
			if kind == "removed" {
				require.Equal(t, false, p.groupRead()["bound"])
				p.count(1, "SELECT count(*) FROM work_regression_runs WHERE id=$1 AND NOT applicable AND reason='scope_changed'", run)
				return
			}
			if kind == "primary" {
				p.count(len(p.lab.targets), "SELECT count(*) FROM work_check_targets WHERE group_id=$1 AND next_check_at>clock_timestamp()+interval '312 seconds'", p.group)
			}
			require.Equal(t, true, p.groupRead()["bound"])
			p.count(1, inFlight, run)
			require.Equal(t, used, p.groupRead()["used"])
			block.Store(false)
			p.poll()
			require.Equal(t, true, p.groupRead()["bound"])
			p.count(1, inFlight, run)
			require.Equal(t, used, p.groupRead()["used"])
		})
	}
}

func TestNextTrackingConditionalReadsHTTP(t *testing.T) {
	for _, mode := range []string{"same", "different", "unsolicited", "changed"} {
		t.Run(mode, func(t *testing.T) {
			p := newCheckProbe(t, true)
			var conditional, full atomic.Int64
			p.observeGit(func(w http.ResponseWriter, r *http.Request) bool {
				if !strings.HasSuffix(r.URL.Path, "/pulls/11") {
					return false
				}
				const tag = `"v1"`
				w.Header().Set("ETag", tag)
				if mode == "unsolicited" {
					w.WriteHeader(304)
					return true
				}
				if r.Header.Get("If-None-Match") != tag {
					full.Add(1)
					return false
				}
				conditional.Add(1)
				switch mode {
				case "different":
					w.Header().Set("ETag", `"not_v1"`)
				case "changed":
					p.lab.set(0, func(r *checkLabTarget) { r.head = fmt.Sprintf("%040x", 432); r.attempt++ })
					w.Header().Set("ETag", `"v2"`)
					return false
				}
				w.WriteHeader(304)
				return true
			})
			p.track()
			p.poll()
			row := p.targetRows()[0].(reviewJSON)
			if mode == "same" {
				require.Equal(t, "current", row["freshness"])
				p.poll()
				require.Equal(t, int64(2), conditional.Load())
				require.Equal(t, int64(2), full.Load())
			} else {
				require.Equal(t, "incomplete", row["freshness"])
				require.Equal(t, false, row["can_acknowledge"])
			}
		})
	}
}
