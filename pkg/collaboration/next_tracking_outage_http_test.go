package collaboration_test

import (
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNextTrackingAuthorityOutageHTTP(t *testing.T) {
	p := newCheckProbe(t, true)
	p.track()
	p.poll()
	before := p.lab.count("/repos/fixtures/alpha/pulls/11")
	p.lab.change("identity_denied")
	p.poll()
	p.count(1, "SELECT count(*) FROM work_check_connections WHERE id=$1 AND revoked_at IS NULL", p.connection)
	p.count(2, "SELECT count(*) FROM work_check_targets WHERE group_id=$1 AND freshness='incomplete' AND next_check_at>clock_timestamp()+interval '56 seconds'", p.group)
	require.Equal(t, before, p.lab.count("/repos/fixtures/alpha/pulls/11"))
	p.lab.change("")
	p.poll()
	require.Equal(t, "current", p.targetRows()[0].(reviewJSON)["freshness"])
	p.lab.revoke(p.reviewProbe, p.who, p.connection)
	require.Equal(t, "unauthorized", p.targetRows()[0].(reviewJSON)["freshness"])
}

func TestNextTrackingDirtyWhileLimitedHTTP(t *testing.T) {
	p := newCheckProbe(t, true)
	arrived := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	resume := func() { once.Do(func() { close(release) }) }
	var limited, blocked atomic.Bool
	calls := p.observeGit(func(w http.ResponseWriter, r *http.Request) bool {
		if !limited.Load() || !strings.HasSuffix(r.URL.Path, "/pulls/11") {
			return false
		}
		if blocked.CompareAndSwap(false, true) {
			close(arrived)
			select {
			case <-release:
			case <-r.Context().Done():
				return true
			}
		}
		w.Header().Set("Retry-After", "133")
		w.WriteHeader(429)
		return true
	})
	defer resume()
	p.track()
	p.poll()
	limited.Store(true)
	p.checkHook(0)
	done := make(chan error, 1)
	go func() { done <- p.lab.pump(p.reviewProbe) }()
	select {
	case <-arrived:
	case <-time.After(5 * time.Second):
		t.Fatal("no provider request")
	}
	p.checkHook(0)
	resume()
	require.NoError(t, <-done)
	p.count(1, "SELECT count(*) FROM work_check_targets WHERE group_id=$1 AND position=1 AND dirty_seq>covered_seq AND attempts=1 AND next_check_at>clock_timestamp()+interval '127 seconds' AND lease_until IS NULL", p.group)
	before := calls.Load()
	limited.Store(false)
	p.lab.drain(p.reviewProbe)
	require.Equal(t, before, calls.Load())
	require.Equal(t, false, p.targetRows()[0].(reviewJSON)["can_acknowledge"])
	p.poll()
	require.Equal(t, true, p.targetRows()[0].(reviewJSON)["can_acknowledge"])
}
