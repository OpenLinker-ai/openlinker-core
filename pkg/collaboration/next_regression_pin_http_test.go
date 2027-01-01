package collaboration_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNextTrackingNarrowBeforeReadHTTP(t *testing.T) {
	p := newCheckProbe(t, true)
	p.track()
	p.poll()
	before := p.lab.count("/repos/fixtures/alpha/pulls/11")
	other := p.lab.count("/repos/fixtures/alpha/pulls/12")
	p.lab.mu.Lock()
	p.lab.revoked = p.lab.targets[0]
	p.lab.mu.Unlock()
	p.exec("UPDATE work_check_targets SET next_check_at=clock_timestamp() WHERE group_id=$1 AND position=1", p.group)
	p.lab.drain(p.reviewProbe)
	p.poll()
	rows := p.targetRows()
	require.Equal(t, "unauthorized", rows[0].(reviewJSON)["freshness"])
	require.Equal(t, "current", rows[1].(reviewJSON)["freshness"])
	require.Equal(t, before, p.lab.count("/repos/fixtures/alpha/pulls/11"))
	require.Greater(t, p.lab.count("/repos/fixtures/alpha/pulls/12"), other)
}

func TestNextRegressionReadSpansPinHTTP(t *testing.T) {
	p := newCheckProbe(t, false)
	p.requiredSetup()
	w := p.execStart()
	before := p.targetRows()[0].(reviewJSON)["observation_ref"]
	gate, resume := p.lab.blockAt("/repos/fixtures/alpha/pulls/11")
	p.exec("UPDATE work_check_targets SET next_check_at=clock_timestamp() WHERE group_id=$1 AND position=1", p.group)
	done := make(chan error, 1)
	go func() { done <- p.lab.pump(p.reviewProbe) }()
	select {
	case <-gate:
	case <-time.After(4 * time.Second):
		t.Fatal("initial read was not claimed")
	}
	run := p.actNext(w, 201)["run_ref"].(string)
	for i := range 2 {
		p.lab.set(i, func(r *checkLabTarget) { r.base = fmt.Sprintf("%040x", 1200) })
	}
	resume()
	require.NoError(t, <-done)
	p.poll()
	require.Equal(t, before, p.targetRows()[0].(reviewJSON)["observation_ref"])
	require.Equal(t, "running", p.run(run)["status"])
	require.Equal(t, 1, p.lab.count("/v1/create-or-get"))
	p.lab.succeed()
	p.reconcile()
	require.Equal(t, true, p.run(run)["applicable"])
}

func TestNextRegressionLostReachabilityHTTP(t *testing.T) {
	p := newCheckProbe(t, false)
	p.requiredSetup()
	run := p.start()
	p.reconcile()
	p.lab.succeed()
	p.reconcile()
	require.Equal(t, true, p.run(run)["applicable"])
	p.lab.change("force_push")
	p.poll()
	require.NotContains(t, p.run(run), "proof_ref")
	p.count(1, "SELECT count(*) FROM work_regression_runs WHERE id=$1 AND NOT applicable AND superseded_at IS NOT NULL", run)
	p.lab.change("")
	p.poll()
	require.NotContains(t, p.run(run), "proof_ref")
	p.count(1, "SELECT count(*) FROM work_regression_budgets WHERE group_id=$1 AND used=1 AND reserved=0", p.group)
}

func TestNextRegressionNarrowDisclosureHTTP(t *testing.T) {
	p := newCheckProbe(t, false)
	p.requiredSetup()
	preview := p.execStart()
	p.lab.registry["installations"].([]reviewJSON)[0]["disclosures"] = []string{}
	p.lab.save()
	p.noDisclosure(preview, 409, 404, 503)
	p.count(0, "SELECT count(*) FROM work_regression_runs WHERE group_id=$1", p.group)
}
