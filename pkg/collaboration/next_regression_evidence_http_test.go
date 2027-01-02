package collaboration_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestNextRegressionAuthorityDeadlinePG(t *testing.T) {
	p := newCheckProbe(t, false)
	p.requiredSetup()
	run := p.start()
	p.reconcile()
	p.lab.succeed()
	p.reconcile()
	var limit time.Time
	e := p.pool.QueryRow(t.Context(), "UPDATE work_check_connections SET verified_at=clock_timestamp()-interval '90 seconds' WHERE id=$1 RETURNING verified_at+interval '120 seconds'", p.connection).Scan(&limit)
	require.NoError(t, e)
	ready := p.run(run)
	require.Equal(t, true, ready["applicable"])
	require.Equal(t, checkClock(limit), ready["observed_until"])
	p.exec("UPDATE work_check_connections SET verified_at=clock_timestamp()-interval '120 seconds' WHERE id=$1", p.connection)
	require.NotContains(t, p.run(run), "proof_ref")
}

func TestNextRegressionRegisteredLimitsHTTP(t *testing.T) {
	p := newCheckProbe(t, true)
	p.lab.connect(p.reviewProbe, "L")
	service := p.lab.registry["services"].([]reviewJSON)[0]
	require.Len(t, p.rows("L", "/providers"), 1)
	for _, trial := range []struct {
		key   string
		value any
	}{
		{"owner", nil}, {"escalation", nil}, {"payer", nil}, {"max_cost", nil}, {"daily", 0}, {"verification_seconds", nil}, {"retention_seconds", 1}, {"isolation", ""}, {"custody_env", service["credential_env"]}, {"scope", "unregistered-proof-source"}, {"scope", false}, {"create_first_ref", service["admission_ref"]}, {"operations", []string{"create-or-get", "lookup", "seal", "stop", "verify", "undeclared"}},
	} {
		t.Run(trial.key, func(t *testing.T) {
			old := service[trial.key]
			service[trial.key] = trial.value
			p.lab.save()
			rows := p.rows("L", "/providers")
			service[trial.key] = old
			p.lab.save()
			require.Empty(t, rows)
		})
	}
}

func TestNextRegressionRegistryIdentityHTTP(t *testing.T) {
	p := newCheckProbe(t, false)
	p.requiredSetup()
	service := p.lab.registry["services"].([]reviewJSON)[0]
	before := p.groupRead()
	service["label"] = "fresh label"
	p.lab.save()
	require.Equal(t, before["manifest_ref"], p.groupRead()["manifest_ref"])
	w := p.execStart()
	service["endpoint"] = p.lab.server.URL + "/other"
	p.lab.save()
	require.NotContains(t, p.groupRead(), "manifest_ref")
	p.noDisclosure(w, 404, 409, 503)
	p.count(0, "SELECT count(*) FROM work_regression_runs WHERE group_id=$1", p.group)
}

func TestNextRegressionFieldConflictHTTP(t *testing.T) {
	for _, fault := range []string{"dirty", "environment", "missing_suite", "checkout", "contradict", "not_started_with_results"} {
		t.Run(fault, func(t *testing.T) {
			p := newCheckProbe(t, false)
			p.requiredSetup()
			run := p.start()
			p.reconcile()
			p.lab.change(fault)
			result := "environment_failed"
			if fault == "not_started_with_results" {
				result = "canceled"
			}
			p.lab.result(result)
			p.reconcile()
			require.Equal(t, "quarantined", p.run(run)["status"])
			require.NotContains(t, p.groupRead(), "manifest_ref")
			p.lab.change("")
			p.reconcile()
			require.Equal(t, "quarantined", p.run(run)["status"])
			require.NotContains(t, p.run(run), "proof_ref")
			p.count(1, "SELECT count(*) FROM work_regression_budgets WHERE group_id=$1 AND used=1 AND reserved=0 AND blocked='quarantined'", p.group)
		})
	}
}

func TestNextRegressionDetachedDuplicatePG(t *testing.T) {
	p := newCheckProbe(t, false)
	p.requiredSetup()
	run := p.start()
	p.lab.change("lost_create")
	p.reconcile()
	p.lab.mu.Lock()
	remote := ""
	for _, job := range p.lab.jobs {
		remote = job.remote
	}
	p.lab.mu.Unlock()
	require.NotEmpty(t, remote)
	p.exec("INSERT INTO work_regression_custody(business_key,provider_ref,authority_ref,remote_ref,detached_at,cleared_at) VALUES($1,$2,'synthetic',$3,clock_timestamp(),clock_timestamp())", uuid.NewString(), p.lab.service, remote)
	p.lab.change("")
	p.lab.succeed()
	p.reconcile()
	require.Equal(t, "quarantined", p.run(run)["status"])
	p.count(1, "SELECT count(*) FROM work_regression_budgets WHERE group_id=$1 AND used=0 AND reserved=1 AND blocked='quarantined'", p.group)
}

func TestNextRegressionAcceptanceDayPG(t *testing.T) {
	p := newCheckProbe(t, false)
	service := p.lab.registry["services"].([]reviewJSON)[0]
	service["daily"] = 1
	p.lab.save()
	p.requiredSetup()
	run := p.start()
	p.reconcile()
	p.lab.result("environment_failed")
	p.reconcile()
	require.Equal(t, "environment_failed", p.run(run)["status"])
	p.exec("UPDATE work_regression_custody SET created_at=date_trunc('day',clock_timestamp(),'UTC')-interval '1 second' WHERE provider_ref=$1", p.lab.service)
	require.NotContains(t, p.groupRead(), "manifest_ref")
	p.count(1, "SELECT count(*) FROM work_regression_budgets WHERE group_id=$1 AND used=1 AND reserved=0", p.group)
}

func TestNextRegressionDisclosureSourcePG(t *testing.T) {
	p := newCheckProbe(t, false)
	p.requiredSetup()
	run := p.start()
	p.reconcile()
	p.lab.succeed()
	p.reconcile()
	proof := p.run(run)["proof_ref"].(string)
	p.lab.registry["installations"].([]reviewJSON)[0]["disclosures"] = []string{}
	p.lab.save()
	p.reconcile()
	p.reconcile()
	p.count(1, `SELECT count(*) FROM work_proof_losses l JOIN work_proof_dependencies d USING(scope_id)
  WHERE d.proof_ref=$1 AND l.reason='disclosure_revoked'`, proof)
}
