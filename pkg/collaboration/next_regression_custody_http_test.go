package collaboration_test

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestNextRegressionManifestCoverageHTTP(t *testing.T) {
	for _, tc := range []struct {
		name          string
		equal         []int
		first, second bool
	}{
		{"all_behind", nil, true, true},
		{"first_at_tip", []int{0}, true, true},
		{"second_at_tip", []int{1, 2}, true, false},
		{"both_at_tip", []int{0, 1}, false, true},
		{"all_at_tip", []int{0, 1, 2}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newCheckProbe(t, false)
			for _, i := range tc.equal {
				p.lab.set(i, func(r *checkLabTarget) { r.method = "squash"; r.landed = r.base })
			}
			p.requiredSetup()
			w := p.execPreview()
			preview := p.actNext(w, 201)
			rows := preview["display"].(reviewJSON)["manifest"].(reviewJSON)["checkouts"].([]any)
			require.Len(t, rows, 2)
			require.Equal(t, tc.first, rows[0].(reviewJSON)["extra_commits"])
			require.Equal(t, tc.second, rows[1].(reviewJSON)["extra_commits"])
			result := p.actNext(reviewWrite{p.who, "regression.start", p.route + "/regressions", w.condition, w.target,
				reviewJSON{"manifest_ref": w.input["manifest_ref"], "expected_seq": w.input["expected_seq"], "preview_ref": preview["preview_ref"]}}, 201)
			p.reconcile()
			require.Equal(t, "running", p.run(result["run_ref"].(string))["status"])
			p.lab.mu.Lock()
			defer p.lab.mu.Unlock()
			require.Len(t, p.lab.jobs, 1)
			for _, job := range p.lab.jobs {
				checked := job.manifest["checkouts"].([]any)
				for i, row := range rows {
					require.Equal(t, row.(reviewJSON)["extra_commits"], checked[i].(reviewJSON)["extra_commits"])
					require.Equal(t, row.(reviewJSON)["commit"], checked[i].(reviewJSON)["commit"])
				}
			}
		})
	}
}

func TestNextRegressionCustodyQueueHTTP(t *testing.T) {
	p := newCheckProbe(t, false)
	p.requiredSetup()
	queue := make(chan struct{}, 10)
	gate := make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/seal" {
			queue <- struct{}{}
			select {
			case <-gate:
			case <-r.Context().Done():
				return
			}
		}
		p.lab.serve(w, r)
	}))
	defer server.Close()
	defer release()
	svc := p.lab.registry["services"].([]reviewJSON)[0]
	original := svc["admission_ref"]
	svc["endpoint"] = server.URL
	delete(svc, "credential_env")
	p.lab.save()
	collaboration.SeedLegacyRegressionCustodyLab(t, p.lab.worker, p.lab.service)
	done := make(chan error, 1)
	go func() { done <- p.lab.worker.ReconcileChecks(t.Context(), 100) }()
	for range 4 {
		select {
		case <-queue:
		case <-time.After(4 * time.Second):
			t.Fatal("expected four active custody requests")
		}
	}
	svc["admission_ref"] = uuid.NewString()
	p.lab.save()
	release()
	require.NoError(t, <-done)
	require.Equal(t, 4, p.lab.count("/v1/seal"))
	p.count(5, "SELECT count(*) FROM work_regression_custody WHERE provider_ref=$1 AND cleared_at IS NULL AND escalated_at IS NOT NULL", p.lab.service)
	svc["admission_ref"] = original
	p.lab.save()
	p.exec("UPDATE work_regression_custody SET next_check_at=clock_timestamp() WHERE provider_ref=$1", p.lab.service)
	require.NoError(t, p.lab.pump(p.reviewProbe))
	p.count(5, "SELECT count(*) FROM work_regression_custody WHERE provider_ref=$1 AND cleared_at IS NOT NULL", p.lab.service)
	require.Equal(t, 9, p.lab.count("/v1/seal"))
	require.Zero(t, p.lab.count("/v1/create-or-get"))
}

func (p *checkProbe) dueCustody(key string) {
	p.exec("UPDATE work_regression_custody SET next_check_at=clock_timestamp() WHERE business_key=$1 AND cleared_at IS NULL", key)
}

func (p *checkProbe) checkCustody(key string, cleared bool) {
	p.t.Helper()
	p.count(1, "SELECT count(*) FROM work_regression_custody WHERE business_key=$1 AND detached_at IS NOT NULL AND (cleared_at IS NOT NULL)=$2 AND escalated_at IS NOT NULL", key, cleared)
}

func TestNextRegressionCustodyIsolationHTTP(t *testing.T) {
	t.Run("attached", func(t *testing.T) {
		p := newCheckProbe(t, false)
		p.requiredSetup()
		run := p.start()
		p.reconcile()
		p.stop(run)
		svc := p.lab.registry["services"].([]reviewJSON)[0]
		original := svc["custody_env"]
		svc["custody_env"] = svc["credential_env"]
		p.lab.save()
		p.reconcile()
		p.count(1, "SELECT count(*) FROM work_regression_runs r JOIN work_regression_custody x USING(business_key) WHERE r.id=$1 AND r.status='stop_requested' AND r.cleared_at IS NULL AND r.lease_until IS NULL AND r.escalated_at IS NOT NULL AND r.next_check_at>clock_timestamp() AND x.cleared_at IS NULL AND x.escalated_at IS NOT NULL", run)
		p.count(1, "SELECT count(*) FROM work_regression_budgets WHERE group_id=$1 AND used=1 AND reserved=0", p.group)
		require.Zero(t, p.lab.count("/v1/seal"))
		svc["custody_env"] = original
		p.lab.save()
		p.reconcile()
		p.count(1, "SELECT count(*) FROM work_regression_runs WHERE id=$1 AND cleared_at IS NOT NULL AND sealed_at IS NOT NULL AND NOT applicable", run)
		require.Equal(t, 1, p.lab.count("/v1/create-or-get"))
	})
	for _, tc := range []struct {
		name  string
		limit int
	}{{"within_batch", 100}, {"head_of_queue", 1}} {
		t.Run(tc.name, func(t *testing.T) {
			p := newCheckProbe(t, false)
			key := p.detachedRegression()
			foreign := uuid.NewString()
			seals := p.lab.count("/v1/seal")
			p.exec("INSERT INTO work_regression_custody(business_key,provider_ref,authority_ref,detached_at,next_check_at) VALUES($1,$2,'before-renewal',clock_timestamp(),clock_timestamp()-interval '1 day')", foreign, p.lab.service)
			p.dueCustody(key)
			require.NoError(t, p.lab.worker.ReconcileChecks(t.Context(), tc.limit))
			p.checkCustody(foreign, false)
			p.count(1, "SELECT count(*) FROM work_regression_custody WHERE business_key=$1 AND next_check_at>clock_timestamp() AND remote_ref IS NULL AND receipt_ref IS NULL", foreign)
			if tc.limit == 1 {
				p.checkCustody(key, false)
				require.NoError(t, p.lab.worker.ReconcileChecks(t.Context(), tc.limit))
			}
			p.checkCustody(key, true)
			require.Equal(t, seals+1, p.lab.count("/v1/seal"))
			require.Equal(t, 1, p.lab.count("/v1/create-or-get"))
		})
	}
}

func TestNextRegressionCustodyRenewalHTTP(t *testing.T) {
	t.Run("before_dispatch", func(t *testing.T) {
		p := newCheckProbe(t, false)
		p.requiredSetup()
		run := p.start()
		p.lab.registry["services"].([]reviewJSON)[0]["admission_ref"] = uuid.NewString()
		p.lab.save()
		p.reconcile()
		p.count(1, "SELECT count(*) FROM work_regression_runs WHERE id=$1 AND permitted_at IS NULL AND cleared_at IS NOT NULL AND NOT applicable", run)
		require.Equal(t, 0, p.lab.count("/v1/create-or-get"))
	})
	t.Run("desk_and_owner", func(t *testing.T) {
		p := newCheckProbe(t, false)
		p.requiredSetup()
		run := p.start()
		p.lab.change("lost_create")
		p.reconcile()
		p.lab.registry["services"].([]reviewJSON)[0]["admission_ref"] = uuid.NewString()
		p.lab.save()
		rows := p.deskChecks(p.who, "verify")
		require.Len(t, rows, 1)
		require.Contains(t, rows[0]["allowed_actions"], "regression.stop")
		p.lab.change("")
		p.stop(run)
		p.reconcile()
		p.count(1, "SELECT count(*) FROM work_regression_runs WHERE id=$1 AND cleared_at IS NOT NULL AND sealed_at IS NOT NULL AND NOT applicable", run)
		require.Equal(t, 1, p.lab.count("/v1/create-or-get"))
	})
	t.Run("after_detach", func(t *testing.T) {
		p := newCheckProbe(t, false)
		key := p.detachedRegression()
		svc := p.lab.registry["services"].([]reviewJSON)[0]
		svc["admission_ref"] = uuid.NewString()
		delete(svc, "credential_env")
		p.lab.save()
		p.dueCustody(key)
		require.NoError(t, p.lab.pump(p.reviewProbe))
		p.checkCustody(key, true)
		require.Equal(t, 1, p.lab.count("/v1/create-or-get"))
	})
}

func TestNextRegressionCustodyIdentityHTTP(t *testing.T) {
	p := newCheckProbe(t, false)
	key := p.detachedRegression()
	seals := p.lab.count("/v1/seal")
	replacement := uuid.NewString()
	p.exec("INSERT INTO work_regression_custody(business_key,provider_ref,authority_ref,detached_at,next_check_at) SELECT $1,provider_ref,authority_ref,clock_timestamp(),clock_timestamp() FROM work_regression_custody WHERE business_key=$2", replacement, key)
	p.exec("UPDATE work_regression_custody SET next_check_at=clock_timestamp()+interval '1 hour' WHERE business_key=$1", key)
	require.NoError(t, p.lab.pump(p.reviewProbe))
	p.checkCustody(replacement, false)
	require.Equal(t, seals, p.lab.count("/v1/seal"))
	svc := p.lab.registry["services"].([]reviewJSON)[0]
	for _, part := range []string{"endpoint", "custody_env", "provider_ref"} {
		original := svc[part]
		switch part {
		case "endpoint":
			svc[part] = p.lab.server.URL + "/different"
		case "custody_env":
			svc[part] = svc["credential_env"]
		default:
			svc[part] = uuid.NewString()
		}
		p.lab.save()
		p.dueCustody(key)
		require.NoError(t, p.lab.pump(p.reviewProbe))
		p.checkCustody(key, false)
		p.count(1, "SELECT count(*) FROM work_regression_custody WHERE business_key=$1 AND next_check_at>clock_timestamp()", key)
		require.Equal(t, seals, p.lab.count("/v1/seal"))
		require.Equal(t, 0, p.lab.count("/different/v1/seal"))
		svc[part] = original
	}
	p.lab.save()
	p.dueCustody(key)
	require.NoError(t, p.lab.pump(p.reviewProbe))
	p.checkCustody(key, true)
	p.checkCustody(replacement, false)
	require.Equal(t, seals+1, p.lab.count("/v1/seal"))
}

func TestNextRegressionCustodyLateReplyHTTP(t *testing.T) {
	p := newCheckProbe(t, false)
	key := p.detachedRegression()
	var origin string
	require.NoError(t, p.pool.QueryRow(t.Context(), "SELECT authority_ref FROM work_regression_custody WHERE business_key=$1", key).Scan(&origin))
	gate, resume := p.lab.blockAt("/v1/seal")
	p.dueCustody(key)
	done := make(chan error, 1)
	go func() { done <- p.lab.worker.ReconcileChecks(t.Context(), 100) }()
	select {
	case <-gate:
	case <-time.After(4 * time.Second):
		t.Fatal("missing seal")
	}
	p.exec("UPDATE work_regression_custody SET authority_ref='newer-authority' WHERE business_key=$1", key)
	resume()
	require.NoError(t, <-done)
	p.checkCustody(key, false)
	p.exec("UPDATE work_regression_custody SET authority_ref=$2 WHERE business_key=$1", key, origin)
	p.dueCustody(key)
	require.NoError(t, p.lab.pump(p.reviewProbe))
	p.checkCustody(key, true)
}
