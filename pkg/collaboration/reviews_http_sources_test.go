package collaboration_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func (p *reviewProbe) sourceAgent() (string, string, func(string) string) {
	p.t.Helper()
	t := p.t
	var before string
	require.NoError(t, p.pool.QueryRow(t.Context(), "SELECT mode FROM runtime_cluster_control WHERE singleton_id=1").Scan(&before))
	p.exec("UPDATE runtime_cluster_control SET mode='normal' WHERE singleton_id=1")
	t.Cleanup(func() {
		_, err := p.pool.Exec(context.Background(), "UPDATE runtime_cluster_control SET mode=$1 WHERE singleton_id=1", before)
		require.NoError(t, err)
	})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"output":{"text":"private-log-payload"}}`))
	}))
	t.Cleanup(server.Close)
	agent, grant := uuid.NewString(), uuid.NewString()
	p.exec(`INSERT INTO agents (id,creator_id,slug,name,description,endpoint_url,price_per_call_cents,tags,lifecycle_status,visibility,certification_status)
		VALUES ($1,$2,$3,'private-agent-title','agent',$4,0,'{}','active','public','unreviewed')`, agent, p.user["O"], "review-"+agent, server.URL)
	p.exec(`INSERT INTO agent_owner_settings(agent_id,invitations_enabled,risks_confirmed_by,risks_confirmed_at)
		VALUES($1,true,$2,clock_timestamp()) ON CONFLICT(agent_id) DO UPDATE SET invitations_enabled=true,risks_confirmed_by=excluded.risks_confirmed_by,risks_confirmed_at=excluded.risks_confirmed_at`, agent, p.user["O"])
	p.exec(`INSERT INTO collaboration_grants(id,resource_id,owner_id,grantee_id,role,status,version,short_code,applied_at,decided_at,decided_by)
		VALUES ($1,$2,$3,$4,'caller','active',3,'123456',clock_timestamp(),clock_timestamp(),$3)`, grant, agent, p.user["O"], p.user["L"])
	run := func(who string) string {
		t.Helper()
		res := p.exchange(0, who, "/run", uuid.NewString(), "", reviewJSON{"agent_id": agent, "input": reviewJSON{"text": "private-log-input"}})
		require.Contains(t, []int{200, 201}, res.status, "run failed: %v", res.body["error"])
		require.Equal(t, "success", res.body["status"])
		return res.body["run_id"].(string)
	}
	return agent, grant, run
}

const reviewRevoke = `UPDATE collaboration_grants SET status='revoked',version=version+1,
	revoked_at=clock_timestamp(),revoked_by=owner_id WHERE id=$1 AND status='active'`

func TestReviewsHTTPSubmitAndGrantRevocationOrder(t *testing.T) {
	for _, first := range []string{"revocation", "submission"} {
		t.Run(first, func(t *testing.T) {
			p := newReviewProbe(t, 1)
			agent, grant, run := p.sourceAgent()
			p.exec("UPDATE agents SET visibility='private' WHERE id=$1", agent)
			runID := run("L")
			source := p.get("L", "/eligible-runs", 200)["items"].([]any)[0].(reviewJSON)["source_ref"].(string)
			w := p.preview("同时撤销和交付", source)
			shown := p.write(w, 201)
			submit := p.submit(w, shown)
			ticket := p.check(submit.kind, p.ticket(submit), 201)
			hold, err := p.pool.Begin(t.Context())
			require.NoError(t, err)
			defer hold.Rollback(context.Background())
			var pid int32
			require.NoError(t, hold.QueryRow(t.Context(), "SELECT pg_backend_pid()").Scan(&pid))
			if first == "revocation" {
				_, err = hold.Exec(t.Context(), reviewRevoke, grant)
				require.NoError(t, err)
			} else {
				name := "review_hold_" + strings.ReplaceAll(p.item, "-", "")
				p.exec(fmt.Sprintf(`CREATE FUNCTION %s() RETURNS trigger LANGUAGE plpgsql AS $$
					BEGIN PERFORM pg_advisory_xact_lock(hashtextextended(NEW.item_id::text,0)); RETURN NEW; END; $$`, name))
				t.Cleanup(func() {
					_, err := p.pool.Exec(context.Background(), fmt.Sprintf("DROP FUNCTION IF EXISTS %s() CASCADE", name))
					require.NoError(t, err)
				})
				p.exec(fmt.Sprintf(`CREATE TRIGGER %s BEFORE INSERT ON work_sources FOR EACH ROW WHEN (NEW.item_id='%s'::uuid) EXECUTE FUNCTION %s()`, name, p.item, name))
				_, err = hold.Exec(t.Context(), "SELECT pg_advisory_xact_lock(hashtextextended($1,0))", p.item)
				require.NoError(t, err)
			}
			waiting := make(chan reviewResponse, 1)
			go func() { waiting <- p.send(1, submit, ticket) }()
			submitting := p.waiter(pid)
			revoked := make(chan error, 1)
			if first == "submission" {
				go func() {
					_, err := p.pool.Exec(t.Context(), reviewRevoke, grant)
					revoked <- err
				}()
				p.waiter(submitting)
			}
			require.NoError(t, hold.Commit(t.Context()))
			response := <-waiting
			if first == "revocation" {
				rejection := p.check("revocation before submission", response, 409)
				require.Equal(t, "source_unavailable", rejection["error"].(reviewJSON)["details"].(reviewJSON)["reason"])
				p.count(0, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", p.item)
				p.count(1, "SELECT count(*) FROM work_previews WHERE id=$1 AND used_at IS NULL", shown["preview_id"])
			} else {
				require.NoError(t, <-revoked)
				sent := p.result(submit, ticket, response, 201, false)
				body := p.get("R1", p.reviewPath(sent), 200)
				require.Equal(t, shown["disclosure"].(reviewJSON)["source_fact"], body["source_fact"])
				require.NotContains(t, reviewsWire(t, body), source)
				require.NotContains(t, reviewsWire(t, body), runID)
				require.Equal(t, sent, p.result(submit, ticket, p.send(0, submit, ticket), 200, true))
			}
			p.count(0, "SELECT count(*) FROM work_run_origins WHERE run_id=$1", runID)
			p.count(0, "SELECT count(*) FROM work_sources WHERE run_id=$1", runID)
			require.Empty(t, p.get("L", "/eligible-runs", 200)["items"])
		})
	}
}

func TestReviewsHTTPSourceSelectionAndGrantRevocation(t *testing.T) {
	p := newReviewProbe(t, 1)
	agent, grant, run := p.sourceAgent()
	publicRun := run("L")
	p.exec("UPDATE agents SET visibility='private' WHERE id=$1", agent)
	grantRun := run("L")
	p.count(1, "SELECT count(*) FROM work_run_origins WHERE run_id=$1 AND basis='public' AND grant_id IS NULL", publicRun)
	p.count(1, "SELECT count(*) FROM work_run_origins WHERE run_id=$1 AND grant_id=$2 AND grant_version=3", grantRun, grant)
	var publicSource, privateSource string
	var finished time.Time
	require.NoError(t, p.pool.QueryRow(t.Context(), "SELECT source_id,finished_at FROM work_run_origins WHERE run_id=$1", publicRun).Scan(&publicSource, &finished))
	require.NoError(t, p.pool.QueryRow(t.Context(), "SELECT source_id FROM work_run_origins WHERE run_id=$1", grantRun).Scan(&privateSource))
	selected := p.get("L", "/eligible-runs", 200)["items"].([]any)
	require.Len(t, selected, 2)
	require.Empty(t, p.get("O", "/eligible-runs", 200)["items"])
	for _, v := range selected {
		row := v.(reviewJSON)
		require.Len(t, row, 3)
		require.Contains(t, []string{publicSource, privateSource}, row["source_ref"])
		require.Equal(t, "success", row["status"])
	}
	otherRun := run("O")
	otherChoices := p.get("O", "/eligible-runs", 200)["items"].([]any)
	require.Len(t, otherChoices, 1)
	for _, ref := range []any{uuid.NewString(), grantRun, publicRun, otherRun, otherChoices[0].(reviewJSON)["source_ref"]} {
		p.write(p.preview("不可选", ref), 409)
	}
	bound := p.preview("精确核对私有来源", publicSource)
	snapshot := p.submit(bound, p.write(bound, 201))
	snapshot.input["draft"].(reviewJSON)["source_ref"] = privateSource
	p.write(snapshot, 409)
	original := p.deliver("授权仍生效时交付", privateSource)
	originalPath := p.reviewPath(original)
	visible := p.get("R1", originalPath, 200)
	require.Len(t, visible["source_fact"], 2)
	p.count(1, "SELECT count(*) FROM work_sources WHERE delivery_id=$1 AND run_id=$2", original["delivery_id"], grantRun)
	p.write(p.withdraw(original), 200)
	w := p.preview("原授权", privateSource)
	old := p.submit(w, p.write(w, 201))
	p.exec(reviewRevoke, grant)
	gone := p.write(old, 409)
	require.Equal(t, "source_unavailable", gone["error"].(reviewJSON)["details"].(reviewJSON)["reason"])
	p.count(1, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", p.item)
	p.count(0, "SELECT count(*) FROM work_sources WHERE run_id=$1", grantRun)
	disclosed := p.get("R1", originalPath, 200)
	require.Equal(t, visible["source_fact"], disclosed["source_fact"])
	for _, needle := range []string{privateSource, grantRun, agent, grant, "private-log", "private-agent"} {
		require.NotContains(t, reviewsWire(t, disclosed), needle)
	}
	require.Len(t, p.get("L", "/eligible-runs", 200)["items"], 1)
	_, changed := p.pool.Exec(t.Context(), "UPDATE runs SET finished_at=finished_at+interval '1 microsecond' WHERE id=$1", publicRun)
	require.ErrorContains(t, changed, "terminal run facts are immutable")
	_, alteration := p.pool.Exec(t.Context(), "UPDATE work_run_origins SET created_at=created_at+interval '1 microsecond' WHERE run_id=$1", publicRun)
	require.ErrorContains(t, alteration, "invalid run origin provenance")
	p.count(0, "SELECT count(*) FROM work_sources WHERE item_id=$1", p.item)
	p.exec("UPDATE work_mode SET p1_sources_enabled=false,sources_enabled=false WHERE singleton")
	p.get("L", "/eligible-runs", 404)
	p.write(p.preview("关闭时不能绑定", publicSource), 409)
	manual := p.write(p.preview("仍可手写", nil), 201)
	require.Nil(t, manual["disclosure"].(reviewJSON)["source_fact"])
	p.exec("UPDATE work_mode SET sources_enabled=true,p1_sources_enabled=true WHERE singleton")
	for n := 0; n < 2; n++ {
		sent := p.deliver("仍可公开披露", publicSource)
		q := p.get("R1", p.reviewPath(sent), 200)
		require.Equal(t, reviewJSON{"status": "success", "finished_at": finished.UTC().Truncate(time.Second).Format(time.RFC3339)}, q["source_fact"])
		for _, needle := range []string{publicSource, privateSource, grantRun, publicRun, agent, grant, "private-log", "private-agent"} {
			require.NotContains(t, reviewsWire(t, q), needle)
		}
		p.count(n+1, "SELECT count(*) FROM work_sources WHERE item_id=$1 AND run_id=$2", p.item, publicRun)
		if n == 0 {
			p.write(p.withdraw(sent), 200)
			continue
		}
		p.exec("DELETE FROM work_run_origins WHERE run_id=$1", publicRun)
		p.count(0, "SELECT count(*) FROM work_sources WHERE item_id=$1", p.item)
		require.Equal(t, q["source_fact"], p.get("R1", p.reviewPath(sent), 200)["source_fact"])
		p.write(p.answer("R1", sent, ""), 200)
	}
}
