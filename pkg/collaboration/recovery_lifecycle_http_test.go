package collaboration_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/coreapi"
	"github.com/OpenLinker-ai/openlinker-core/pkg/discovery"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
)

func recoveryMode(p *reviewProbe, mode string) {
	p.t.Helper()
	cfg := *p.cfg
	cfg.WorkItemsMode = mode
	require.NoError(p.t, collaboration.ChangeMode(p.t.Context(), p.pool, &cfg))
}

func recoveryReopen(p *reviewProbe) {
	p.t.Helper()
	p.exec("UPDATE work_mode SET verified=true WHERE singleton AND NOT verified")
	recoveryMode(p, "drain")
	cfg := *p.cfg
	cfg.WorkNoticesEnabled = false
	require.NoError(p.t, collaboration.ChangeMode(p.t.Context(), p.pool, &cfg))
}

func recoveryManifest(p *reviewProbe, replica int) discovery.ManifestFeatures {
	p.t.Helper()
	server := p.api[replica]
	request, err := http.NewRequestWithContext(p.t.Context(), http.MethodGet, server.URL+"/.well-known/openlinker.json", nil)
	require.NoError(p.t, err)
	response, err := server.Client().Do(request)
	require.NoError(p.t, err)
	defer response.Body.Close()
	require.Equal(p.t, 200, response.StatusCode)
	var manifest discovery.OpenLinkerManifest
	require.NoError(p.t, json.NewDecoder(response.Body).Decode(&manifest))
	return manifest.Features
}

func TestWorkRecoveryHTTPPrivateAgentAuthority(t *testing.T) {
	for _, visibility := range []string{"private", "public"} {
		t.Run(visibility, func(t *testing.T) {
			p := newReviewProbe(t, 1)
			agent, _, _ := p.sourceAgent()
			p.exec("UPDATE agents SET visibility='private' WHERE id=$1", agent)
			defer recoveryReopen(p)
			recoveryMode(p, "blocked")
			require.Equal(t, "on", recoveryManifest(p, 0).AgentSharing)
			require.Len(t, p.get("L", "/shared-agents", 200)["items"], 1)
			p.get("L", "/invitations/pending", 200)
			body := reviewJSON{"agent_id": agent, "input": reviewJSON{"text": "synthetic"}}
			calls := []struct{ path, key, run string }{{"/run", uuid.NewString(), ""}, {"/runs", uuid.NewString(), ""}}
			for n, call := range calls {
				created := p.check("call before isolation", p.exchange(0, "L", call.path, call.key, "", body), 201)
				calls[n].run = created["run_id"].(string)
				again := p.exchange(1, "L", call.path, call.key, "", body)
				require.Contains(t, []int{200, 202}, again.status)
				require.Equal(t, calls[n].run, again.body["run_id"])
			}
			if visibility == "public" {
				p.exec("UPDATE agents SET visibility='public' WHERE id=$1", agent)
			}
			runPath := "/runs/" + calls[0].run
			p.check("list before isolation", p.exchange(0, "L", "/runs", "", "", nil), 200)
			p.check("read before isolation", p.exchange(0, "L", runPath, "", "", nil), 200)
			p.count(2, "SELECT count(*) FROM runs WHERE agent_id=$1", agent)
			p.exec("UPDATE work_mode SET verified=false,extensions='{}' WHERE singleton")
			require.Empty(t, recoveryManifest(p, 1).AgentSharing)
			check := func(label, path, key string, input reviewJSON) {
				t.Helper()
				response := p.exchange(1, "L", path, key, "", input)
				if response.status != 503 || response.body["error"] == nil || len(response.body) != 1 {
					t.Errorf("unverified %s returned %d with %d fields, expected 503 with error only", label, response.status, len(response.body))
				}
			}
			for _, path := range []string{"/collaboration/shared-agents", "/collaboration/invitations/pending", "/runs"} {
				check(path, path, "", nil)
			}
			check("read run", runPath, "", nil)
			check("replay run", runPath+"/replay", uuid.NewString(), reviewJSON{})
			for _, call := range calls {
				check("retry "+call.path, call.path, call.key, body)
				check("new "+call.path, call.path, uuid.NewString(), body)
			}
			p.count(2, "SELECT count(*) FROM runs WHERE agent_id=$1", agent)
			if !t.Failed() {
				t.Logf("Y17-b visibility=%s verified_blocked_p1=on unverified_p1=hidden unverified_request_status=503 new_runs=0", visibility)
			}
		})
	}
}

func recoveryViews(p *reviewProbe, label string, ordinary, control, sharing, notices, sources int) {
	t := p.t
	t.Helper()
	valid := true
	for replica := range p.api {
		features := recoveryManifest(p, replica)
		require.Equal(t, ordinary == 200, features.WorkItems == "on" || features.WorkItems == "drain", label)
		require.Equal(t, sharing == 200, features.AgentSharing == "on", label)
		require.Equal(t, notices == 200, features.WorkNotices, label)
		require.Equal(t, sources == 200, features.WorkSources, label)
		require.Equal(t, sources == 200, features.WorkP1Sources, label)
		for _, v := range []struct {
			actor, path string
			status      int
		}{
			{"L", "/capabilities", ordinary}, {"L", p.path, ordinary}, {"L", "/access/terms", control},
			{"L", "/shared-agents", sharing}, {"L", "/invitations/pending", sharing},
			{"R1", "/notices", notices}, {"L", "/eligible-runs", sources},
		} {
			response := p.exchange(replica, v.actor, "/collaboration"+v.path, "", "", nil)
			if response.status != v.status || response.body == nil || v.status != 200 && (response.body["error"] == nil || len(response.body) != 1) {
				valid = false
				name := v.path
				if name == p.path {
					name = "/items/:item_id"
				}
				t.Errorf("%s replica %d %s response status %d with %d fields, expected %d", label, replica, name, response.status, len(response.body), v.status)
			}
		}
	}
	if valid {
		t.Logf("Y17-b mode=%s ordinary=%d control=%d sharing=%d notices=%d sources=%d", label, ordinary, control, sharing, notices, sources)
	}
}

func TestWorkRecoveryHTTPModeMatrix(t *testing.T) {
	t.Setenv("WORK_NOTICES_ENABLED", "true")
	p := newReviewProbe(t, 1)
	defer recoveryReopen(p)
	recoveryMode(p, "on")
	h := collaboration.NewHandler(p.pool, p.cfg, nil)
	password := identityPassword(p, "L")
	reviewerPassword := identityPassword(p, "R1")
	agent, _, run := p.sourceAgent()
	p.exec("UPDATE agents SET visibility='private' WHERE id=$1", agent)
	run("L")
	require.Len(t, p.get("L", "/eligible-runs", 200)["items"], 1)
	require.Len(t, p.get("L", "/shared-agents", 200)["items"], 1)
	blockedDraft := p.write(quotaCreate("等待清理"), 201)["item_id"]
	unverifiedDraft := p.write(quotaCreate("等待核实"), 201)["item_id"]
	work := quotaCreate("旧窗口不可使用")
	work.who = "L"
	ordinary := p.check("ordinary reservation", p.ticket(work), 201)
	p.deliver("通知核对", nil)
	p.count(1, "SELECT count(*) FROM work_outbox WHERE user_id=$1 AND completed_at IS NULL AND run_at<=clock_timestamp()", p.user["R1"])
	recoveryViews(p, "on", 200, 200, 200, 200, 200)
	recoveryMode(p, "drain")
	recoveryViews(p, "drain", 200, 200, 200, 200, 404)
	require.Equal(t, "drain", recoveryManifest(p, 1).WorkItems)
	p.check("no new items while draining", p.ticket(work), 404)
	require.NoError(t, h.Tick(t.Context()))
	require.EqualValues(t, 1, p.get("R1", "/notices", 200)["notice_unread"])
	p.count(1, "SELECT count(*) FROM work_outbox WHERE user_id=$1 AND completed_at IS NOT NULL AND outcome='processed'", p.user["R1"])
	recoveryMode(p, "blocked")
	recoveryViews(p, "blocked", 404, 200, 200, 404, 404)
	page := p.get("L", "/access/terms", 200)
	lead := identityEntry(t, page, "items", "slot", "L")
	end, control := identityControl(p, "L", page, lead)
	reviewerPage := p.get("R1", "/access/terms", 200)
	reviewerEnd, reviewerTicket := identityControl(p, "R1", reviewerPage, identityEntry(t, reviewerPage, "items", "slot", "R1"))
	path := "/access/operations/" + control["op_ref"].(string)
	require.Equal(t, "open", p.get("L", path, 200)["state"])
	p.exec("UPDATE work_items SET draft_until=clock_timestamp()-interval '1 hour' WHERE id=$1", blockedDraft)
	require.NoError(t, h.Tick(t.Context()))
	p.count(1, "SELECT count(*) FROM work_items WHERE id=$1 AND state='canceled' AND cleared_at IS NOT NULL", blockedDraft)
	p.count(1, "SELECT count(*) FROM work_notices WHERE user_id=$1", p.user["R1"])
	p.exec("UPDATE work_mode SET verified=false,extensions='{}' WHERE singleton")
	p.exec("UPDATE work_items SET draft_until=clock_timestamp()-interval '1 hour' WHERE id=$1", unverifiedDraft)
	recoveryViews(p, "unverified", 503, 503, 503, 503, 503)
	p.get("L", path, 503)
	p.check("no ordinary ticket", p.ticket(work), 503)
	p.check("no ordinary use", p.send(1, work, ordinary), 503)
	p.check("no control use", p.send(1, end, control), 503)
	old := reviewJSON{"schema": 1, "intent_id": page["intent_window"].(string) + "." + uuid.NewString(), "kind": end.kind, "target": end.target, "condition": end.condition, "input": end.input}
	p.check("no control reservation", p.exchange(0, "L", "/collaboration/access/operations", "", "", old), 503)
	require.Error(t, h.Tick(t.Context()))
	p.count(1, "SELECT count(*) FROM work_items WHERE id=$1 AND state='draft' AND cleared_at IS NULL", unverifiedDraft)
	p.count(1, "SELECT count(*) FROM work_terms WHERE id=$1 AND ended_at IS NULL", p.term["L"])
	p.exec("UPDATE work_mode SET incarnation=incarnation+1 WHERE singleton AND NOT verified")
	p.exec("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", p.user["R1"])
	require.Error(t, h.Tick(t.Context()))
	p.count(1, "SELECT count(*) FROM work_items WHERE id=$1 AND state='draft' AND cleared_at IS NULL", unverifiedDraft)
	p.count(1, "SELECT count(*) FROM work_terms WHERE id=$1 AND ended_at IS NULL", p.term["R1"])
	p.exec("UPDATE work_mode SET verified=true WHERE singleton")
	recoveryMode(p, "drain")
	p.get("R1", "/access/terms", 401)
	identityLogin(p, "L", password, 1)
	require.Equal(t, "drain", p.get("L", "/capabilities", 200)["mode"])
	p.count(2, "SELECT count(*) FROM work_operations WHERE op_ref IN ($1,$2) AND state='closed_unused' AND result IS NULL", ordinary["op_ref"], control["op_ref"])
	p.check("closed control ticket", p.send(1, end, control), 409)
	p.check("expired control window", p.exchange(1, "L", "/collaboration/access/operations", "", "", old), 410)
	require.NoError(t, h.Tick(t.Context()))
	p.count(1, "SELECT count(*) FROM work_items WHERE id=$1 AND state='canceled' AND cleared_at IS NOT NULL", unverifiedDraft)
	p.count(1, "SELECT count(*) FROM work_terms WHERE id=$1 AND ended_at IS NOT NULL", p.term["R1"])
	p.exec("UPDATE users SET disabled_at=NULL WHERE id=$1", p.user["R1"])
	identityLogin(p, "R1", reviewerPassword, 0)
	rejoined := p.get("R1", "/access/terms", 200)
	require.NotEqual(t, reviewerPage["account_ref"], rejoined["account_ref"])
	require.Empty(t, rejoined["items"])
	p.get("R1", p.path, 404)
	p.get("R1", "/access/operations/"+reviewerTicket["op_ref"].(string), 404)
	p.check("prior reviewer ticket", p.send(0, reviewerEnd, reviewerTicket), 404)
	fresh := p.get("L", "/access/terms", 200)
	require.Equal(t, []any{lead}, fresh["items"])
	newEnd, newTicket := identityControl(p, "L", fresh, lead)
	require.Equal(t, reviewJSON{"outcome": "ended"}, p.result(newEnd, newTicket, p.send(0, newEnd, newTicket), 200, false))
	recoveryMode(p, "on")
	p.check("expired ordinary window", p.ticket(work), 410)
	p.check("closed ordinary ticket", p.send(1, work, ordinary), 409)
	p.count(0, "SELECT count(*) FROM work_items WHERE owner_id=$1", p.user["L"])
	t.Log("Y17-b drain_notice=1 blocked_cleanup=1 unverified_cleanup=0 restored_cleanup=1 old_windows=410 old_tickets=409 fresh_control=ended disabled_account=401 previous_account_ticket=404")
}

func TestWorkRecoveryHTTPRestrictedMatrix(t *testing.T) {
	t.Setenv("WORK_NOTICES_ENABLED", "true")
	p := newReviewProbe(t, 1)
	defer recoveryReopen(p)
	recoveryMode(p, "on")
	p.deliver("受限实例不可投递", nil)
	pending := "SELECT count(*) FROM work_outbox WHERE user_id=$1 AND completed_at IS NULL AND claim_ref IS NULL AND run_at<=clock_timestamp()"
	p.count(1, pending, p.user["R1"])
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	narrow := *p
	for n := range narrow.api {
		server := echo.New()
		server.HTTPErrorHandler = func(err error, c echo.Context) { _ = httpx.SendError(c, err) }
		coreapi.RegisterRuntimeAttachOnly(ctx, server, p.pool, p.cfg, coreapi.Options{CoreInstanceID: uuid.New()})
		narrow.api[n] = httptest.NewServer(server)
		defer narrow.api[n].Close()
		narrow.api[n].Client().Timeout = 10 * time.Second
	}
	recoveryViews(&narrow, "restricted", 404, 404, 404, 404, 404)
	select {
	case <-time.After(6 * time.Second):
	case <-ctx.Done():
		t.Fatal("restricted observation interrupted")
	}
	p.count(1, pending, p.user["R1"])
	p.count(0, "SELECT count(*) FROM work_notices WHERE user_id=$1", p.user["R1"])
	stop()
	require.NoError(t, collaboration.NewHandler(p.pool, p.cfg, nil).Tick(t.Context()))
	p.count(1, "SELECT count(*) FROM work_notices WHERE user_id=$1", p.user["R1"])
	t.Log("Y17-b runtime_attach_only=404 observation_seconds=6 restricted_notices=0 full_core_notices=1")
}
