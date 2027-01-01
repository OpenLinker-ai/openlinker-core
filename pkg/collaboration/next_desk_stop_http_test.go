package collaboration_test

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
)

func deskFlowRows(t *testing.T, api http.Handler, token, who string) map[string]any {
	t.Helper()
	found := map[string]any{}
	for _, lane := range []string{"verify", "waiting", "mine", "later"} {
		page := deskSourceRead(t, api, token, "flows", "/desk?source=flows&lane="+lane, 200)
		for _, a := range deskSourceActions(page) {
			found["desk/"+lane] = a["kind"]
		}
	}
	for _, path := range []string{"/handover", "/closeout"} {
		page := deskSourceRead(t, api, token, "flows", path, 200)
		found[path+" cleared"] = page["cleared"]
		for _, raw := range page["items"].([]any) {
			row := raw.(map[string]any)
			if row["source"] == "flows" {
				found[path+" row"] = row["state"]
			}
		}
		for _, raw := range page["coverage"].([]any) {
			row := raw.(map[string]any)
			if row["source"] == "flows" {
				found[path+" coverage"] = row["state"]
			}
		}
	}
	data, _ := json.Marshal(found)
	t.Logf("%s sees %s", who, data)
	return found
}

func (p *flowProbe) deskFlowFacts(label string) (string, bool) {
	p.t.Helper()
	var status string
	var canceled bool
	var launch, child string
	require.NoError(p.t, p.pool.QueryRow(p.ctx, `SELECT f.status,f.canceled_at IS NOT NULL,
 COALESCE((SELECT string_agg(l.state,',' ORDER BY l.ordinal) FROM work_launches l WHERE l.flow_id=f.id),''),
 COALESCE((SELECT string_agg(r.status,',') FROM work_launches l JOIN workflow_private_children c ON c.workflow_run_id=l.run_id JOIN runs r ON r.id=c.run_id WHERE l.flow_id=f.id),'')
 FROM work_flows f WHERE f.id=$1`, p.flow).Scan(&status, &canceled, &launch, &child))
	p.t.Logf("%s: flow=%s canceled=%v launches=%s child_runs=%s", label, status, canceled, launch, child)
	return status, canceled
}

func TestNextDeskCanceledFlowStillRunningHTTP(t *testing.T) {
	deskSourcesSetup(t, "WORK_FLOW_TEST_DATABASE_URL")
	p := newFlowProbe(t)
	api := deskSourceServers(t, p.pool, p.runtime)
	d := p.start(2)
	p.write(p.confirm(d, 0), 200)
	p.mu.Lock()
	p.started = make(chan struct{}, 1)
	p.release = make(chan struct{})
	p.mu.Unlock()
	done := make(chan error, 1)
	go func() { _, err := p.engine.ClaimAndRunPendingWorkflow(p.ctx); done <- err }()
	defer func() {
		close(p.release)
		select {
		case <-done:
		case <-time.After(8 * time.Second):
			t.Error("worker failed to exit")
		}
	}()
	select {
	case <-p.started:
	case <-time.After(8 * time.Second):
		t.Fatal("child did not start")
	}
	d = p.detail()
	p.deskFlowFacts("before cancel")
	before := deskFlowRows(t, api[0], p.tokens["L"], "L before cancel")
	require.Contains(t, before, "/handover row")
	p.write(p.control(d, "cancel", 0), 200)
	status, canceled := p.deskFlowFacts("after cancel")
	require.True(t, canceled)
	require.Contains(t, []string{"stopping", "reconciling"}, status)
	after := deskFlowRows(t, api[0], p.tokens["L"], "L after cancel")
	require.Contains(t, after, "/handover row", "an unfinished stop left the handover list")
	require.True(t, after["desk/waiting"] != nil || after["desk/verify"] != nil, "an unfinished stop left the workbench")
	p.checkPendingDesk(api, "L", status)
	p.checkPendingDesk(api, "O", status)
}

func TestNextDeskCanceledFlowUnknownLaunchHTTP(t *testing.T) {
	deskSourcesSetup(t, "WORK_FLOW_TEST_DATABASE_URL")
	p := newFlowProbe(t)
	api := deskSourceServers(t, p.pool, p.runtime)
	p.start(1)
	collaboration.FlowUnmappedLaunchForTest(t, p.pool, p.flow, true)
	d := p.detail()
	p.deskFlowFacts("before cancel")
	before := deskFlowRows(t, api[0], p.tokens["L"], "L before cancel")
	require.Contains(t, before, "/handover row")
	p.write(p.control(d, "cancel", 0), 200)
	status, canceled := p.deskFlowFacts("after cancel")
	require.True(t, canceled)
	require.Equal(t, "reconciling", status)
	after := deskFlowRows(t, api[0], p.tokens["L"], "L after cancel")
	require.Contains(t, after, "/handover row", "an unknown launch left the handover list")
	require.NotNil(t, after["desk/verify"], "an unknown launch left the workbench")
	p.checkPendingDesk(api, "L", status)
	p.checkPendingDesk(api, "O", status)
}

func TestNextDeskReplacedLeadUnknownLaunchHTTP(t *testing.T) {
	deskSourcesSetup(t, "WORK_FLOW_TEST_DATABASE_URL")
	p := newFlowProbe(t)
	api := deskSourceServers(t, p.pool, p.runtime)
	p.start(1)
	collaboration.FlowUnmappedLaunchForTest(t, p.pool, p.flow, true)
	p.detail()
	p.deskFlowFacts("before handoff")
	deskFlowRows(t, api[0], p.tokens["L"], "old L before handoff")
	p.recoveryHandoff("L", "outsider")
	status, _ := p.deskFlowFacts("after handoff")
	require.Equal(t, "reconciling", status)
	old := deskFlowRows(t, api[0], p.tokens["L"], "old L after handoff")
	next := deskFlowRows(t, api[0], p.tokens["outsider"], "new L after handoff")
	deskFlowRows(t, api[0], p.tokens["O"], "O after handoff")
	require.False(t, old["/handover cleared"] == true && next["/handover row"] == nil, "old L is told everything is cleared while nobody is shown the unresolved execution")
	require.NotContains(t, old, "/handover row")
	require.NotContains(t, old, "desk/verify")
	p.checkPendingDesk(api, "outsider", status)
	p.checkPendingDesk(api, "O", status)
}

func (p *flowProbe) checkPendingDesk(api [2]http.Handler, who, status string) string {
	t := p.t
	t.Helper()
	lane, kind := "verify", "verify_execution"
	if status == "stopping" {
		lane, kind = "waiting", "wait_stop"
	}
	path := "/desk?source=flows&lane=" + lane
	actions := deskSourceActions(deskSourceRead(t, api[0], p.tokens[who], "flows", path, 200))
	require.Len(t, actions, 1)
	a := actions[0]
	require.Equal(t, kind, a["kind"])
	require.Empty(t, a["allowed_actions"])
	target := flowJSON{"item_id": p.item, "flow_id": p.flow}
	require.Equal(t, target, a["target"])
	ref := a["action_ref"].(string)
	info := deskSourceRead(t, api[1], p.tokens[who], "flows", "/desk/actions/"+ref, 200)
	require.Equal(t, target, info["target"])
	require.Empty(t, info["allowed_actions"])
	deskSourceRead(t, api[1], p.tokens["R1"], "flows", "/desk/actions/"+ref, 404)
	require.Empty(t, deskSourceActions(deskSourceRead(t, api[1], p.tokens["R1"], "flows", path, 200)))
	for _, name := range []string{"/handover", "/closeout"} {
		page := deskSourceRead(t, api[0], p.tokens[who], "flows", name, 200)
		require.Equal(t, false, page["cleared"], name)
		found := 0
		for _, raw := range page["items"].([]any) {
			row := raw.(flowJSON)
			if row["source"] != "flows" {
				continue
			}
			found++
			require.Equal(t, "unresolved", row["state"])
			require.Equal(t, "specialist", row["disposition"])
			require.Equal(t, ref, row["action_ref"])
			require.Equal(t, target, row["target"])
			require.Empty(t, row["allowed_actions"])
			if name == "/closeout" {
				detail := deskSourceRead(t, api[1], p.tokens[who], "flows", name+"/"+row["responsibility_ref"].(string), 200)
				require.Equal(t, target, detail["target"])
				require.Empty(t, detail["allowed_actions"])
			}
		}
		require.Equal(t, 1, found)
		for _, raw := range page["coverage"].([]any) {
			row := raw.(flowJSON)
			if row["source"] == "flows" {
				require.Equal(t, "unresolved", row["state"])
			}
		}
	}
	return ref
}

func TestNextDeskOutstandingStopAfterClosureHTTP(t *testing.T) {
	for _, event := range []string{"cancel", "advance"} {
		t.Run(event, func(t *testing.T) {
			deskSourcesSetup(t, "WORK_FLOW_TEST_DATABASE_URL")
			p := newFlowProbe(t)
			api := deskSourceServers(t, p.pool, p.runtime)
			p.start(1)
			collaboration.FlowUnmappedLaunchForTest(t, p.pool, p.flow, true)
			p.detail()
			if event == "cancel" {
				p.write(flowWrite{"O", "item.cancel", p.root() + "/cancel", p.rev(), flowJSON{"item_id": p.item}, flowJSON{"owner_term": p.terms["O"], "reason_code": "changed_scope"}}, 200)
			} else {
				p.exec("UPDATE work_items SET next_version=next_version+1 WHERE id=$1", p.item)
				p.detail()
			}
			status, canceled := p.deskFlowFacts("after " + event)
			require.Equal(t, "reconciling", status)
			require.True(t, canceled)
			p.checkPendingDesk(api, "L", status)
			p.checkPendingDesk(api, "O", status)
		})
	}
}

func TestNextDeskStopVerifiedHTTP(t *testing.T) {
	deskSourcesSetup(t, "WORK_FLOW_TEST_DATABASE_URL")
	p := newFlowProbe(t)
	api := deskSourceServers(t, p.pool, p.runtime)
	p.write(p.confirm(p.start(2), 0), 200)
	run := flowStageAt(p.detail(), 0)["run_id"]
	claimed, err := p.engine.ClaimAndRunPendingWorkflow(p.ctx)
	require.NoError(t, err)
	require.True(t, claimed)
	resolve := p.unresolvedChild(run)
	d := p.detail()
	require.Equal(t, "reconciling", d["status"])
	p.write(p.control(d, "cancel", 0), 200)
	ref := p.checkPendingDesk(api, "L", "reconciling")
	resolve()
	require.Equal(t, "stopped", p.detail()["status"])
	deskSourceRead(t, api[1], p.tokens["L"], "flows", "/desk/actions/"+ref, 404)
	require.Empty(t, deskSourceActions(deskSourceRead(t, api[0], p.tokens["L"], "flows", "/desk?source=flows&lane=verify", 200)))
}
