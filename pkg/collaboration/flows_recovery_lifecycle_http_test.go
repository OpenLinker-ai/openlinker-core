package collaboration_test

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workflow"
)

func (p *flowProbe) recoveryHandoff(from, to string) {
	p.t.Helper()
	offered := p.write(flowWrite{"O", "offer.issue", p.root() + "/offers", p.rev(), flowJSON{"item_id": p.item}, flowJSON{
		"owner_term": p.terms["O"], "slot": "L", "reason_code": "handoff", "incumbent": flowJSON{"term_id": p.terms[from], "term_version": 1}, "replace": nil}}, 201)
	p.write(flowWrite{to, "offer.apply", "/offers/apply", "", flowJSON{}, flowJSON{"token": offered["fragment"]}}, 200)
	ref := flowJSON{"offer_id": offered["offer_id"]}
	path := "/offers/" + offered["offer_id"].(string)
	request := p.get(to, path, 200)
	p.write(flowWrite{"O", "offer.verify", path + "/verify", fmt.Sprint("F", request["version"]), ref, flowJSON{
		"owner_term": p.terms["O"], "slot": "L", "applicant_ref": request["applicant_ref"], "check_code": request["check_code"]}}, 200)
	verified := p.get(to, path, 200)
	accepted := p.write(flowWrite{to, "offer.accept", path + "/accept", fmt.Sprint("F", verified["version"]), ref, flowJSON{
		"slot": "L", "brief_ref": verified["brief_ref"], "effects_ref": verified["effects_ref"]}}, 200)
	require.NotEqual(p.t, p.terms[to], accepted["term_id"])
	p.terms[to] = accepted["term_id"].(string)
}

func TestFlowHTTPRecoveryUnknownAcrossModesAndExpiry(t *testing.T) {
	p := newFlowProbe(t)
	d := p.start(2)
	confirm := p.confirm(d, 0)
	key := p.check("reserve original", p.ticket(confirm), 201)["key"].(string)
	engine := collaboration.FlowUnmappedLaunchForTest(t, p.pool, p.flow, true)
	cfg, err := config.Load()
	require.NoError(t, err)
	h := collaboration.NewHandler(p.pool, cfg, p.runtime)
	setMode := func(mode string) error {
		next := *cfg
		next.WorkItemsMode = mode
		return collaboration.ChangeMode(p.ctx, p.pool, &next)
	}
	defer func() {
		require.NoError(t, setMode("drain"))
		require.NoError(t, setMode("on"))
	}()
	path := p.root() + "/flows/" + p.flow
	check := func(who string) {
		t.Helper()
		for replica := range p.api {
			view := p.check("unresolved flow", p.request(replica, who, path, "", "", nil), 200)
			require.Equal(t, flowJSON{"item_id": p.item, "flow_id": p.flow, "status": "reconciling",
				"blocked": true, "paused": false, "is_executor": false, "version": view["version"], "plan_revision": float64(1)}, view)
		}
	}
	unresolved := func() {
		t.Helper()
		p.count(1, `SELECT count(*) FROM work_flows f JOIN work_launches l ON l.flow_id=f.id
   JOIN work_stops s ON s.launch_id=l.id WHERE f.id=$1 AND f.status='reconciling' AND f.canceled_at IS NOT NULL
   AND l.engine_id=$2 AND l.ordinal=1 AND l.generation=1 AND l.state='unknown' AND l.run_id IS NULL
   AND s.child_run_id IS NULL AND s.status='unknown' AND s.responsible='core_ops'`, p.flow, engine)
		p.count(1, "SELECT count(*) FROM work_launches WHERE flow_id=$1 AND ordinal=2 AND state='sealed' AND run_id IS NULL", p.flow)
		p.count(1, "SELECT count(*) FROM work_flows WHERE item_id=$1", p.item)
		p.count(0, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", p.wf)
		p.count(0, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", p.item)
	}
	p.recoveryHandoff("L", "outsider")
	unresolved()
	check("outsider")
	p.get("L", path, 404)
	p.check("retired holder", p.send(1, confirm, key), 404)
	p.recoveryHandoff("outsider", "L")
	check("L")
	p.write(p.create(1), 409)
	p.write(p.preview(), 409)
	unresolved()
	require.NoError(t, setMode("blocked"))
	p.get("L", path, 404)
	p.exec("UPDATE work_stops SET created_at=clock_timestamp()-interval '25 hours',next_at=clock_timestamp() WHERE launch_id=(SELECT id FROM work_launches WHERE engine_id=$1)", engine)
	p.exec("UPDATE work_flows SET next_at=clock_timestamp() WHERE id=$1", p.flow)
	require.NoError(t, h.Tick(p.ctx))
	unresolved()
	p.count(1, `SELECT count(*) FROM work_stops s JOIN work_launches l ON l.id=s.launch_id
 WHERE l.engine_id=$1 AND s.escalated_at IS NOT NULL AND s.next_at>s.observed_at+interval '23 hours'`, engine)
	require.NoError(t, setMode("drain"))
	require.NoError(t, h.Tick(p.ctx))
	check("L")
	unresolved()
	p.windows["O"] = p.get("O", "/capabilities", 200)["intent_window"].(string)
	p.write(flowWrite{"O", "item.cancel", p.root() + "/cancel", p.rev(), flowJSON{"item_id": p.item}, flowJSON{"owner_term": p.terms["O"], "reason_code": "changed_scope"}}, 200)
	unresolved()
	p.exec("UPDATE work_items SET body_until=clock_timestamp() WHERE id=$1", p.item)
	require.NoError(t, h.Tick(p.ctx))
	p.get("L", path, 404)
	p.count(1, "SELECT count(*) FROM work_items WHERE id=$1 AND cleared_at IS NOT NULL", p.item)
	p.count(0, "SELECT count(*) FROM work_flows WHERE id=$1", p.flow)
	p.count(0, "SELECT count(*) FROM work_launches WHERE engine_id=$1", engine)
	incident := func() {
		t.Helper()
		p.count(1, `SELECT count(*) FROM work_flow_incidents WHERE engine_id=$1 AND closed_at IS NULL
   AND responsible='core_ops' AND escalated_at IS NOT NULL AND receipt IS NULL AND next_at>clock_timestamp()`, engine)
		require.ErrorContains(t, setMode("off"), "drain_incomplete")
	}
	incident()
	p.exec("UPDATE work_items SET hold_until=clock_timestamp() WHERE id=$1", p.item)
	p.exec("UPDATE work_flow_incidents SET next_at=clock_timestamp() WHERE engine_id=$1", engine)
	require.NoError(t, h.Tick(p.ctx))
	p.count(0, "SELECT count(*) FROM work_items WHERE id=$1", p.item)
	incident()
	p.exec("UPDATE work_flow_incidents SET opened_at=clock_timestamp()-interval '29 days 1 hour',next_at=clock_timestamp() WHERE engine_id=$1", engine)
	require.NoError(t, h.Tick(p.ctx))
	p.count(1, `SELECT count(*) FROM work_flow_incidents i JOIN workflow_stage_incidents r ON r.id=i.receipt
 WHERE r.engine_id=$1 AND r.responsible='engine_ops' AND r.closed_at IS NULL AND i.closed_at IS NOT NULL AND i.engine_id IS NULL`, engine)
	require.ErrorContains(t, setMode("off"), "drain_incomplete")
	p.count(0, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", p.wf)
	require.Empty(t, p.received)
}

func (p *flowProbe) unresolvedChild(parent any) func() {
	p.t.Helper()
	p.exec(`INSERT INTO workflow_step_stops(workflow_run_id,workflow_node_id,attempt,child_run_id,reason,state,finished_at)
 SELECT workflow_run_id,workflow_node_id,attempt,run_id,'workflow_cancel','unconfirmed',clock_timestamp()
 FROM workflow_run_steps WHERE workflow_run_id=$1 AND status='success'`, parent)
	p.count(1, `SELECT count(*) FROM workflow_step_stops s JOIN workflow_private_children c
 ON c.workflow_run_id=s.workflow_run_id AND c.run_id=s.child_run_id WHERE s.workflow_run_id=$1 AND s.state='unconfirmed'`, parent)
	return func() {
		p.t.Helper()
		p.exec("UPDATE workflow_step_stops SET state='stopped',finished_at=clock_timestamp() WHERE workflow_run_id=$1 AND state='unconfirmed'", parent)
		p.count(1, "SELECT count(*) FROM workflow_step_stops WHERE workflow_run_id=$1 AND state='stopped'", parent)
	}
}

func TestFlowHTTPRecoveryChildProofBeforeManualDelivery(t *testing.T) {
	p := newFlowProbe(t)
	p.write(p.confirm(p.start(2), 0), 200)
	run := flowStageAt(p.detail(), 0)["run_id"]
	claimed, err := p.engine.ClaimAndRunPendingWorkflow(p.ctx)
	require.NoError(t, err)
	require.True(t, claimed)
	p.count(1, "SELECT count(*) FROM workflow_runs WHERE id=$1 AND status='success'", run)
	resolve := p.unresolvedChild(run)
	d := p.detail()
	require.Equal(t, "reconciling", d["status"])
	p.write(p.preview(), 409)
	p.write(p.control(d, "cancel", 0), 200)
	require.Equal(t, "reconciling", p.detail()["status"])
	p.write(p.preview(), 409)
	p.write(p.create(1), 409)
	p.count(0, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", p.item)
	resolve()
	d = p.detail()
	require.Equal(t, "stopped", d["status"])
	require.Equal(t, false, d["blocked"])
	p.count(0, `SELECT count(*) FROM work_stops s JOIN work_launches l ON l.id=s.launch_id
 WHERE l.flow_id=$1 AND s.status NOT IN ('stopped','natural','absent')`, p.flow)
	p.count(1, "SELECT count(*) FROM work_launches WHERE flow_id=$1 AND state='sealed' AND ordinal=2", p.flow)
	p.count(0, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", p.item)
	preview := p.preview()
	p.write(p.submit(preview, p.write(preview, 201)), 201)
	p.count(1, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", p.item)
	p.count(1, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", p.wf)
}

func TestFlowHTTPRecoveryRequiresLocalEngine(t *testing.T) {
	url := os.Getenv("WORK_FLOW_PEER_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("WORK_FLOW_PEER_TEST_DATABASE_URL requires a second disposable Core PostgreSQL database")
	}
	p := newFlowProbe(t)
	peer, err := pgxpool.New(p.ctx, url)
	require.NoError(t, err)
	defer peer.Close()
	local, remote := p.pool.Config().ConnConfig, peer.Config().ConnConfig
	require.NotEqual(t, local.Database, remote.Database)
	require.Equal(t, local.Host, remote.Host)
	require.Equal(t, local.Port, remote.Port)
	cfg, err := config.Load()
	require.NoError(t, err)
	cfg.DatabaseURL = url
	wf := workflow.NewService(peer, runtime.NewService(peer, cfg))
	actor, agent := uuid.MustParse(p.users["L"]), uuid.MustParse(p.agent)
	var endpoint string
	require.NoError(t, p.pool.QueryRow(p.ctx, "SELECT endpoint_url FROM agents WHERE id=$1", agent).Scan(&endpoint))
	_, err = peer.Exec(p.ctx, `INSERT INTO users(id,email,display_name,password_hash,is_creator,creator_verified)
 VALUES($1,$2,'flow peer','synthetic',true,true)`, actor, actor.String()+"@example.invalid")
	require.NoError(t, err)
	_, err = peer.Exec(p.ctx, `INSERT INTO agents(id,creator_id,slug,name,description,endpoint_url,price_per_call_cents,tags,lifecycle_status,visibility,certification_status)
 VALUES($1,$2,$3,'Peer worker','test',$4,0,'{}','active','private','unreviewed')`, agent, actor, "peer-"+p.agent[:12], endpoint)
	require.NoError(t, err)
	_, err = peer.Exec(p.ctx, `INSERT INTO agent_availability_snapshots(agent_id,availability_status,last_successful_run_at,last_checked_at,consecutive_failures)
 VALUES($1,'healthy',now(),now(),0)`, agent)
	require.NoError(t, err)
	other, err := wf.CreateWorkflow(p.ctx, actor, &workflow.CreateWorkflowRequest{Name: "Peer definition", Nodes: []workflow.WorkflowNodeRequest{{Key: "worker", Title: "Peer", AgentID: agent}}})
	require.NoError(t, err)
	tx, err := peer.Begin(p.ctx)
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	policy, err := wf.CheckWorkStage(p.ctx, tx, actor, workflow.WorkStage{WorkflowID: uuid.MustParse(other.ID), DefinitionID: uuid.MustParse(other.VersionID), Version: 1, ExpectedCurrentVersion: 1, MaxAttempts: 1})
	require.NoError(t, err)
	require.NotEmpty(t, policy)
	require.NoError(t, tx.Rollback(p.ctx))
	external := p.create(1)
	stage := external.input["stages"].([]any)[0].(flowJSON)
	stage["workflow_id"], stage["definition_id"] = other.ID, other.VersionID
	p.write(external, 409)
	stage["reported_state"] = "not_created"
	p.write(external, 422)
	p.count(0, "SELECT count(*) FROM work_flows WHERE item_id=$1", p.item)
	preview := p.preview()
	delivered := p.write(p.submit(preview, p.write(preview, 201)), 201)
	review := p.root() + "/reviews/" + delivered["review_id"].(string)
	detail := p.get("R1", review, 200)
	p.write(flowWrite{"R1", "review.decide", review + "/decision", detail["revision"].(string), flowJSON{"item_id": p.item, "review_id": delivered["review_id"]}, flowJSON{
		"base": detail["base"], "decision": flowJSON{"outcome": "changes_requested", "criterion_ids": []any{"K1"}, "reason": "new local plan"}}}, 200)
	p.count(1, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", p.item)
	p.start(1)
	key := collaboration.FlowUnmappedLaunchForTest(t, p.pool, p.flow, true)
	for replica := range p.api {
		var absent bool
		require.NoError(t, peer.QueryRow(p.ctx, "SELECT NOT EXISTS(SELECT FROM workflow_runs WHERE id=$1)", key).Scan(&absent))
		require.True(t, absent)
		d := p.check("observe only", p.request(replica, "L", p.root()+"/flows/"+p.flow, "", "", nil), 200)
		require.Equal(t, "reconciling", d["status"])
		require.Equal(t, []any{"flow.cancel"}, d["allowed_actions"])
		require.Nil(t, flowStageAt(d, 0)["run_id"])
		retry := p.control(d, "retry", 0)
		retry.input["stage_id"] = flowStageAt(d, 0)["stage_id"]
		retry.input["stages"] = p.draft(1)
		p.write(retry, 409)
		p.write(p.confirm(d, 0), 409)
		p.write(p.preview(), 409)
		p.count(1, "SELECT count(*) FROM work_launches WHERE flow_id=$1 AND engine_id=$2 AND generation=1 AND state='unknown'", p.flow, key)
		p.count(0, "SELECT count(*) FROM workflow_runs WHERE user_id=$1", actor)
	}
	var count int
	require.NoError(t, peer.QueryRow(p.ctx, "SELECT count(*) FROM workflow_runs WHERE user_id=$1", actor).Scan(&count))
	require.Zero(t, count)
	require.Empty(t, p.received)
}

func (p *flowProbe) revisedDefinition() string {
	p.t.Helper()
	current, err := p.engine.UpdateWorkflow(p.ctx, uuid.MustParse(p.users["L"]), uuid.MustParse(p.wf), 1, &workflow.UpdateWorkflowRequest{
		Name: "Rechecked", Nodes: []workflow.WorkflowNodeRequest{{Key: "worker", Title: "Replacement", AgentID: uuid.MustParse(p.agent)}}})
	require.NoError(p.t, err)
	require.NotEqual(p.t, p.definition, current.VersionID)
	return current.VersionID
}

func (p *flowProbe) regenerate(d flowJSON, from int, revision string) flowWrite {
	p.t.Helper()
	retry := p.control(d, "retry", from)
	retry.input["stage_id"] = flowStageAt(d, from)["stage_id"]
	stages := p.draft(len(d["stages"].([]any)) - from)
	for j, raw := range stages {
		stage := raw.(flowJSON)
		stage["input"] = flowJSON{"message": fmt.Sprint("replacement-plan-", from+j)}
		stage["max_attempts"] = 2
		if revision != "" {
			stage["definition_id"] = revision
			stage["version"] = 2
			stage["expected_current_version"] = 2
		}
	}
	retry.input["stages"] = stages
	return retry
}

func (p *flowProbe) replacementQuestion(d flowJSON, index int, oldGate any) flowJSON {
	t := p.t
	t.Helper()
	ask := p.question(d, index)
	ask.input["question"] = fmt.Sprint("new-question-", index)
	ask.input["evidence"] = fmt.Sprint("new-evidence-", index)
	ask.input["options"].([]any)[1].(flowJSON)["input"] = flowJSON{"message": fmt.Sprint("new-selection-", index)}
	p.write(ask, 201)
	waiting := p.detail()
	gate := flowGateAt(waiting, index)
	require.NotEqual(t, oldGate, gate["gate_id"])
	require.Nil(t, gate["choice"])
	require.Nil(t, flowStageAt(waiting, index)["run_id"])
	require.Equal(t, "pending", gate["status"])
	p.write(p.confirm(waiting, index), 409)
	answer := p.answer(waiting, index, "select")
	answer.input["choice"] = "B"
	foreign := answer
	foreign.actor = "outsider"
	p.write(foreign, 404)
	p.get("O", fmt.Sprint("/gates/", gate["gate_id"]), 404)
	designated := p.get("R1", fmt.Sprint("/gates/", gate["gate_id"]), 200)
	require.Equal(t, ask.input["question"], designated["question"])
	require.Equal(t, ask.input["evidence"], designated["evidence"])
	p.write(answer, 200)
	ready := p.detail()
	approved := flowGateAt(ready, index)
	require.Equal(t, "B", approved["choice"])
	require.Equal(t, "answered", approved["status"])
	require.Equal(t, false, approved["send_note"])
	require.Nil(t, flowStageAt(ready, index)["run_id"])
	return ready
}

func (p *flowProbe) recoverAfterExpiredInput(original flowJSON) {
	t := p.t
	t.Helper()
	oldGate := flowGateAt(original, 1)["gate_id"]
	p.get("R1", fmt.Sprint("/gates/", oldGate), 404)
	d := p.detail()
	require.Equal(t, "stopped", d["status"])
	p.count(1, "SELECT count(*) FROM work_gates WHERE id=$1 AND status='expired' AND consumed_at IS NULL", oldGate)
	p.count(1, "SELECT count(*) FROM work_launches WHERE flow_id=$1 AND ordinal=2 AND state='sealed' AND run_id IS NULL", p.flow)
	p.count(1, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", p.wf)
	p.write(p.confirm(original, 1), 409)
	firstFlow := p.flow
	p.write(p.confirm(p.start(2), 0), 200)
	require.NotEqual(t, firstFlow, p.flow)
	ready := p.replacementQuestion(p.drive(0), 1, oldGate)
	p.write(p.confirm(original, 1), 409)
	p.write(p.confirm(ready, 1), 200)
	require.Equal(t, "completed", p.drive(1)["status"])
	p.count(1, `SELECT count(*) FROM workflow_runs r JOIN work_launches l ON r.id=l.engine_id
 WHERE l.flow_id=$1 AND l.ordinal=2 AND r.input->>'message'='new-selection-1' AND r.status='success'`, p.flow)
	p.count(0, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", p.item)
}

func TestFlowHTTPRecoveryExpiryAndActualCreation(t *testing.T) {
	for _, step := range []string{"paused", "inserting"} {
		t.Run(step, func(t *testing.T) {
			p := newFlowProbe(t)
			p.write(p.confirm(p.start(2), 0), 200)
			plan := p.drive(0)
			var engine string
			require.NoError(t, p.pool.QueryRow(p.ctx, "SELECT engine_id::text FROM work_launches WHERE flow_id=$1 AND ordinal=2", p.flow).Scan(&engine))
			seq := "flow_expiry_" + uuid.NewString()[:8]
			if step == "inserting" {
				p.exec(fmt.Sprintf(`CREATE SEQUENCE %[1]s;
   CREATE FUNCTION %[1]s() RETURNS trigger LANGUAGE plpgsql AS $$
   DECLARE deadline timestamptz;
   BEGIN
    SELECT g.confirm_by INTO STRICT deadline FROM work_launches l JOIN work_gates g ON g.stage_id=l.stage_id
    WHERE l.engine_id=NEW.id AND g.status='answered';
    IF clock_timestamp()<deadline THEN PERFORM nextval('%[1]s'); END IF;
    PERFORM pg_sleep(GREATEST(EXTRACT(EPOCH FROM deadline-clock_timestamp()),0));
    RETURN NEW;
   END $$;
   CREATE TRIGGER %[1]s AFTER INSERT ON workflow_runs FOR EACH ROW WHEN(NEW.id='%[2]s'::uuid)
   EXECUTE FUNCTION %[1]s()`, seq, engine))
				t.Cleanup(func() {
					_, err := p.pool.Exec(context.Background(), "DROP FUNCTION "+seq+"() CASCADE; DROP SEQUENCE "+seq)
					require.NoError(t, err)
				})
			}
			question := p.question(plan, 1)
			var deadline string
			require.NoError(t, p.pool.QueryRow(p.ctx, `SELECT to_char((clock_timestamp()+interval '3 seconds') AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"')`).Scan(&deadline))
			question.input["material_until"] = deadline
			p.write(question, 201)
			waiting := p.detail()
			if step == "paused" {
				p.write(p.control(waiting, "pause", 1), 200)
			}
			p.write(p.answer(waiting, 1, "select"), 200)
			ready := p.detail()
			w := p.confirm(ready, 1)
			ticket := p.check("issue before expiration", p.ticket(w), 201)
			if step == "paused" {
				p.exec("SELECT pg_sleep(GREATEST(EXTRACT(EPOCH FROM $1::timestamptz-clock_timestamp()),0))", deadline)
			}
			failed := p.check("must roll back on expiry", p.send(1, w, ticket["key"].(string)), 410)
			require.Equal(t, "gate_expired", failed["error"].(flowJSON)["details"].(flowJSON)["reason"])
			if step == "inserting" {
				p.count(1, "SELECT count(*) FROM "+seq+" WHERE is_called AND last_value=1")
			} else {
				p.write(p.control(ready, "resume", 1), 410)
			}
			p.count(0, "SELECT count(*) FROM workflow_runs WHERE id=$1", engine)
			p.count(0, "SELECT count(*) FROM workflow_private_runs WHERE run_id=$1", engine)
			p.count(0, "SELECT count(*) FROM work_operations WHERE op_ref=$1 AND state='committed'", ticket["op_ref"])
			p.count(0, "SELECT count(*) FROM work_gates WHERE id=$1 AND consumed_at IS NOT NULL", flowGateAt(ready, 1)["gate_id"])
			p.recoverAfterExpiredInput(ready)
		})
	}
}

func TestFlowHTTPRecoveryPausedDefinitionRequiresNewAnswer(t *testing.T) {
	p := newFlowProbe(t)
	p.write(p.confirm(p.start(2), 0), 200)
	plan := p.drive(0)
	p.write(p.question(plan, 1), 201)
	waiting := p.detail()
	p.write(p.control(waiting, "pause", 1), 200)
	p.write(p.answer(waiting, 1, "select"), 200)
	ready := p.detail()
	old := flowGateAt(ready, 1)["gate_id"]
	oldConfirm := p.confirm(ready, 1)
	fresh := p.revisedDefinition()
	changed := p.detail()
	require.Equal(t, true, changed["paused"])
	require.Equal(t, "needs_replan", changed["status"])
	p.write(oldConfirm, 409)
	p.write(p.regenerate(changed, 1, fresh), 409)
	p.write(p.control(changed, "resume", 1), 200)
	changed = p.detail()
	p.write(p.regenerate(changed, 1, ""), 409)
	p.write(p.regenerate(changed, 1, fresh), 200)
	replanned := p.detail()
	require.Equal(t, flowStageAt(plan, 0)["run_id"], flowStageAt(replanned, 0)["run_id"])
	require.Nil(t, flowStageAt(replanned, 1)["gate"])
	require.Equal(t, fresh, flowStageAt(replanned, 1)["definition_id"])
	p.write(oldConfirm, 409)
	p.count(1, "SELECT count(*) FROM work_gates WHERE id=$1 AND status='closed' AND consumed_at IS NULL", old)
	p.count(1, "SELECT count(*) FROM work_launches WHERE flow_id=$1 AND ordinal=2 AND generation=1 AND state='sealed' AND run_id IS NULL", p.flow)
	ready = p.replacementQuestion(replanned, 1, old)
	p.write(p.confirm(ready, 1), 200)
	require.Equal(t, "completed", p.drive(1)["status"])
	p.count(1, `SELECT count(*) FROM workflow_runs r JOIN work_launches l ON l.run_id=r.id
 WHERE l.flow_id=$1 AND l.generation=2 AND r.workflow_version_id=$2 AND r.max_attempts=2 AND r.input->>'message'='new-selection-1'`, p.flow, fresh)
}

func TestFlowHTTPRecoveryReplanThreeFreshStages(t *testing.T) {
	p := newFlowProbe(t)
	cfg, err := config.Load()
	require.NoError(t, err)
	h := collaboration.NewHandler(p.pool, cfg, p.runtime)
	var oldPolicy string
	require.NoError(t, p.pool.QueryRow(p.ctx, "SELECT work_target_policy(a) FROM agents a WHERE id=$1", p.agent).Scan(&oldPolicy))
	type priorReceipt struct {
		write  flowWrite
		key    string
		result any
	}
	var delayed []priorReceipt
	commit := func(w flowWrite) {
		t.Helper()
		key := p.check("issue first-generation gate", p.ticket(w), 201)["key"].(string)
		result := p.check("first generation", p.send(0, w, key), 200)
		require.Equal(t, false, result["replayed"])
		delayed = append(delayed, priorReceipt{w, key, result["result"]})
	}
	d := p.start(3)
	p.write(p.confirm(d, 0), 200)
	d = p.drive(0)
	for j := 1; j < 3; j++ {
		p.write(p.question(d, j), 201)
		commit(p.answer(p.detail(), j, "select"))
		commit(p.confirm(p.detail(), j))
		d = p.drive(j)
	}
	require.Equal(t, "completed", d["status"])
	require.NotNil(t, flowStageAt(d, 2)["output"])
	original := d
	resolve := p.unresolvedChild(flowStageAt(original, 2)["run_id"])
	p.write(p.regenerate(original, 0, ""), 409)
	p.count(0, "SELECT count(*) FROM work_stages WHERE flow_id=$1 AND generation>1", p.flow)
	resolve()
	p.exec(`INSERT INTO agent_capabilities(agent_id,input_schema,output_schema) VALUES($1,'{"type":"object"}','{"type":"object"}')
		ON CONFLICT(agent_id) DO UPDATE SET version=agent_capabilities.version+1`, p.agent)
	p.count(1, "SELECT count(*) FROM agents a WHERE id=$1 AND work_target_policy(a)<>$2", p.agent, oldPolicy)
	definition := p.revisedDefinition()
	p.write(p.regenerate(original, 0, ""), 409)
	p.count(3, "SELECT count(*) FROM work_stages WHERE flow_id=$1 AND generation=1 AND is_current AND status='success'", p.flow)
	p.write(p.regenerate(original, 0, definition), 200)
	d = p.detail()
	require.EqualValues(t, 2, d["plan_revision"])
	p.count(3, "SELECT count(*) FROM work_launches WHERE flow_id=$1 AND generation=2 AND state='reserved' AND run_id IS NULL", p.flow)
	p.count(3, `SELECT count(*) FROM work_stages a JOIN work_stages b ON a.flow_id=b.flow_id AND a.ordinal=b.ordinal
 WHERE a.flow_id=$1 AND a.generation=1 AND NOT a.is_current AND a.status='success' AND b.generation=2 AND b.is_current
 AND a.id<>b.id AND a.input_ref<>b.input_ref AND a.policy<>b.policy AND b.max_attempts=2 AND b.definition_id=$2`, p.flow, definition)
	p.count(0, "SELECT count(*) FROM work_gates g JOIN work_stages s ON s.id=g.stage_id WHERE s.flow_id=$1 AND s.generation=2 AND s.ordinal>1", p.flow)
	for j := range 3 {
		before := p.detail()
		p.exec("UPDATE work_flows SET next_at=clock_timestamp() WHERE id=$1", p.flow)
		require.NoError(t, h.Tick(p.ctx))
		for _, record := range delayed {
			replay := p.check("first-generation replay", p.send(1, record.write, record.key), 200)
			require.Equal(t, true, replay["replayed"])
			require.Equal(t, record.result, replay["result"])
			require.EqualValues(t, 1, replay["result"].(flowJSON)["generation"])
			p.write(record.write, 409)
		}
		require.Equal(t, before, p.detail())
		p.count(3+j, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", p.wf)
		for k := j; k < 3; k++ {
			next := flowStageAt(before, k)
			require.EqualValues(t, 2, next["generation"])
			require.NotEqual(t, flowStageAt(original, k)["stage_id"], next["stage_id"])
			require.Nil(t, next["run_id"])
			require.Nil(t, next["output"])
			if k > 0 {
				require.Nil(t, next["gate"])
			}
		}
		if j == 0 {
			d = before
		} else {
			oldGate := flowGateAt(original, j)["gate_id"]
			p.get("R1", fmt.Sprint("/gates/", oldGate), 404)
			stale := p.question(before, j)
			stale.input["upstream_generation"] = 1
			p.write(stale, 409)
			d = p.replacementQuestion(before, j, oldGate)
		}
		gate := flowGateAt(d, j)
		require.EqualValues(t, 2, gate["generation"])
		require.EqualValues(t, 2, gate["plan_revision"])
		require.Equal(t, definition, gate["definition_id"])
		require.EqualValues(t, 2, gate["max_attempts"])
		stale := p.confirm(d, j)
		stale.input["generation"] = 1
		p.write(stale, 409)
		altered := p.confirm(d, j)
		altered.input["input"] = flowJSON{"message": "unreviewed"}
		p.write(altered, 422)
		p.count(3+j, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1", p.wf)
		p.count(1, "SELECT count(*) FROM work_gates WHERE id=$1 AND status='answered' AND consumed_at IS NULL", gate["gate_id"])
		p.write(p.confirm(d, j), 200)
		p.count(1, `SELECT count(*) FROM workflow_private_runs k JOIN work_launches l ON l.run_id=k.run_id
			JOIN agents a ON a.id=$2 WHERE l.flow_id=$1 AND l.generation=2 AND l.ordinal=$3 AND k.allowed
			AND k.targets->>a.id::text=work_target_policy(a)`, p.flow, p.agent, j+1)
		p.count(3, `SELECT count(*) FROM workflow_private_runs k JOIN work_launches l ON l.run_id=k.run_id
			WHERE l.flow_id=$1 AND l.generation=1 AND NOT k.allowed AND k.targets='{}'`, p.flow)
		d = p.drive(j)
		require.NotEqual(t, flowStageAt(original, j)["run_id"], flowStageAt(d, j)["run_id"])
		if j < 2 {
			require.Equal(t, "planning", d["status"])
		}
	}
	require.Equal(t, "completed", d["status"])
	require.Equal(t, false, d["blocked"])
	p.count(6, "SELECT count(*) FROM workflow_runs WHERE workflow_id=$1 AND status='success'", p.wf)
	p.count(3, `SELECT count(*) FROM workflow_runs r JOIN workflow_private_runs k ON r.id=k.run_id
 JOIN work_launches l ON l.run_id=r.id JOIN work_gates g ON g.id=l.gate_id
 WHERE l.flow_id=$1 AND l.generation=2 AND NOT k.allowed AND k.targets='{}'
 AND r.workflow_version_id=$2 AND r.max_attempts=2 AND g.plan_revision=2 AND g.status='consumed' AND g.consumed_at<g.confirm_by
 AND (l.ordinal=1 OR (g.member_id=$3 AND g.answer_term=$4 AND g.upstream_generation=2 AND g.choice='B'))
 AND r.input->>'message'=CASE l.ordinal WHEN 1 THEN 'replacement-plan-0' WHEN 2 THEN 'new-selection-1' ELSE 'new-selection-2' END`, p.flow, definition, p.member, p.terms["R1"])
	p.count(2, `SELECT count(*) FROM work_gates g JOIN work_stages s ON s.id=g.stage_id
 WHERE s.flow_id=$1 AND NOT s.is_current AND s.generation=1 AND g.status='consumed' AND g.choice='A'`, p.flow)
	p.count(0, "SELECT count(*) FROM work_deliveries WHERE item_id=$1", p.item)
	p.mu.Lock()
	received := append([]string{}, p.received...)
	p.mu.Unlock()
	require.Len(t, received, 6)
	for j, marker := range []string{"replacement-plan-0", "new-selection-1", "new-selection-2"} {
		require.Contains(t, received[3+j], marker)
		for _, excluded := range []string{"private-decision-marker", "private-plan-", "private-note-marker", "private-derived-marker", "new-evidence-", "new-question-"} {
			require.NotContains(t, received[3+j], excluded)
		}
	}
}
