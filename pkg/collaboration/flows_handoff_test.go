package collaboration_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
)

func TestFlowHTTPHandoffFindsLatePrivateExecutionAfterItemRetention(t *testing.T) {
	p := newFlowProbe(t)
	p.start(1)
	engine := collaboration.FlowUnmappedLaunchForTest(t, p.pool, p.flow, true)
	p.write(flowWrite{"O", "item.cancel", p.root() + "/cancel", p.rev(), flowJSON{"item_id": p.item}, flowJSON{"owner_term": p.terms["O"], "reason_code": "changed_scope"}}, 200)
	p.count(1, "SELECT count(*) FROM work_flows WHERE id=$1 AND canceled_at IS NOT NULL AND status='reconciling'", p.flow)
	cfg, err := config.Load()
	require.NoError(t, err)
	tick := func() {
		t.Helper()
		finished := make(chan error, 2)
		for range 2 {
			h := collaboration.NewHandler(p.pool, cfg, p.runtime)
			go func() { finished <- h.Tick(p.ctx) }()
		}
		for range 2 {
			require.NoError(t, <-finished)
		}
	}
	p.exec("UPDATE work_items SET body_until=clock_timestamp()-interval '2 seconds',hold_until=clock_timestamp()-interval '1 second' WHERE id=$1", p.item)
	tick()
	p.count(0, "SELECT count(*) FROM work_items WHERE id=$1", p.item)
	p.count(0, "SELECT count(*) FROM work_flows WHERE id=$1", p.flow)
	p.count(0, "SELECT count(*) FROM work_launches WHERE engine_id=$1", engine)
	p.count(1, "SELECT count(*) FROM work_flow_incidents WHERE engine_id=$1 AND closed_at IS NULL AND responsible='core_ops'", engine)
	p.exec("UPDATE work_flow_incidents SET opened_at=clock_timestamp()-interval '29 days 1 hour',next_at=clock_timestamp()-interval '1 second' WHERE engine_id=$1", engine)
	tick()
	p.count(1, `SELECT count(*) FROM work_flow_incidents i JOIN workflow_stage_incidents s ON s.id=i.receipt
        WHERE i.engine_id IS NULL AND i.closed_at IS NOT NULL AND s.engine_id=$1 AND s.closed_at IS NULL AND s.next_at>clock_timestamp()`, engine)
	p.exec(`INSERT INTO workflow_runs(id,user_id,workflow_id,workflow_version_id,status,max_attempts,input)
        VALUES($1,$2,$3,$4,'pending',1,'{"message":"private-plan-0"}')`, engine, p.users["L"], p.wf, p.definition)
	t.Cleanup(func() {
		_, _ = p.pool.Exec(context.Background(), "UPDATE workflow_runs SET status='failed' WHERE id=$1 AND status='pending'", engine)
	})
	review := func() {
		t.Helper()
		p.exec("UPDATE workflow_stage_incidents SET next_at=clock_timestamp()-interval '1 second' WHERE engine_id=$1", engine)
		tick()
	}
	review()
	p.count(0, "SELECT count(*) FROM workflow_run_cancellations WHERE workflow_run_id=$1", engine)
	p.count(1, "SELECT count(*) FROM workflow_runs WHERE id=$1 AND status='pending'", engine)
	p.count(1, "SELECT count(*) FROM workflow_stage_incidents WHERE engine_id=$1 AND closed_at IS NULL", engine)
	p.exec("INSERT INTO workflow_private_runs(run_id,allowed) VALUES($1,false)", engine)
	review()
	p.count(1, "SELECT count(*) FROM workflow_run_cancellations WHERE workflow_run_id=$1", engine)
	p.count(1, "SELECT count(*) FROM workflow_stage_incidents WHERE engine_id=$1 AND closed_at IS NULL", engine)
	p.exec("UPDATE workflow_run_cancellations SET updated_at=clock_timestamp()-interval '10 seconds' WHERE workflow_run_id=$1", engine)
	_, err = p.engine.ReconcileWorkflowCancellations(p.ctx, 100)
	require.NoError(t, err)
	review()
	p.count(1, "SELECT count(*) FROM workflow_runs WHERE id=$1 AND status='canceled'", engine)
	p.count(1, "SELECT count(*) FROM workflow_stage_incidents WHERE engine_id=$1 AND closed_at IS NOT NULL", engine)
	p.exec("UPDATE workflow_stage_incidents SET closed_at=clock_timestamp()-interval '169 hours' WHERE engine_id=$1", engine)
	tick()
	p.count(0, "SELECT count(*) FROM workflow_stage_incidents WHERE engine_id=$1", engine)
	require.Empty(t, p.received)
}
