package collaboration

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestFlowUnknownLaunchNeverReleasesOnInterruptionOrHandoff(t *testing.T) {
	p := flowDB(t)
	tx, err := p.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	c := &command{ctx: t.Context(), tx: tx, pool: p}
	exec := func(q string, args ...any) {
		t.Helper()
		_, err := tx.Exec(c.ctx, q, args...)
		require.NoError(t, err)
	}
	count := func(n int, q string, args ...any) {
		t.Helper()
		var got int
		require.NoError(t, tx.QueryRow(c.ctx, q, args...).Scan(&got))
		require.Equal(t, n, got, q)
	}
	exec(`UPDATE work_mode SET mode='on',ready=true,verified=true,extensions='{"sessions":"on","flows":"on"}' WHERE singleton`)
	require.NoError(t, c.loadMode(" FOR SHARE", true))
	base, _, err := governanceCounts(c.ctx, tx)
	require.NoError(t, err)
	checkUnknown := func(delta int64) {
		t.Helper()
		inventory, _, err := governanceCounts(c.ctx, tx)
		require.NoError(t, err)
		pending := inventory["unknown_executions"]
		require.True(t, pending.BlocksOff)
		require.Equal(t, base["unknown_executions"].Count+delta, pending.Count)
		if delta != 0 {
			require.False(t, inventory.drained())
			require.ErrorContains(t, governanceCheckDrain(c.ctx, tx), "drain_incomplete")
		} else if base.drained() {
			require.NoError(t, governanceCheckDrain(c.ctx, tx))
		}
	}
	owner, lead, seat, flowID, stage, session, engine := id(), id(), id(), id(), id(), id(), id()
	for _, user := range []string{owner, lead} {
		exec("INSERT INTO users(id,email,password_hash,display_name) VALUES($1,$2,'fixture','flow')", user, user+"@example.invalid")
	}
	i := &item{ID: id(), State: "working", OwnerID: owner, NextVersion: 1}
	exec("INSERT INTO work_items(id,item_code,owner_id,state,mode,policy,brief,brief_ref) VALUES($1,$2,$3,'working','request','independent','{}',$2)", i.ID, id(), owner)
	exec("INSERT INTO work_terms(item_id,slot,user_id,epoch,term_code,person_ref,from_seq) VALUES($1,'O',$2,1,$3,$3,1)", i.ID, owner, id())
	exec("INSERT INTO work_terms(id,item_id,slot,user_id,epoch,term_code,person_ref,from_seq) VALUES($1,$2,'L',$3,1,$4,$4,1)", seat, i.ID, lead, id())
	exec("INSERT INTO work_flows(id,item_id,executor_term,session_id,incarnation,delivery_version,status) VALUES($1,$2,$3,$4,$5,1,'reconciling')", flowID, i.ID, seat, session, c.incarnation)
	exec(`INSERT INTO work_stages(id,flow_id,ordinal,generation,workflow_id,definition_id,version,expected_current_version,input,input_ref,max_attempts,policy,status)
		VALUES($1,$2,1,1,$3,$4,1,1,'{"confidential":"private"}','bound',1,'policy','unknown')`, stage, flowID, id(), id())
	exec(`INSERT INTO work_launches(deployment,flow_id,stage_id,ordinal,generation,engine_id)
		VALUES($1,$2,$3,1,1,$4)`, c.deployment, flowID, stage, engine)
	exec("UPDATE work_launches SET state='unknown' WHERE engine_id=$1", engine)
	checkUnknown(1)
	blocked, err := flowBlocked(c, i.ID)
	require.NoError(t, err)
	require.True(t, blocked)
	require.NoError(t, flowEndSession(c, session, ""))
	require.NoError(t, flowEndSession(c, session, ""))
	count(1, "SELECT count(*) FROM work_stops s JOIN work_launches l ON l.id=s.launch_id WHERE l.engine_id=$1 AND s.status='unknown' AND s.responsible='core_ops'", engine)
	checkUnknown(1)
	exec("UPDATE work_mode SET mode='blocked' WHERE singleton")
	require.NoError(t, c.loadMode("", true))
	require.NoError(t, flowMode(c))
	exec("UPDATE work_mode SET mode='drain' WHERE singleton")
	require.NoError(t, c.loadMode("", true))
	require.NoError(t, flowMode(c))
	count(1, "SELECT count(*) FROM work_flows WHERE id=$1 AND status IN ('reconciling','stopping') AND canceled_at IS NOT NULL", flowID)
	count(1, "SELECT count(*) FROM work_launches WHERE engine_id=$1 AND state='unknown'", engine)
	exec("UPDATE work_stops SET created_at=clock_timestamp()-interval '25 hours',next_at=clock_timestamp()-interval '1 second' WHERE launch_id IN (SELECT id FROM work_launches WHERE engine_id=$1)", engine)
	exec("UPDATE work_flows SET next_at=clock_timestamp()-interval '1 second' WHERE id=$1", flowID)
	require.NoError(t, flowTick(c))
	count(1, "SELECT count(*) FROM work_stops s JOIN work_launches l ON l.id=s.launch_id WHERE l.engine_id=$1 AND s.status='unknown' AND s.escalated_at IS NOT NULL AND s.next_at>clock_timestamp()+interval '23 hours'", engine)
	require.NoError(t, flowChange(c, i, "body_removed"))
	require.NoError(t, flowChange(c, i, "expired"))
	count(0, "SELECT count(*) FROM work_flows WHERE id=$1", flowID)
	count(0, "SELECT count(*) FROM work_flow_interrupts WHERE flow_id=$1", flowID)
	count(0, "SELECT count(*) FROM work_launches WHERE engine_id=$1", engine)
	count(1, "SELECT count(*) FROM work_flow_incidents WHERE engine_id=$1 AND closed_at IS NULL AND responsible='core_ops'", engine)
	exec("DELETE FROM work_items WHERE id=$1", i.ID)
	checkUnknown(1)
	exec("UPDATE work_flow_incidents SET opened_at=clock_timestamp()-interval '29 days 1 hour',next_at=clock_timestamp()-interval '1 second' WHERE engine_id=$1", engine)
	require.Error(t, flowCheckCapacity(c))
	exec("CREATE FUNCTION pg_temp.reject_incident() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'receipt unavailable'; END; $$")
	exec("CREATE TRIGGER reject_incident BEFORE INSERT ON workflow_stage_incidents FOR EACH ROW WHEN (NEW.engine_id='" + engine + "'::uuid) EXECUTE FUNCTION pg_temp.reject_incident()")
	require.NoError(t, flowTick(c))
	count(1, "SELECT count(*) FROM work_flow_incidents WHERE engine_id=$1 AND receipt IS NULL AND closed_at IS NULL AND escalated_at IS NOT NULL AND next_at>clock_timestamp()", engine)
	checkUnknown(1)
	count(0, "SELECT count(*) FROM workflow_stage_incidents WHERE engine_id=$1", engine)
	require.Error(t, flowCheckCapacity(c))
	exec("DROP TRIGGER reject_incident ON workflow_stage_incidents")
	require.NoError(t, flowTick(c))
	count(0, "SELECT count(*) FROM workflow_stage_incidents WHERE engine_id=$1", engine)
	exec("UPDATE work_flow_incidents SET next_at=clock_timestamp()-interval '1 second' WHERE engine_id=$1", engine)
	require.NoError(t, flowTick(c))
	count(1, "SELECT count(*) FROM work_flow_incidents i JOIN workflow_stage_incidents s ON s.id=i.receipt WHERE i.closed_at IS NOT NULL AND i.engine_id IS NULL AND s.engine_id=$1 AND s.closed_at IS NULL", engine)
	checkUnknown(1)
	require.NoError(t, flowCheckCapacity(c))
	var before time.Time
	require.NoError(t, tx.QueryRow(c.ctx, "SELECT next_at FROM workflow_stage_incidents WHERE engine_id=$1", engine).Scan(&before))
	require.NoError(t, flowTick(c))
	count(1, "SELECT count(*) FROM workflow_stage_incidents WHERE engine_id=$1 AND next_at=$2 AND closed_at IS NULL", engine, before)
	exec("UPDATE workflow_stage_incidents SET closed_at=clock_timestamp()-interval '8 days',next_at=clock_timestamp()-interval '1 day' WHERE engine_id=$1", engine)
	require.NoError(t, flowTick(c))
	count(0, "SELECT count(*) FROM workflow_stage_incidents WHERE engine_id=$1", engine)
	checkUnknown(0)
}
