package runtime_test

import (
	"context"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func TestNextBatchBudgetHistory(t *testing.T) {
	f := ordinaryDelegationFixture(t)
	issued := f.parent.offer.AttemptIdentity
	f.parent.finish(f.parent.result(true), 200)
	count := 4096
	if os.Getenv("BATCH_HISTORY_LARGE") == "1" {
		count = 100000
	}
	insertClosedSingles(f, issued, count)
	f.startRunID(f.actor, f.parent.agent.id, uuid.NewString())
	f.parent.accept("")
	f.children[1].connect(runtime.RuntimeDelegatedRunReadFeature)
	checkBudgetScan(f, count, 499)
}

func TestNextBatchApprovedBudgetHistory(t *testing.T) {
	f := newBatchFixture(t)
	f.startRunID(f.actor, f.parent.agent.id, uuid.NewString())
	f.parent.accept("")
	issued := f.parent.offer.AttemptIdentity
	f.parent.finish(f.parent.result(true), 200)
	count := 4096
	insertClosedSingles(f, issued, count)
	f.begin()
	f.exec(`WITH created AS (
        INSERT INTO runs(user_id,agent_id,input,cost_cents,platform_fee_cents,creator_revenue_cents,
          idempotency_key_hash,idempotency_fingerprint,connection_mode_snapshot,dispatch_deadline_at,run_deadline_at,request_metadata)
        SELECT p.user_id,p.agent_id,p.input,0,0,0,sha256(uuid_send(gen_random_uuid())),sha256(uuid_send(gen_random_uuid())),'runtime',
          statement_timestamp()+interval '5 minutes',statement_timestamp()+interval '10 minutes',p.request_metadata
        FROM runs p CROSS JOIN generate_series(1,$2::int) WHERE p.id=$1 RETURNING id
    ) INSERT INTO runtime_delegation_authorizations(preview_ref,authorization_ref,deployment_id,incarnation,control_epoch,
        actor_id,token_version,account_epoch,policy_generation,pilot_generation,parent_agent_id,parent_operator_id,
        launch_intent,plan_hash,launch_hash,machine_hash,min_parallel,max_parallel,slot_count,cost_cap,issued_at,expires_at,
        start_by,finish_by,state,authorized_at,parent_run_id,consumed_at,closed_at)
        SELECT gen_random_uuid(),gen_random_uuid(),a.deployment_id,a.incarnation,a.control_epoch,
        a.actor_id,a.token_version,a.account_epoch,a.policy_generation,a.pilot_generation,a.parent_agent_id,a.parent_operator_id,
        gen_random_uuid(),a.plan_hash,a.launch_hash,a.machine_hash,a.min_parallel,a.max_parallel,a.slot_count,a.cost_cap,
        a.issued_at-age,a.expires_at-age,a.start_by-age,a.finish_by-age,'closed',a.authorized_at-age,r.id,
        a.consumed_at-age,clock_timestamp()-age FROM runtime_delegation_authorizations a CROSS JOIN created r
        CROSS JOIN (SELECT interval '90 days' AS age) t WHERE a.parent_run_id=$1`, f.parent.offer.AttemptIdentity.RunID, count)
	closeHistoryRuns(f, f.parent.agent.id, f.parent.offer.AttemptIdentity.RunID)
	require.Equal(t, count, f.number("SELECT count(*) FROM runtime_delegation_authorizations WHERE state='closed'"))
	checkBudgetScan(f, count, 7)
}

func insertClosedSingles(f *batchFixture, issued runtime.AttemptIdentity, count int) {
	f.t.Helper()
	f.exec(`WITH created AS (
        INSERT INTO runs(user_id,agent_id,input,cost_cents,platform_fee_cents,creator_revenue_cents,
          idempotency_key_hash,idempotency_fingerprint,connection_mode_snapshot,dispatch_deadline_at,run_deadline_at)
        SELECT $1,$2,'{}',0,0,0,sha256(uuid_send(gen_random_uuid())),sha256(uuid_send(gen_random_uuid())),'runtime',
          statement_timestamp()+interval '5 minutes',statement_timestamp()+interval '10 minutes'
        FROM generate_series(1,$3::int) RETURNING id
    ), links AS (
        INSERT INTO run_delegations(child_run_id,parent_run_id,caller_agent_id)
        SELECT id,$4,$5 FROM created RETURNING child_run_id
    ) INSERT INTO runtime_delegation_capacity(work_ref,deployment_id,actor_id,parent_run_id,parent_attempt_id,
        kind,key_hash,child_run_id,cost_units,consumed_units,reserved_at,released_at)
        SELECT gen_random_uuid(),$6,$1,$4,$7,'single',sha256(uuid_send(gen_random_uuid())),child_run_id,1,1,
        statement_timestamp()-interval '25 hours',statement_timestamp()-interval '24 hours'
        FROM links`, f.actor, f.children[0].agent.id, count, issued.RunID, issued.AgentID, f.cfg.WorkDeploymentID, issued.AttemptID)
	closeHistoryRuns(f, f.children[0].agent.id, uuid.Nil)
	require.Equal(f.t, count, f.number("SELECT count(*) FROM runtime_delegation_capacity WHERE released_at IS NOT NULL"))
}

func closeHistoryRuns(f *batchFixture, agent, except uuid.UUID) {
	f.t.Helper()
	f.exec(`WITH ended AS (
        UPDATE runs SET status='timeout',finished_at=clock_timestamp(),dispatch_state='terminal',terminal_event_id=gen_random_uuid()
        WHERE agent_id=$1 AND id<>$2 AND status='running' RETURNING id,terminal_event_id
    ), events AS (
        INSERT INTO run_events(id,run_id,sequence,event_type,payload)
        SELECT terminal_event_id,id,1,'run.failed','{"terminal":true,"status":"timeout"}' FROM ended RETURNING id,run_id
    ) INSERT INTO run_accounting_ledger(run_id,terminal_event_id,agent_id,success_delta,revenue_delta_cents)
      SELECT run_id,id,$1,0,0 FROM events`, agent, except)
}

func checkBudgetScan(f *batchFixture, count, available int) {
	t := f.t
	t.Helper()
	f.exec("ANALYZE runs,run_delegations,runtime_delegation_capacity,runtime_delegation_authorizations")
	require.Equal(t, 202, requestSingle(f.parent, f.children[1]))
	f.children[1].accept("")
	tx, err := f.pool.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	free, keys, scanned := runtime.MeasureDelegationBudgetForTesting(t, tx, f.actor, f.parent.offer.AttemptIdentity.RunID)
	require.Equal(t, available, free)
	require.Equal(t, 1, keys)
	t.Logf("history=%d scanned=%d", count, scanned)
	require.Less(t, scanned, int64(count))
}
