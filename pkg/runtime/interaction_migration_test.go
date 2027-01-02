package runtime_test

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestInteractionMigrationRejectsLegacyCreateAndClaim(t *testing.T) {
	pool := setupTestDB(t)
	ctx := context.Background()
	fixture := insertEventStoreExecutingAttempt(t, pool, 3*time.Minute)
	agentID := fixture.identity.AgentID
	id := uuid.New()
	key := sha256.Sum256(id[:])
	_, err := pool.Exec(ctx, `
INSERT INTO interaction_policies (agent_id,owner_id,version,enabled,rules,required_features)
SELECT id,creator_id,1,true,'{"owner":{"question":true},"invited":{},"public":{}}',
 ARRAY['interaction.v1','interaction.question.v1'] FROM agents WHERE id=$1`, agentID)
	require.NoError(t, err)
	const create = `INSERT INTO runs (
 id,user_id,agent_id,input,status,cost_cents,platform_fee_cents,creator_revenue_cents,source,
 runtime_contract_id,idempotency_key_hash,idempotency_fingerprint,request_metadata,
 connection_mode_snapshot,dispatch_deadline_at,run_deadline_at)
SELECT $1,user_id,agent_id,'{}','running',0,0,0,'api',runtime_contract_id,$2,$2,
 '{"_openlinker_interaction":{"version":1}}','runtime',dispatch_deadline_at,run_deadline_at
FROM runs WHERE id=$3`
	_, err = pool.Exec(ctx, create, id, key[:], fixture.identity.RunID)
	require.ErrorContains(t, err, "interaction policy required")
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, create, id, key[:], fixture.identity.RunID)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, `
INSERT INTO run_interaction_policies(run_id,agent_id,owner_id,version,audience,can_wait,rule,required_features)
SELECT $1,agent_id,owner_id,version,'public',true,rules->'public',required_features
FROM interaction_policies WHERE agent_id=$2`, id, agentID)
	require.NoError(t, err)
	require.NoError(t, tx.Commit(ctx))
	_, err = pool.Exec(ctx, `UPDATE run_interaction_policies SET can_wait=false WHERE run_id=$1`, id)
	require.ErrorContains(t, err, "immutable")
	_, err = pool.Exec(ctx, `DELETE FROM run_interaction_policies WHERE run_id=$1`, id)
	require.ErrorContains(t, err, "immutable")
	tx, err = pool.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, `
INSERT INTO run_attempts(id,run_id,agent_id,offer_no,executor_type,lease_id,fencing_token,
 runtime_token_id,runtime_worker_id,runtime_session_id,node_id,offered_by_core_instance_id,
 attached_core_instance_id,offered_at,offer_expires_at,lease_expires_at,attempt_deadline_at,
 slot_acquired_at,active_runtime_session_id)
SELECT gen_random_uuid(),$1,agent_id,1,'runtime',gen_random_uuid(),1,runtime_token_id,
 runtime_worker_id,runtime_session_id,node_id,offered_by_core_instance_id,attached_core_instance_id,
 offered_at,offer_expires_at,lease_expires_at,attempt_deadline_at,slot_acquired_at,
 active_runtime_session_id FROM run_attempts WHERE id=$2`, id, fixture.identity.AttemptID)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, "SET CONSTRAINTS interaction_attempt_guard IMMEDIATE")
	require.ErrorContains(t, err, "interaction attempt policy required")
}
