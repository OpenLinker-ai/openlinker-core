package collaboration_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func TestFlowHTTPQueuedChildOwnsSeparateRootAndDurableStop(t *testing.T) {
	p := newFlowProbe(t)
	token, node, sid, core := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	p.exec("UPDATE agents SET connection_mode='runtime',endpoint_url='openlinker-runtime://flow-queued' WHERE id=$1", p.agent)
	p.exec(`INSERT INTO agent_tokens(id,agent_id,creator_user_id,name,prefix,token_hash,scopes,status,redeemed_at)
        VALUES($1,$2,$3,'flow test',$4,'test-hash',ARRAY['agent:pull','agent:call'],'active_runtime',clock_timestamp())`, token, p.agent, p.users["L"], "ol_agent_"+token.String()[:8])
	p.exec(`INSERT INTO runtime_nodes(node_id,display_name,device_certificate_serial,device_public_key_thumbprint,node_version,
        protocol_version,runtime_contract_id,runtime_contract_digest,features,capacity,last_seen_at)
        VALUES($1,'flow fixture',encode(uuid_send($1),'hex'),encode(sha256(uuid_send($1)),'hex'),'test-v2',2,
        'openlinker.runtime.v2',$2,$3,1,clock_timestamp())`, node, runtime.RuntimeContractDigest, runtime.RuntimeRequiredFeatures())
	p.exec(`WITH opened AS (INSERT INTO runtime_sessions(runtime_session_id,node_id,agent_id,credential_id,worker_id,session_epoch,device_certificate_serial,
        node_version,protocol_version,runtime_contract_id,runtime_contract_digest,features,capacity,attached_core_instance_id)
        SELECT $1,node_id,$2,$3,$4,1,device_certificate_serial,node_version,protocol_version,runtime_contract_id,runtime_contract_digest,
        features,capacity,$5 FROM runtime_nodes WHERE node_id=$6 RETURNING runtime_session_id,attached_core_instance_id)
		INSERT INTO runtime_session_attachments(id,runtime_session_id,core_instance_id,attachment_kind)
		SELECT gen_random_uuid(),runtime_session_id,attached_core_instance_id,'connected' FROM opened`, sid, p.agent, token, uuid.NewString(), core, node)
	d := p.start(1)
	p.write(p.confirm(d, 0), 200)
	d = p.detail()
	top := flowStageAt(d, 0)["run_id"]
	done := make(chan error, 1)
	go func() { _, err := p.engine.ClaimAndRunPendingWorkflow(p.ctx); done <- err }()
	var child string
	require.Eventually(t, func() bool {
		return p.pool.QueryRow(p.ctx, `SELECT c.run_id::text FROM workflow_private_children c JOIN runs r ON r.id=c.run_id
            JOIN a2a_context_mappings a ON a.run_id=r.id JOIN runtime_signal_outbox o ON o.run_id=r.id AND o.event_type='run.available'
            WHERE c.workflow_run_id=$1 AND a.protocol_task_id=r.id::text AND a.root_context_id='ctx-'||r.id::text
            AND a.protocol_context_id=a.root_context_id AND a.parent_run_id IS NULL AND cardinality(a.reference_task_ids)=0
            AND a.root_context_id<>(SELECT root_context_id FROM work_sessions WHERE id=$2)`, top, p.session).Scan(&child) == nil
	}, 8*time.Second, 25*time.Millisecond)
	p.count(0, "SELECT count(*) FROM work_run_origins WHERE run_id=$1", child)
	p.count(0, "SELECT count(*) FROM run_authorization_basis WHERE run_id=$1 AND grant_id IS NOT NULL", child)
	root := "ctx-" + child
	for _, spacing := range []string{"", " ", "\u3000", "\u00a0"} {
		t.Run("private root "+spacing, func(t *testing.T) {
			contextID := root
			if spacing != "" {
				contextID += strings.Repeat(spacing, 200-len(root)) + "tail"
			}
			body, err := json.Marshal(flowJSON{"agent_id": p.agent, "input": flowJSON{"message": "ordinary call"}, "a2a_context": flowJSON{"root_context_id": contextID}})
			require.NoError(t, err)
			req := httptest.NewRequest(http.MethodPost, "/api/v1/runs", bytes.NewReader(body))
			req.Header.Set("Authorization", "Bearer "+p.tokens["L"])
			req.Header.Set("Idempotency-Key", uuid.NewString())
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			p.api[0].ServeHTTP(rec, req)
			require.Contains(t, []int{400, 403, 409, 422}, rec.Code)
			p.count(0, `SELECT count(*) FROM runs WHERE id<>$1 AND user_id=$2 AND agent_id=$3 AND request_metadata#>>'{conversation,session_key}'=$4`, child, p.users["L"], p.agent, root)
		})
	}
	p.write(p.control(d, "cancel", 0), 200)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(8 * time.Second):
		t.Fatal("workflow lease did not end after cancellation")
	}
	p.count(1, "SELECT count(*) FROM runs WHERE id=$1 AND status='canceled'", child)
	p.count(1, "SELECT count(*) FROM run_cancellations WHERE run_id=$1 AND state='stopped'", child)
	p.count(0, "SELECT count(*) FROM run_attempts WHERE run_id=$1", child)
	p.exec("UPDATE workflow_run_cancellations SET updated_at=clock_timestamp()-interval '10 seconds' WHERE workflow_run_id=$1", top)
	_, err := p.engine.ReconcileWorkflowCancellations(p.ctx, 100)
	require.NoError(t, err)
	require.Equal(t, "stopped", p.detail()["status"])
	p.write(p.preview(), 201)
	require.Empty(t, p.received)
}
