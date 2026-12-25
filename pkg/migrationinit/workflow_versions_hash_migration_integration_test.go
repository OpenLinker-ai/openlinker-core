package migrationinit

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/OpenLinker-ai/openlinker-core/pkg/executioncontract"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workflow"
)

func preVersionWorkflowHash(t *testing.T, ctx context.Context, conn *pgx.Conn, workflowID uuid.UUID) string {
	t.Helper()
	var rawEdges []byte
	if err := conn.QueryRow(ctx, `SELECT edges FROM workflows WHERE id = $1`, workflowID).Scan(&rawEdges); err != nil {
		t.Fatal(err)
	}
	edges := []map[string]interface{}{}
	if err := json.Unmarshal(rawEdges, &edges); err != nil {
		t.Fatal(err)
	}
	rows, err := conn.Query(ctx, `
		SELECT n.id, n.node_key, n.node_type, n.agent_id, n.config, n.position,
		       a.connection_mode, a.endpoint_url, c.version, c.input_schema, c.output_schema
		FROM workflow_nodes n
		JOIN agents a ON a.id = n.agent_id
		JOIN agent_capabilities c ON c.agent_id = n.agent_id
		WHERE n.workflow_id = $1`, workflowID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	nodes := []executioncontract.WorkflowNode{}
	for rows.Next() {
		var id, agentID uuid.UUID
		var key, nodeType, mode, endpoint string
		var config, input, output []byte
		var position, capabilityVersion int32
		if err := rows.Scan(&id, &key, &nodeType, &agentID, &config, &position, &mode, &endpoint, &capabilityVersion, &input, &output); err != nil {
			t.Fatal(err)
		}
		decode := func(raw []byte) map[string]interface{} {
			value := map[string]interface{}{}
			if err := json.Unmarshal(raw, &value); err != nil {
				t.Fatal(err)
			}
			return value
		}
		agentHash, err := executioncontract.AgentHash(executioncontract.Agent{
			ID: agentID.String(), ConnectionMode: mode, EndpointURL: endpoint,
			CapabilityVersion: capabilityVersion, InputSchema: decode(input), OutputSchema: decode(output),
		})
		if err != nil {
			t.Fatal(err)
		}
		nodes = append(nodes, executioncontract.WorkflowNode{
			ID: id.String(), Key: key, Type: nodeType, AgentID: agentID.String(),
			Config: decode(config), Position: position, AgentContractHash: agentHash,
		})
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	hash, err := executioncontract.WorkflowHash(executioncontract.Workflow{ID: workflowID.String(), Edges: edges, Nodes: nodes})
	if err != nil {
		t.Fatal(err)
	}
	return hash
}

func TestWorkflowVersionsBackfillKeepsContractHashByteForByte(t *testing.T) {
	base := os.Getenv("TEST_DATABASE_URL")
	if base == "" {
		t.Skip("TEST_DATABASE_URL is required")
	}
	databaseURL := createMigrationTestDatabase(t, base)
	migrateTestDatabaseToVersion(t, databaseURL, uint(CoreWorkflowVersionsPredecessorVersion))
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { conn.Close(context.Background()) }()
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := conn.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}

	owner, creator := uuid.MustParse("6f1d0c52-0000-4000-8000-000000000001"), uuid.MustParse("6f1d0c52-0000-4000-8000-000000000002")
	agentID := uuid.MustParse("6f1d0c52-0000-4000-8000-000000000003")
	chainID := uuid.MustParse("6f1d0c52-0000-4000-8000-000000000004")
	rootsID := uuid.MustParse("6f1d0c52-0000-4000-8000-000000000005")
	exec(`INSERT INTO users(id,email,password_hash,display_name) VALUES($1,$2,'synthetic','Owner'),($3,$4,'synthetic','Creator')`,
		owner, owner.String()+"@example.invalid", creator, creator.String()+"@example.invalid")
	exec(`INSERT INTO agents(id,creator_id,slug,name,description,endpoint_url,price_per_call_cents,lifecycle_status,visibility)
VALUES($1,$2,'wf-hash','Agent','Synthetic','https://agent.example/run',0,'active','public')`, agentID, creator)
	exec(`INSERT INTO agent_availability_snapshots(agent_id,availability_status,last_successful_run_at,last_checked_at,consecutive_failures)
VALUES($1,'healthy',now(),now(),0)`, agentID)
	exec(`INSERT INTO agent_capabilities(agent_id,input_schema,output_schema,summary,version)
VALUES($1,'{"type":"object","properties":{"topic":{"type":"string"}}}'::jsonb,'{"type":"object"}'::jsonb,'hash',3)`, agentID)
	exec(`INSERT INTO workflows(id,user_id,name,description,edges) VALUES
($1,$3,'chain','kept','[{"from":"a","to":"b"},{"from":"a","to":"c"}]'::jsonb),
($2,$3,'roots','kept','[]'::jsonb)`, chainID, rootsID, owner)
	exec(`INSERT INTO workflow_nodes(id,workflow_id,node_key,agent_id,title,config,position) VALUES
('6f1d0c52-0000-4000-8000-0000000000a1',$1,'a',$3,'A','{"mode":"strict","k":[1,2.5,1e3],"text":"退款 ✓","nested":{"z":1,"a":null}}'::jsonb,0),
('6f1d0c52-0000-4000-8000-0000000000a2',$1,'b',$3,'B','{}'::jsonb,1),
('6f1d0c52-0000-4000-8000-0000000000a3',$1,'c',$3,'C','{"input_mapping":{"topic":"$.a.output.text"}}'::jsonb,1),
('6f1d0c52-0000-4000-8000-0000000000b1',$2,'x',$3,'X','{}'::jsonb,0),
('6f1d0c52-0000-4000-8000-0000000000b2',$2,'y',$3,'Y','{}'::jsonb,1)`, chainID, rootsID, agentID)

	before := map[uuid.UUID]string{
		chainID: preVersionWorkflowHash(t, ctx, conn, chainID),
		rootsID: preVersionWorkflowHash(t, ctx, conn, rootsID),
	}

	migrateTestDatabaseToCurrent(t, databaseURL)
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	svc := workflow.NewService(pool, nil)
	for workflowID, want := range before {
		got, err := svc.ValidateExternalExecutionTargetVersion(ctx, owner, workflowID, nil)
		if err != nil {
			t.Fatal(err)
		}
		if !got.Executable || got.ContractHash != want {
			t.Fatalf("workflow %s after backfill: executable=%t reason=%s hash=%s want=%s",
				workflowID, got.Executable, got.UnavailableReason, got.ContractHash, want)
		}
		var versionID uuid.UUID
		if err := pool.QueryRow(ctx, `SELECT current_version_id FROM workflows WHERE id = $1`, workflowID).Scan(&versionID); err != nil {
			t.Fatal(err)
		}
		pinned, err := svc.ValidateExternalExecutionTargetVersion(ctx, owner, workflowID, &versionID)
		if err != nil || pinned.ContractHash != want {
			t.Fatalf("workflow %s version 1: hash=%v err=%v want=%s", workflowID, pinned, err, want)
		}
	}
	if before[chainID] == before[rootsID] {
		t.Fatal("distinct workflows must not share a contract hash")
	}
}
