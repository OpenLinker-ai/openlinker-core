package runtime_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/workflow"
)

func deskThreeActions(t *testing.T, f *interactionFixture, web *aprHTTP, read func(string, string, int) aprJSON) {
	t.Helper()
	item, lead, session := uuid.New(), uuid.New(), uuid.New()
	aprSQL(t, f, "UPDATE workflow_admission SET state='open' WHERE singleton")
	aprSQL(t, f, `INSERT INTO work_items(id,item_code,owner_id,state,mode,policy,brief,brief_ref,published_at,draft_until)
 VALUES($1,$2,$3,'working','request','independent','{"title":"Desk","criteria":[{"id":"K1","text":"public"}],"due_at":null,"due_zone":null,"external_ref":null}',$2,clock_timestamp(),NULL)`, item, uuid.NewString(), f.caller)
	t.Cleanup(func() {
		ctx := context.Background()
		for _, q := range []string{"DELETE FROM work_flows WHERE item_id=$1", "DELETE FROM work_items WHERE id=$1"} {
			_, err := f.pool.Exec(ctx, q, item)
			require.NoError(t, err)
		}
		_, err := f.pool.Exec(ctx, "UPDATE work_sessions SET state='archived',revision=revision+1,updated_at=clock_timestamp() WHERE id=$1", session)
		require.NoError(t, err)
	})
	for _, person := range []struct {
		slot     string
		id, user uuid.UUID
	}{{"O", uuid.New(), f.caller}, {"L", lead, f.owner}, {"R1", uuid.New(), f.other}} {
		aprSQL(t, f, "INSERT INTO work_terms(id,item_id,slot,user_id,epoch,term_code,person_ref,from_seq) VALUES($1,$2,$3,$4,1,$5,$6,1)", person.id, item, person.slot, person.user, uuid.NewString(), uuid.NewString())
	}
	aprSQL(t, f, `INSERT INTO work_sessions(id,owner_id,owner_epoch,agent_id,root_context_id,reserved,title) VALUES($1,$2,1,$3,$4,true,'Desk flow')`, session, f.owner, f.agent, "work-"+session.String())
	created, err := workflow.NewService(f.pool, f.svc).CreateWorkflow(t.Context(), f.owner, &workflow.CreateWorkflowRequest{Name: "Desk approval", Nodes: []workflow.WorkflowNodeRequest{{Key: "worker", Title: "Worker", AgentID: f.agent}}})
	require.NoError(t, err)
	token := presenceJWT(t, f.owner)
	legacy := func(path, key, condition string, body aprJSON, want int) aprJSON {
		t.Helper()
		method := "GET"
		var wire any
		if body != nil {
			method = "POST"
			wire = body
		}
		req := web.request(token, method, "/api/v1/collaboration"+path, wire)
		req.Header.Set("Origin", "https://desk.example.test")
		req.Header.Set("X-Collaboration-Schema", "1")
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
			req.Header.Set("If-Match", "\""+condition+"\"")
		}
		reply := web.send(req)
		require.NoError(t, reply.err)
		require.Equal(t, want, reply.code, string(reply.data))
		return decodePresenceObject(t, reply.data)
	}
	path := "/items/" + item.String()
	window := legacy("/capabilities", "", "", nil, 200)["intent_window"].(string)
	condition := legacy(path, "", "", nil, 200)["revision"].(string)
	input := aprJSON{"lead_term": lead, "session_id": session, "stages": []any{aprJSON{"workflow_id": created.ID, "definition_id": created.VersionID, "version": 1, "expected_current_version": 1, "input": aprJSON{"message": "private-plan"}, "max_attempts": 1}}}
	ticket := legacy("/operations", "", "", aprJSON{"schema": 1, "kind": "flow.create", "condition": condition, "target": aprJSON{"item_id": item}, "input": input, "intent_id": window + "." + uuid.NewString()}, 201)
	flow := legacy(path+"/flows", ticket["key"].(string), condition, input, 201)["result"].(aprJSON)
	require.Equal(t, "ready_for_executor", flow["status"])
	approval := web.pageAll(token, "/pending-page", 100)
	require.Len(t, approval, 1)
	original := legacy("/actions", "", "", nil, 200)
	require.EqualValues(t, 1, original["visible_actions"])
	page := read(token, "/desk?lane=mine", 200)
	require.Equal(t, true, page["complete"], page["coverage"])
	require.EqualValues(t, 3, page["counts"].(aprJSON)["actions"])
	require.EqualValues(t, 2, page["counts"].(aprJSON)["groups"])
	kinds := []string{}
	for _, group := range page["groups"].([]any) {
		rows := group.(aprJSON)["actions"].([]any)
		for _, raw := range rows {
			row := raw.(aprJSON)
			kind := row["kind"].(string)
			kinds = append(kinds, kind)
			target := row["target"].(aprJSON)
			switch kind {
			case "approval":
				require.Len(t, rows, 1)
				require.Equal(t, approval[0]["id"], target["request_ref"])
			case "prepare", "confirm":
				require.Len(t, rows, 2)
				require.Equal(t, item.String(), target["item_id"])
				if kind == "confirm" {
					require.Equal(t, flow["flow_id"], target["flow_id"])
					require.Contains(t, row["allowed_actions"], "gate.confirm")
				} else {
					originalRow := original["items"].([]any)[0].(aprJSON)["actions"].([]any)[0].(aprJSON)
					require.Equal(t, originalRow["action_id"], target["action_ref"])
				}
			}
			detail := read(token, "/desk/actions/"+row["action_ref"].(string), 200)
			require.Equal(t, row["revision"], detail["revision"])
		}
	}
	require.ElementsMatch(t, []string{"prepare", "confirm", "approval"}, kinds)
}
