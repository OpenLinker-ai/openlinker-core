package runtime_test

import (
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

const hiddenSessionValue = "gateway-cred-9f31c7d2"

func TestSessionMembersSeeFilteredAgentOutput(t *testing.T) {
	const response = `{"events":[
		{"event_type":"run.message.delta","payload":{"text":"first gateway-cred-"}},
		{"event_type":"run.message.delta","payload":{"text":"9f31c7d2 last"}}
	],"output":{"message":"answer gateway-cred-9f31c7d2 kept","headers":{"Authorization":"Bearer gateway-cred-9f31c7d2"},"artifacts":[
		{"artifact_type":"text","artifact_id":"a","title":"report gateway-cred-9f31c7d2.txt","visibility":"shared","content":{"text":"body gateway-cred-9f31c7d2 kept"}}
	]}}`
	f := newWorkSessionWeb(t)
	turn, run := artifactRunNext(t, f, response)
	f.add(f.observer, "observer")

	require.Contains(t, fmt.Sprint(f.read(f.owner, f.path())), hiddenSessionValue)
	for name, path := range artifactLinksNext(t, f, f.owner, turn) {
		require.Equal(t, "report "+hiddenSessionValue+".txt", name)
		artifactCheckBytesNext(t, f, f.owner, path, name, "body "+hiddenSessionValue+" kept")
	}

	view := f.read(f.observer, f.path())
	row := view["turns"].([]any)[0].(sessionJSON)
	require.Equal(t, "answer [redacted] kept", row["output"])
	require.Equal(t, "artifact case", row["input"])
	for _, path := range []string{f.path(), f.path() + "/turns"} {
		shown := fmt.Sprint(f.read(f.observer, path))
		require.NotContains(t, shown, hiddenSessionValue)
		require.NotContains(t, shown, "gateway-cred")
		require.NotContains(t, shown, "9f31c7d2")
	}
	links := artifactLinksNext(t, f, f.observer, turn)
	require.Len(t, links, 1)
	for name, path := range links {
		require.NotContains(t, name, hiddenSessionValue)
		artifactCheckBytesNext(t, f, f.observer, path, name, "body [redacted] kept")
	}

	other := insertCreator(t, f.pool)
	_, err := f.pool.Exec(t.Context(), "UPDATE agents SET creator_id=$2 WHERE id=$1", f.agent.id, other)
	require.NoError(t, err)
	for _, path := range []string{f.path(), f.path() + "/turns", f.path() + "/turns/" + turn + "/artifact-status"} {
		require.NotContains(t, fmt.Sprint(f.read(f.owner, path)), hiddenSessionValue, path)
	}
	for name, path := range artifactLinksNext(t, f, f.owner, turn) {
		artifactCheckBytesNext(t, f, f.owner, path, name, "body [redacted] kept")
	}
	stored, err := f.services.Runtime.GetRunUnprojected(t.Context(), f.owner, run)
	require.NoError(t, err)
	require.Contains(t, fmt.Sprint(stored.Output), hiddenSessionValue)
}

func TestBatchSummaryOfAnotherCreatorsAgentIsFiltered(t *testing.T) {
	f := batchTestCore(t)
	foreign := insertPresenceAgent(t, f.pool, insertCreator(t, f.pool), "public")
	f.exec(`INSERT INTO agent_call_policies(agent_id,callable_by) VALUES($1,'public')
		ON CONFLICT(agent_id) DO UPDATE SET callable_by='public'`, foreign.id)
	f.children[1] = f.workerFor(foreign)
	f.makePlan()
	f.enable()
	f.parent.connect(batchFeatures(false)...)
	for _, child := range f.children {
		child.connect(batchFeatures(true)...)
	}
	f.begin()
	batch := f.delegate()
	for _, child := range f.children {
		child.accept("child")
		result := child.result(true)
		result.Output = batchBody{"summary": "done " + hiddenSessionValue + " kept", "headers": batchBody{"Authorization": "Bearer " + hiddenSessionValue}}
		child.finish(result, 200)
	}
	view := f.poll(batch)
	require.Equal(t, "succeeded", view["state"])
	require.Equal(t, batchBody{"summary": "done " + hiddenSessionValue + " kept"}, batchSlot(view, 0)["output"])
	require.Equal(t, batchBody{"summary": "done [redacted] kept"}, batchSlot(view, 1)["output"])
}

func TestWorkflowExecutorReadsPrivateChildUnprojected(t *testing.T) {
	pool := setupTestDB(t)
	svc := newTestService(t, pool)
	owner := insertRuntimeUser(t, pool)
	endpoint := startMockEndpointForService(t, svc, mockEndpointReturning(200, `{"output":{"headers":{"Authorization":"Bearer gateway-cred-9f31c7d2"}}}`))
	agent := insertAgent(t, pool, insertCreator(t, pool), endpoint, 0, "approved")
	created, err := svc.Run(t.Context(), owner, makeRunReq(agent, map[string]any{"q": "private"}), "api")
	require.NoError(t, err)
	require.Equal(t, "success", created.Status)
	require.NotContains(t, fmt.Sprint(created.Output), hiddenSessionValue)
	run := uuid.MustParse(created.RunID)
	_, err = pool.Exec(t.Context(), "INSERT INTO workflow_private_children(run_id,workflow_run_id) VALUES($1,$2)", run, uuid.New())
	require.NoError(t, err)
	_, err = svc.GetRunUnprojected(t.Context(), owner, run)
	require.Error(t, err)
	got, err := runtime.WorkflowExecutor{Service: svc}.GetRunUnprojected(t.Context(), owner, run)
	require.NoError(t, err)
	require.Contains(t, fmt.Sprint(got.Output), hiddenSessionValue)
}
