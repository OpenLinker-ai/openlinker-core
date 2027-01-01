package runtime_test

import (
	"net/http"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func TestWorkFlowReadOrdinaryAndPrivateRuns(t *testing.T) {
	dsn := os.Getenv("WORK_FLOW_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires an isolated PostgreSQL database with work flows")
	}
	t.Setenv("TEST_DATABASE_URL", dsn)
	ctx := t.Context()
	pool := setupTestDB(t)
	svc := newTestService(t, pool)
	owner, creator, other := insertRuntimeUser(t, pool), insertCreator(t, pool), insertRuntimeUser(t, pool)
	agent := insertAgent(t, pool, creator, "https://test.example.invalid", 0, "approved")
	ordinary := insertRunningRun(t, pool, owner, agent)
	hidden := insertRunningRun(t, pool, owner, agent)
	for _, run := range []uuid.UUID{ordinary, hidden} {
		_, err := pool.Exec(ctx, `INSERT INTO run_events(run_id,sequence,event_type,payload) VALUES ($1,1,'run.started','{}'), ($1,2,'run.message.delta','{"text":"sample"}')`, run)
		require.NoError(t, err)
		_, err = pool.Exec(ctx, `INSERT INTO run_messages(run_id,role,content) VALUES ($1,'agent','recorded')`, run)
		require.NoError(t, err)
		_, err = pool.Exec(ctx, `INSERT INTO run_artifacts(run_id,artifact_type,title,content,visibility) VALUES ($1,'text','recorded.txt','{"text":"recorded"}','private')`, run)
		require.NoError(t, err)
	}
	_, err := pool.Exec(ctx, "INSERT INTO workflow_private_children(run_id,workflow_run_id) VALUES($1,$2)", hidden, uuid.New())
	require.NoError(t, err)
	for _, viewer := range []uuid.UUID{owner, creator} {
		got, err := svc.GetRun(ctx, viewer, ordinary)
		require.NoError(t, err)
		require.Equal(t, ordinary.String(), got.RunID)
		state, err := svc.GetRunWaitStatus(ctx, viewer, ordinary)
		require.NoError(t, err)
		require.Equal(t, "running", state)
	}
	events, err := svc.ListRunEvents(ctx, owner, ordinary, 1, 1)
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.Equal(t, int32(2), events[0].Sequence)
	page, err := svc.ListRunEventsPage(ctx, owner, ordinary, 1, 1)
	require.NoError(t, err)
	require.Equal(t, events, page.Items)
	messages, err := svc.ListRunMessages(ctx, owner, ordinary)
	require.NoError(t, err)
	require.Len(t, messages, 1)
	require.Equal(t, "recorded", messages[0].Content)
	artifacts, err := svc.ListRunArtifacts(ctx, owner, ordinary)
	require.NoError(t, err)
	require.Len(t, artifacts, 1)
	require.Equal(t, "recorded.txt", artifacts[0].Title)
	executor := runtime.WorkflowExecutor{Service: svc}
	parent, err := executor.GetRunUnprojected(ctx, owner, hidden)
	require.NoError(t, err)
	require.Equal(t, hidden.String(), parent.RunID)
	for _, tc := range []struct {
		name       string
		viewer, id uuid.UUID
		details    bool
	}{
		{"personal_foreign", other, ordinary, false},
		{"personal_creator", creator, ordinary, true},
		{"missing", owner, uuid.New(), false},
		{"private_owner", owner, hidden, false},
		{"private_creator", creator, hidden, false},
		{"private_foreign", other, hidden, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			notFound := func(err error) {
				t.Helper()
				var failure *httpx.HTTPError
				require.ErrorAs(t, err, &failure)
				require.Equal(t, http.StatusNotFound, failure.Status)
			}
			if !tc.details {
				_, err := svc.GetRun(ctx, tc.viewer, tc.id)
				notFound(err)
				_, err = svc.GetRunWaitStatus(ctx, tc.viewer, tc.id)
				notFound(err)
			}
			_, err := svc.ListRunEvents(ctx, tc.viewer, tc.id, 0, 10)
			notFound(err)
			_, err = svc.ListRunEventsPage(ctx, tc.viewer, tc.id, 0, 10)
			notFound(err)
			_, err = svc.ListRunMessages(ctx, tc.viewer, tc.id)
			notFound(err)
			_, err = svc.ListRunArtifacts(ctx, tc.viewer, tc.id)
			notFound(err)
			if tc.id == hidden {
				_, err = svc.CancelRun(ctx, tc.viewer, tc.id)
				notFound(err)
				if tc.viewer != owner {
					_, err = executor.GetRunUnprojected(ctx, tc.viewer, tc.id)
					notFound(err)
				}
			}
		})
	}
}
