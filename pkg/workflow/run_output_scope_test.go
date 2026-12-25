package workflow_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	runtimemod "github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workflow"
)

func (f derivedFixture) copyRun(t *testing.T, sourceID uuid.UUID, overrides string) uuid.UUID {
	t.Helper()
	ctx := context.Background()
	id := uuid.New()
	tx, err := f.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, `SET LOCAL session_replication_role = replica`)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, `
		INSERT INTO runs
		SELECT (jsonb_populate_record(original, jsonb_build_object(
			'id', $2::uuid, 'idempotency_key_hash', '\x' || encode(sha256($2::text::bytea), 'hex')
		) || $3::jsonb)).*
		FROM runs original WHERE original.id = $1`, sourceID, id, overrides)
	require.NoError(t, err)
	require.NoError(t, tx.Commit(ctx))
	return id
}

func (f derivedFixture) projection(t *testing.T, runID uuid.UUID) runtimemod.RunProjection {
	t.Helper()
	queries := db.New(f.pool)
	run, err := queries.GetRunByID(context.Background(), runID)
	require.NoError(t, err)
	projection, err := runtimemod.RunProjectionForViewer(context.Background(), queries, f.buyer, runID, run.AgentID)
	require.NoError(t, err)
	return projection
}

func TestWorkflowMembershipDecidesUpstreamFiltering(t *testing.T) {
	f := setupDerivedFixture(t)
	ctx := context.Background()
	run, err := f.run(t, []workflow.WorkflowNodeRequest{
		{Key: "first", AgentID: f.foreign},
		{Key: "second", AgentID: f.own, Config: renamedUpstreamMapping()},
	}, nil)
	require.NoError(t, err)
	childID := uuid.MustParse(run.Steps[1].RunID)
	require.True(t, f.projection(t, childID).Input.Active())

	t.Run("standalone run naming the workflow run is not a member", func(t *testing.T) {
		require.False(t, f.projection(t, f.copyRun(t, childID, `{}`)).Input.Active())
	})
	t.Run("replay of a workflow child is filtered", func(t *testing.T) {
		replay := f.copyRun(t, childID, `{"replay_of_run_id":"`+childID.String()+`"}`)
		require.True(t, f.projection(t, replay).Input.Active())
		again := f.copyRun(t, childID, `{"replay_of_run_id":"`+replay.String()+`"}`)
		require.True(t, f.projection(t, again).Input.Active())
	})
	t.Run("child whose launch is not attached yet is filtered", func(t *testing.T) {
		_, err := f.pool.Exec(ctx, `UPDATE workflow_run_steps SET run_id = NULL WHERE id = $1`, uuid.MustParse(run.Steps[1].ID))
		require.NoError(t, err)
		_, err = f.pool.Exec(ctx, `UPDATE workflow_step_launches SET run_id = NULL, state = 'claimed' WHERE run_id = $1`, childID)
		require.NoError(t, err)
		require.True(t, f.projection(t, childID).Input.Active())
	})
	t.Run("legacy child without metadata is filtered", func(t *testing.T) {
		legacy := f.copyRun(t, childID, `{
			"request_metadata":{}, "runtime_contract_id":"legacy.pre-v2", "idempotency_key_hash":null,
			"idempotency_fingerprint":null, "connection_mode_snapshot":null, "endpoint_idempotency_snapshot":null,
			"dispatch_deadline_at":null, "run_deadline_at":null}`)
		require.False(t, f.projection(t, legacy).Input.Active())
		_, err := f.pool.Exec(ctx, `UPDATE workflow_run_steps SET run_id = $2 WHERE id = $1`, uuid.MustParse(run.Steps[1].ID), legacy)
		require.NoError(t, err)
		require.True(t, f.projection(t, legacy).Input.Active())
	})
}

func TestWorkflowRunSearchCannotProbeHiddenContent(t *testing.T) {
	f := setupDerivedFixture(t)
	ctx := context.Background()
	list := func(run *workflow.WorkflowRunResponse, query string) int32 {
		t.Helper()
		page, err := f.svc.ListWorkflowRunsPage(ctx, f.buyer, uuid.MustParse(run.WorkflowID), query, "", "created_desc", 1, 20)
		require.NoError(t, err)
		require.Len(t, page.Items, int(page.Total))
		return page.Total
	}
	foreign, err := f.run(t, []workflow.WorkflowNodeRequest{{Key: "first", AgentID: f.foreign}}, nil)
	require.NoError(t, err)
	for _, hidden := range []string{derivedUpstreamToken, derivedUpstreamToken[:4], derivedSourceIP, "internal-gateway"} {
		require.Zero(t, list(foreign, hidden), hidden)
	}
	require.EqualValues(t, 1, list(foreign, "derived"), "own workflow input stays searchable")
	require.EqualValues(t, 1, list(foreign, "first"))

	own, err := f.run(t, []workflow.WorkflowNodeRequest{{Key: "mine", AgentID: f.own}}, nil)
	require.NoError(t, err)
	require.EqualValues(t, 1, list(own, "192.0.2.10"), "output of own Agents stays searchable")

	_, err = f.run(t, []workflow.WorkflowNodeRequest{{Key: "bad", AgentID: f.foreignBad}}, nil)
	require.Error(t, err)
	var failed uuid.UUID
	require.NoError(t, f.pool.QueryRow(ctx, `SELECT workflow_id FROM workflow_runs WHERE status = 'failed'`).Scan(&failed))
	require.Zero(t, list(&workflow.WorkflowRunResponse{WorkflowID: failed.String()}, derivedUpstreamToken))
}

func TestOwnFieldsSurviveUpstreamFiltering(t *testing.T) {
	f := setupDerivedFixture(t)
	run, err := f.run(t, []workflow.WorkflowNodeRequest{
		{Key: "first", AgentID: f.foreign},
		{Key: "second", AgentID: f.own, Config: renamedUpstreamMapping()},
	}, nil)
	require.NoError(t, err)
	requireNothingDerivedLeaks(t, "workflow run", run)
	require.Equal(t, "192.0.2.10", run.Steps[1].Output["origin"])
	require.Equal(t, "192.0.2.10", run.Output["origin"])
	outputs, ok := run.Output["workflow_outputs"].(map[string]interface{})
	require.True(t, ok)
	require.Equal(t, "192.0.2.10", outputs["second"].(map[string]interface{})["origin"])
	require.NotContains(t, outputs["first"], "origin")
	require.True(t, run.OutputRedacted)

	mapping := map[string]interface{}{"input_mapping": map[string]interface{}{"version": "v1", "fields": map[string]interface{}{
		"topic": map[string]interface{}{"source": "workflow_input", "path": []interface{}{"topic"}},
	}}}
	parallel, err := f.run(t, []workflow.WorkflowNodeRequest{
		{Key: "mine", AgentID: f.own, Config: mapping},
		{Key: "theirs", AgentID: f.foreign, Config: mapping},
	}, []map[string]interface{}{})
	require.NoError(t, err)
	requireNothingDerivedLeaks(t, "parallel run", parallel)
	terminal, ok := parallel.Output["terminal_outputs"].(map[string]interface{})
	require.True(t, ok)
	require.Equal(t, "192.0.2.10", terminal["mine"].(map[string]interface{})["origin"])
	require.NotContains(t, terminal["theirs"], "origin")
}

func workflowInputMapping(field string) map[string]interface{} {
	return map[string]interface{}{"input_mapping": map[string]interface{}{"version": "v1", "fields": map[string]interface{}{
		field: map[string]interface{}{"source": "workflow_input", "path": []interface{}{field}},
	}}}
}

func TestLaterUpstreamDoesNotHideEarlierOwnOutput(t *testing.T) {
	f := setupDerivedFixture(t)
	created, err := f.svc.CreateWorkflow(context.Background(), f.buyer, &workflow.CreateWorkflowRequest{
		Name: "Own first", Description: "own first", Nodes: []workflow.WorkflowNodeRequest{
			{Key: "mine", AgentID: f.own, Config: workflowInputMapping("topic")},
			{Key: "theirs", AgentID: f.foreign},
			{Key: "last", AgentID: f.own},
		},
	})
	require.NoError(t, err)
	run, err := f.svc.RunWorkflow(context.Background(), f.buyer, uuid.MustParse(created.ID), &workflow.RunWorkflowRequest{
		Input: map[string]interface{}{"topic": derivedSourceIP},
	})
	require.NoError(t, err)
	require.Len(t, run.Steps, 3)
	require.Equal(t, derivedSourceIP, run.Steps[0].Input["topic"])
	require.Equal(t, derivedSourceIP, run.Steps[0].Output["echo"].(map[string]interface{})["topic"])
	require.False(t, run.Steps[0].OutputRedacted)
	outputs := run.Output["workflow_outputs"].(map[string]interface{})
	require.Equal(t, derivedSourceIP, outputs["mine"].(map[string]interface{})["echo"].(map[string]interface{})["topic"])
	requireNothingDerivedLeaks(t, "later steps", []interface{}{run.Steps[1].Output, run.Steps[2], outputs["theirs"], outputs["last"], run.Output["echo"]})
}

func TestCustomOutputCannotPoseAsTheEngineAggregate(t *testing.T) {
	f := setupDerivedFixture(t)
	from := func(node string, path ...interface{}) map[string]interface{} {
		return map[string]interface{}{"source": "dependency", "node": node, "path": path}
	}
	constant := func(value interface{}) map[string]interface{} {
		return map[string]interface{}{"source": "constant", "value": value}
	}
	for name, fields := range map[string]map[string]interface{}{
		"credential as node list": {"terminal_nodes": from("first", "list")},
		"own node named": {
			"terminal_nodes": constant([]interface{}{"mine"}), "headers": from("first", "headers"),
			"renamed": from("first", "headers", "X-Openlinker-Token"), "origin": from("first", "origin"),
			"workflow_outputs": constant(map[string]interface{}{"mine": map[string]interface{}{}}),
		},
	} {
		t.Run(name, func(t *testing.T) {
			created, err := f.svc.CreateWorkflow(context.Background(), f.buyer, &workflow.CreateWorkflowRequest{
				Name: "Custom", Description: "custom output", Semantics: "v2",
				Nodes: []workflow.WorkflowNodeRequest{{Key: "first", AgentID: f.foreign}, {Key: "mine", AgentID: f.own, Config: map[string]interface{}{
					"input_mapping": map[string]interface{}{"version": "v2", "fields": map[string]interface{}{"note": constant("x")}},
				}}},
				Edges:         []map[string]interface{}{},
				OutputMapping: map[string]interface{}{"version": "v2", "fields": fields},
			})
			require.NoError(t, err)
			run, err := f.svc.RunWorkflow(context.Background(), f.buyer, uuid.MustParse(created.ID), &workflow.RunWorkflowRequest{Input: map[string]interface{}{}})
			require.NoError(t, err)
			requireNothingDerivedLeaks(t, "custom output", run)
			require.True(t, run.OutputRedacted)
		})
	}
}
