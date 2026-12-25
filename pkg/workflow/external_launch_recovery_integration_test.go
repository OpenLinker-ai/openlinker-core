package workflow_test

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/agent"
	"github.com/OpenLinker-ai/openlinker-core/pkg/externalexecution"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workflow"
)

const launchRecoveryCaller = "openlinker-cloud"

type launchRecoveryWorkflows struct {
	*workflow.Service
}

func (w launchRecoveryWorkflows) ValidateExternalExecutionTarget(
	ctx context.Context, ownerID, workflowID uuid.UUID,
) (*externalexecution.WorkflowTargetValidation, error) {
	return w.ValidateExternalExecutionTargetVersion(ctx, ownerID, workflowID, nil)
}

func (w launchRecoveryWorkflows) ValidateExternalExecutionTargetVersion(
	ctx context.Context, ownerID, workflowID uuid.UUID, versionID *uuid.UUID,
) (*externalexecution.WorkflowTargetValidation, error) {
	result, err := w.Service.ValidateExternalExecutionTargetVersion(ctx, ownerID, workflowID, versionID)
	if err != nil {
		return nil, err
	}
	return &externalexecution.WorkflowTargetValidation{
		TargetName: result.TargetName, Executable: result.Executable,
		UnavailableReason: result.UnavailableReason, ContractHash: result.ContractHash,
		TargetVersionID: result.TargetVersionID,
	}, nil
}

func (w launchRecoveryWorkflows) StartExternalWorkflowRun(
	ctx context.Context, caller string, ownerID, actorID, workflowID, requestID uuid.UUID, input map[string]interface{},
) (*workflow.WorkflowRunResponse, error) {
	return w.StartExternalExecutionWorkflowRun(ctx, caller, ownerID, actorID, workflowID, requestID, input)
}

type launchRecoveryFixture struct {
	pool       *pgxpool.Pool
	workflows  *workflow.Service
	external   *externalexecution.Service
	store      *externalexecution.SQLStore
	ownerID    uuid.UUID
	buyer      *externalexecution.Principal
	workflowID uuid.UUID
	hash       string
}

func newLaunchRecoveryFixture(t *testing.T) *launchRecoveryFixture {
	t.Helper()
	f := okAgentFixture(t)
	insertWorkflowAgentCapability(t, f.pool, f.agentID, `{"type":"object"}`)
	store := externalexecution.NewSQLStore(f.pool)
	external := externalexecution.NewService(
		agent.NewService(f.pool, newWorkflowRuntimeTestConfig(10, true)), f.runtime,
		launchRecoveryWorkflows{Service: f.svc}, store,
	)
	validation, err := external.ValidateTarget(context.Background(),
		&externalexecution.Principal{CallerServiceID: launchRecoveryCaller, ActorUserID: f.ownerID},
		&externalexecution.TargetValidationRequest{
			TargetType: externalexecution.TargetTypeWorkflow, TargetID: f.workflowID.String(),
			InputSchema: json.RawMessage(`{"type":"object"}`),
		})
	require.NoError(t, err)
	require.True(t, validation.Executable, "%#v", validation)
	return &launchRecoveryFixture{
		pool: f.pool, workflows: f.svc, external: external, store: store, ownerID: f.ownerID,
		buyer: &externalexecution.Principal{
			CallerServiceID: launchRecoveryCaller, ActorUserID: insertWorkflowUser(t, f.pool, "launch-recovery-buyer"),
		},
		workflowID: f.workflowID, hash: validation.ContractHash,
	}
}

func (f *launchRecoveryFixture) request(requestID uuid.UUID) *externalexecution.ExecutionRequest {
	return &externalexecution.ExecutionRequest{
		ExternalRequestID: requestID.String(), TargetType: externalexecution.TargetTypeWorkflow,
		TargetID: f.workflowID.String(), Input: map[string]interface{}{"topic": "recovery"},
		TraceID: "trace-launch-recovery", ExpectedContractHash: f.hash,
		InputSchema: json.RawMessage(`{"type":"object"}`),
	}
}

func (f *launchRecoveryFixture) setAdmission(t *testing.T, state string) {
	t.Helper()
	_, err := f.pool.Exec(context.Background(), `UPDATE workflow_admission SET state = $1 WHERE singleton`, state)
	require.NoError(t, err)
}

func (f *launchRecoveryFixture) strandLaunch(t *testing.T, requestID uuid.UUID) uuid.UUID {
	t.Helper()
	f.setAdmission(t, "draining")
	_, err := f.external.StartExecution(context.Background(), f.buyer, f.request(requestID))
	requireHTTPStatus(t, err, http.StatusServiceUnavailable)
	f.setAdmission(t, "open")
	record, err := f.store.Get(context.Background(), launchRecoveryCaller, requestID)
	require.NoError(t, err)
	require.Equal(t, "launching", record.StartState)
	require.NotNil(t, record.StartToken)
	return *record.StartToken
}

func (f *launchRecoveryFixture) expireLaunch(t *testing.T, requestID uuid.UUID) {
	t.Helper()
	_, err := f.pool.Exec(context.Background(), `
		UPDATE external_executions SET start_lease_until = clock_timestamp() - interval '1 second'
		WHERE caller_service_id = $1 AND external_request_id = $2 AND start_state = 'launching'`, launchRecoveryCaller, requestID)
	require.NoError(t, err)
}

func (f *launchRecoveryFixture) runsFor(t *testing.T) int {
	t.Helper()
	var count int
	require.NoError(t, f.pool.QueryRow(context.Background(),
		`SELECT COUNT(*) FROM workflow_runs WHERE workflow_id = $1`, f.workflowID).Scan(&count))
	return count
}

func (f *launchRecoveryFixture) staleFence(requestID, token uuid.UUID) workflow.ExternalExecutionLaunchFence {
	return workflow.ExternalExecutionLaunchFence{
		CallerServiceID: launchRecoveryCaller, ExternalRequestID: requestID,
		ActorUserID: f.buyer.ActorUserID, LaunchToken: token, ExpectedContractHash: f.hash,
	}
}

func requireHTTPStatus(t *testing.T, err error, status int) {
	t.Helper()
	var httpErr *httpx.HTTPError
	require.ErrorAs(t, err, &httpErr)
	require.Equal(t, status, httpErr.Status, httpErr.Message)
}

func TestExternalExecutionRetryRecoversExpiredWorkflowLaunch(t *testing.T) {
	f := newLaunchRecoveryFixture(t)
	ctx := context.Background()
	requestID := uuid.New()
	staleToken := f.strandLaunch(t, requestID)
	f.expireLaunch(t, requestID)

	started, err := f.external.StartExecution(ctx, f.buyer, f.request(requestID))
	require.NoError(t, err)
	require.Equal(t, 1, f.runsFor(t))
	record, err := f.store.Get(ctx, launchRecoveryCaller, requestID)
	require.NoError(t, err)
	require.Equal(t, "attached", record.StartState)
	require.NotNil(t, record.ExecutionID)
	require.Equal(t, started.ExecutionID, record.ExecutionID.String())

	stale, err := f.workflows.StartExternalExecutionWorkflowRunWithFence(
		ctx, f.ownerID, f.buyer.ActorUserID, f.workflowID, f.request(requestID).Input, f.staleFence(requestID, staleToken),
	)
	require.NoError(t, err)
	require.Equal(t, started.ExecutionID, stale.ID)
	require.Equal(t, 1, f.runsFor(t))
	after, rejected, err := f.store.RejectLaunch(ctx, launchRecoveryCaller, requestID, staleToken, "TARGET_UNAVAILABLE")
	require.NoError(t, err)
	require.False(t, rejected)
	require.Equal(t, "attached", after.StartState)

	replayed, err := f.external.StartExecution(ctx, f.buyer, f.request(requestID))
	require.NoError(t, err)
	require.Equal(t, started.ExecutionID, replayed.ExecutionID)
	require.Equal(t, 1, f.runsFor(t))
}

func TestExternalExecutionRetryAttachesRunCreatedBeforeLaunchExpired(t *testing.T) {
	f := newLaunchRecoveryFixture(t)
	ctx := context.Background()
	requestID := uuid.New()
	staleToken := f.strandLaunch(t, requestID)
	created, err := f.workflows.StartExternalExecutionWorkflowRunWithFence(
		ctx, f.ownerID, f.buyer.ActorUserID, f.workflowID, f.request(requestID).Input, f.staleFence(requestID, staleToken),
	)
	require.NoError(t, err)
	f.expireLaunch(t, requestID)

	started, err := f.external.StartExecution(ctx, f.buyer, f.request(requestID))
	require.NoError(t, err)
	require.Equal(t, created.ID, started.ExecutionID)
	require.Equal(t, 1, f.runsFor(t))
}

func TestExternalExecutionRetryDoesNotRecoverLiveOrCanceledLaunch(t *testing.T) {
	f := newLaunchRecoveryFixture(t)
	ctx := context.Background()

	liveID := uuid.New()
	liveToken := f.strandLaunch(t, liveID)
	_, err := f.external.StartExecution(ctx, f.buyer, f.request(liveID))
	requireHTTPStatus(t, err, http.StatusServiceUnavailable)
	live, err := f.store.Get(ctx, launchRecoveryCaller, liveID)
	require.NoError(t, err)
	require.Equal(t, "launching", live.StartState)
	require.Equal(t, liveToken, *live.StartToken)

	canceledID := uuid.New()
	f.strandLaunch(t, canceledID)
	_, _, err = f.store.RequestCancel(ctx, launchRecoveryCaller, canceledID, f.buyer.ActorUserID, "CALLER_REQUESTED")
	require.NoError(t, err)
	f.expireLaunch(t, canceledID)
	_, err = f.external.StartExecution(ctx, f.buyer, f.request(canceledID))
	requireHTTPStatus(t, err, http.StatusConflict)
	require.Equal(t, 0, f.runsFor(t))
	canceled, err := f.store.Get(ctx, launchRecoveryCaller, canceledID)
	require.NoError(t, err)
	require.NotEqual(t, "pending", canceled.StartState)
	require.Nil(t, canceled.ExecutionID)
}

func TestExternalExecutionRecoveredLaunchIsRevalidated(t *testing.T) {
	f := newLaunchRecoveryFixture(t)
	ctx := context.Background()
	requestID := uuid.New()
	staleToken := f.strandLaunch(t, requestID)
	_, err := f.pool.Exec(ctx, `UPDATE workflows SET status = 'archived' WHERE id = $1`, f.workflowID)
	require.NoError(t, err)
	f.expireLaunch(t, requestID)

	_, err = f.external.StartExecution(ctx, f.buyer, f.request(requestID))
	require.Error(t, err)
	require.Equal(t, 0, f.runsFor(t))
	record, err := f.store.Get(ctx, launchRecoveryCaller, requestID)
	require.NoError(t, err)
	require.Equal(t, "rejected", record.StartState)
	require.NotNil(t, record.RejectionCode)
	require.Equal(t, "TARGET_UNAVAILABLE", *record.RejectionCode)

	_, err = f.workflows.StartExternalExecutionWorkflowRunWithFence(
		ctx, f.ownerID, f.buyer.ActorUserID, f.workflowID, f.request(requestID).Input, f.staleFence(requestID, staleToken),
	)
	require.Error(t, err)
	require.Equal(t, 0, f.runsFor(t))
}
