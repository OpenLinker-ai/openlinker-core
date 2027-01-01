package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog/log"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/executioncontract"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

// Service persists workflows and executes Agent nodes through the runtime service.
type Service struct {
	queries    *db.Queries
	pool       *pgxpool.Pool
	runtime    workflowRuntime
	observer   runtime.WorkerObserver
	runUpdates runtime.RunUpdateSource

	// instanceID identifies this process as a workflow run lease owner.
	instanceID      uuid.UUID
	leaseTTL        time.Duration
	leaseRenewEvery time.Duration

	// Node execution defaults until definitions carry node policies.
	nodeTimeout       time.Duration
	nodeRetryAttempts int32
	nodeRetryBackoff  time.Duration
	parallelism       int
	maxNodes          int
	maxEdges          int

	// Run change notifications for event streams.
	listenerOnce sync.Once
	listener     *workflowRunListener
}

type workflowRuntime interface {
	RunUnprojected(context.Context, uuid.UUID, *runtime.RunRequest, string) (*runtime.RunResponse, error)
	GetRunUnprojected(context.Context, uuid.UUID, uuid.UUID) (*runtime.RunResponse, error)
}

const defaultWorkflowRunMaxAttempts int32 = 3

const (
	workflowInputMappingInvalidCode     = httpx.ErrorCode("WORKFLOW_INPUT_MAPPING_INVALID")
	workflowNodeInputSchemaMismatchCode = httpx.ErrorCode("WORKFLOW_NODE_INPUT_SCHEMA_MISMATCH")
)

const (
	workflowRunStatusPending  = "pending"
	workflowRunStatusRunning  = "running"
	workflowRunStatusPaused   = "paused"
	workflowRunStatusCanceled = "canceled"
	workflowRunStatusSuccess  = "success"
	workflowRunStatusFailed   = "failed"
)

const (
	runtimeRunStatusRunning  = "running"
	runtimeRunStatusPending  = "pending"
	runtimeRunStatusSuccess  = "success"
	runtimeRunStatusFailed   = "failed"
	runtimeRunStatusTimeout  = "timeout"
	runtimeRunStatusCanceled = "canceled"
)

const workflowNodeRunPollInterval = 250 * time.Millisecond
const workflowNodeRunPollMaxLoops = 240
const workflowRunClaimReleaseTimeout = 5 * time.Second
const workflowStepEvidenceWriteTimeout = 5 * time.Second

func normalizeRunStatus(status string) string {
	return strings.ToLower(strings.TrimSpace(status))
}

func NewService(pool *pgxpool.Pool, runtimeSvc *runtime.Service) *Service {
	svc := &Service{queries: db.New(pool), pool: pool, instanceID: uuid.New()}
	if runtimeSvc != nil {
		svc.runtime = runtime.WorkflowExecutor{Service: runtimeSvc}
	}
	return svc
}

// SetWorkerObserver installs payload-free test instrumentation only.
func (s *Service) SetWorkerObserver(observer runtime.WorkerObserver) {
	if s != nil {
		s.observer = observer
	}
}

// SetRunUpdateSource enables advisory event-driven child Run waits. The Run
// row remains authoritative and the legacy polling path remains the degraded
// fallback when the shared listener is unavailable.
func (s *Service) SetRunUpdateSource(source runtime.RunUpdateSource) {
	if s != nil {
		s.runUpdates = source
	}
}

func (s *Service) CreateWorkflow(ctx context.Context, userID uuid.UUID, req *CreateWorkflowRequest) (*WorkflowResponse, error) {
	if req == nil {
		return nil, httpx.BadRequest("请求体不能为空")
	}
	def, err := s.prepareWorkflowDefinition(ctx, userID, req)
	if err != nil {
		return nil, err
	}
	if s.pool == nil {
		return nil, httpx.Internal("workflow 存储未配置")
	}
	var workflowID uuid.UUID
	var written workflowVersionDefinition
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		created, err := s.queries.WithTx(tx).CreateWorkflow(ctx, db.CreateWorkflowParams{
			UserID:      userID,
			Name:        def.name,
			Description: def.description,
			Edges:       def.edgesJSON,
		})
		if err != nil {
			return err
		}
		workflowID = created.ID
		if err := writeWorkflowVersion(ctx, tx, created.ID, userID, def); err != nil {
			return err
		}
		written, err = loadWorkflowVersion(ctx, tx, created.ID, nil)
		return err
	})
	if err != nil {
		return nil, workflowWriteError(err, "workflow.CreateWorkflow", workflowID)
	}
	return s.workflowResponseForVersion(written), nil
}

func (s *Service) GetWorkflow(ctx context.Context, userID, workflowID uuid.UUID) (*WorkflowResponse, error) {
	if s.pool == nil {
		w, nodes, err := s.getWorkflowForOwner(ctx, userID, workflowID)
		if err != nil {
			return nil, err
		}
		resp := workflowToResponse(w, nodes)
		return &resp, nil
	}
	def, err := s.loadOwnedWorkflowVersion(ctx, userID, workflowID, nil)
	if err != nil {
		return nil, err
	}
	return s.workflowResponseForVersion(def), nil
}

func (s *Service) ListWorkflows(ctx context.Context, userID uuid.UUID, limit int32) (*WorkflowListResponse, error) {
	if limit <= 0 || limit > 50 {
		limit = 20
	}
	return s.ListWorkflowsPage(ctx, userID, "", "", "updated_desc", 1, limit)
}

// ListWorkflowsPage returns workflows with server-side search, status filter, sort, and pagination.
func (s *Service) ListWorkflowsPage(ctx context.Context, userID uuid.UUID, query, status, sort string, page, size int32) (*WorkflowListResponse, error) {
	page, size = normalizeWorkflowListPage(page, size)
	query = normalizeWorkflowListQuery(query)
	status = normalizeWorkflowListStatus(status)
	sort = normalizeWorkflowListSort(sort)
	offset := (page - 1) * size

	rows, err := s.queries.ListWorkflowsByUser(ctx, db.ListWorkflowsByUserParams{
		UserID: userID,
		Query:  query,
		Status: status,
		Sort:   sort,
		Limit:  size,
		Offset: offset,
	})
	if err != nil {
		log.Error().Err(err).Str("user_id", userID.String()).Msg("workflow.ListWorkflows")
		return nil, httpx.Internal("查询 workflows 失败")
	}
	total, err := s.queries.CountWorkflowsByUser(ctx, db.CountWorkflowsByUserParams{
		UserID: userID,
		Query:  query,
		Status: status,
	})
	if err != nil {
		log.Error().Err(err).Str("user_id", userID.String()).Msg("workflow.ListWorkflows: count")
		return nil, httpx.Internal("查询 workflow 数量失败")
	}
	items := make([]WorkflowResponse, 0, len(rows))
	workflowIDs := make([]uuid.UUID, 0, len(rows))
	for _, w := range rows {
		workflowIDs = append(workflowIDs, w.ID)
	}
	nodesByWorkflowID, err := s.listWorkflowNodesByWorkflowIDs(ctx, workflowIDs)
	if err != nil {
		log.Error().Err(err).Str("user_id", userID.String()).Msg("workflow.ListWorkflows: nodes")
		return nil, httpx.Internal("查询 workflow 节点失败")
	}
	for _, w := range rows {
		items = append(items, workflowToResponse(w, nodesByWorkflowID[w.ID]))
	}
	return &WorkflowListResponse{
		Items:        items,
		Total:        total,
		Page:         page,
		Size:         size,
		Query:        query,
		Sort:         sort,
		StatusFilter: status,
	}, nil
}

func normalizeWorkflowListPage(page, size int32) (int32, int32) {
	if page < 1 {
		page = 1
	}
	if size < 1 {
		size = 20
	}
	if size > 50 {
		size = 50
	}
	return page, size
}

func normalizeWorkflowListQuery(query string) string {
	query = strings.TrimSpace(query)
	if len([]rune(query)) > 200 {
		query = string([]rune(query)[:200])
	}
	return query
}

func normalizeWorkflowListStatus(status string) string {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "active":
		return "active"
	case "archived":
		return "archived"
	default:
		return ""
	}
}

func normalizeWorkflowListSort(sort string) string {
	switch strings.ToLower(strings.TrimSpace(sort)) {
	case "updated_asc":
		return "updated_asc"
	case "created_desc":
		return "created_desc"
	case "created_asc":
		return "created_asc"
	case "name_asc":
		return "name_asc"
	case "name_desc":
		return "name_desc"
	default:
		return "updated_desc"
	}
}

func (s *Service) RunWorkflow(ctx context.Context, userID, workflowID uuid.UUID, req *RunWorkflowRequest) (*WorkflowRunResponse, error) {
	if s.runtime == nil {
		return nil, httpx.Internal("workflow runtime 未配置")
	}
	w, nodes, graph, input, inputJSON, _, err := s.prepareWorkflowExecution(ctx, userID, workflowID, req)
	if err != nil {
		return nil, err
	}
	var run db.WorkflowRun
	err = s.admitWorkflowRun(ctx, workflowID, req, func(q *db.Queries, versionID *uuid.UUID) error {
		var createErr error
		run, createErr = q.CreateWorkflowRun(ctx, db.CreateWorkflowRunParams{
			WorkflowID:        workflowID,
			UserID:            userID,
			Input:             inputJSON,
			WorkflowVersionID: versionID,
		})
		return createErr
	})
	if err = workflowRunCreateError(err); err != nil {
		if !isWorkflowHTTPError(err) {
			log.Error().Err(err).Str("workflow_id", workflowID.String()).Msg("workflow.RunWorkflow: CreateWorkflowRun")
			return nil, httpx.Internal("创建 workflow_run 失败")
		}
		return nil, err
	}
	// Execute exactly the version the run pinned (an edit may have landed
	// between reading the definition and creating the run).
	if s.pool != nil {
		if w, nodes, err = s.getWorkflowRunDefinition(ctx, run); err != nil {
			return nil, err
		}
		if graph, err = workflowGraphFromDefinition(w, nodes); err != nil {
			return nil, err
		}
	}
	execCtx, finish, err := s.leaseNewWorkflowRun(ctx, run.ID)
	if err != nil {
		return nil, err
	}
	defer finish()
	resp, err := s.executeWorkflowRun(execCtx, w, nodes, graph, run, input)
	if err != nil {
		return nil, workflowExecutionError(err)
	}
	return resp, nil
}

// StartWorkflowRun creates a durable pending workflow run. A background worker
// will claim and execute it, so HTTP clients do not have to keep long requests open.
func (s *Service) StartWorkflowRun(ctx context.Context, userID, workflowID uuid.UUID, req *RunWorkflowRequest) (*WorkflowRunResponse, error) {
	if s.runtime == nil {
		return nil, httpx.Internal("workflow runtime 未配置")
	}
	_, _, _, _, inputJSON, maxAttempts, err := s.prepareWorkflowExecution(ctx, userID, workflowID, req)
	if err != nil {
		return nil, err
	}
	var run db.WorkflowRun
	err = s.admitWorkflowRun(ctx, workflowID, req, func(q *db.Queries, versionID *uuid.UUID) error {
		var createErr error
		run, createErr = q.CreatePendingWorkflowRun(ctx, db.CreatePendingWorkflowRunParams{
			WorkflowID:        workflowID,
			UserID:            userID,
			Input:             inputJSON,
			MaxAttempts:       maxAttempts,
			WorkflowVersionID: versionID,
		})
		return createErr
	})
	if err = workflowRunCreateError(err); err != nil {
		if !isWorkflowHTTPError(err) {
			log.Error().Err(err).Str("workflow_id", workflowID.String()).Msg("workflow.StartWorkflowRun: CreatePendingWorkflowRun")
			return nil, httpx.Internal("创建异步 workflow_run 失败")
		}
		return nil, err
	}
	resp := workflowRunToResponse(run, nil)
	return &resp, nil
}

// ValidateExternalExecutionTarget verifies that an actor-owned workflow is safe
// for external execution. Passing uuid.Nil to the existing Agent validator
// intentionally requires every node to be public and callable.
func (s *Service) ValidateExternalExecutionTarget(ctx context.Context, targetOwnerID, workflowID uuid.UUID) (*ExternalExecutionTargetValidation, error) {
	return s.ValidateExternalExecutionTargetVersion(ctx, targetOwnerID, workflowID, nil)
}

// ValidateExternalExecutionTargetVersion validates one definition version for
// external execution; versionID nil means the current version. Only v1
// semantics are executable until Cloud accepts the v2 contract.
func (s *Service) ValidateExternalExecutionTargetVersion(ctx context.Context, targetOwnerID, workflowID uuid.UUID, versionID *uuid.UUID) (*ExternalExecutionTargetValidation, error) {
	result := &ExternalExecutionTargetValidation{UnavailableReason: "not_found"}
	var w db.Workflow
	var nodes []db.WorkflowNode
	var err error
	if s.pool != nil {
		var def workflowVersionDefinition
		def, err = s.loadOwnedWorkflowVersion(ctx, targetOwnerID, workflowID, versionID)
		w, nodes = def.workflow, def.nodes
		if err == nil {
			result.TargetVersionID = def.id.String()
			if def.semantics != workflowSemanticsV1 {
				result.TargetName = w.Name
				result.UnavailableReason = "semantics_unsupported"
				return result, nil
			}
		}
	} else if versionID != nil {
		return result, nil
	} else {
		w, nodes, err = s.getWorkflowForOwner(ctx, targetOwnerID, workflowID)
	}
	if err != nil {
		var he *httpx.HTTPError
		if errors.As(err, &he) && he.Status < 500 {
			return result, nil
		}
		return nil, err
	}
	result.TargetName = w.Name
	if w.Status != "active" {
		result.UnavailableReason = "not_active"
		return result, nil
	}
	if len(nodes) == 0 {
		result.UnavailableReason = "no_nodes"
		return result, nil
	}
	if _, err := workflowGraphFromDefinition(w, nodes); err != nil {
		var he *httpx.HTTPError
		if errors.As(err, &he) && he.Status < 500 {
			result.UnavailableReason = "invalid_definition"
			return result, nil
		}
		return nil, err
	}
	if err := s.validateWorkflowStoredAgentsAvailable(ctx, uuid.Nil, nodes, true); err != nil {
		var he *httpx.HTTPError
		if errors.As(err, &he) && he.Status < 500 {
			result.UnavailableReason = "nodes_unavailable"
			return result, nil
		}
		return nil, err
	}
	contractHash, err := s.externalExecutionWorkflowContractHash(ctx, w, nodes)
	if err != nil {
		var he *httpx.HTTPError
		if errors.As(err, &he) && he.Status < 500 {
			result.UnavailableReason = "nodes_unavailable"
			return result, nil
		}
		return nil, err
	}
	result.Executable = true
	result.UnavailableReason = ""
	result.ContractHash = contractHash
	result.SessionIsolation = s.workflowSessionIsolation(ctx, nodes)
	return result, nil
}

func (s *Service) workflowSessionIsolation(ctx context.Context, nodes []db.WorkflowNode) string {
	agentIDs := make([]uuid.UUID, 0, len(nodes))
	for _, node := range nodes {
		agentIDs = append(agentIDs, node.AgentID)
	}
	statuses, err := runtime.SessionIsolationOfAgents(ctx, s.queries, agentIDs)
	if err != nil {
		log.Warn().Err(err).Msg("workflow.workflowSessionIsolation")
	}
	return runtime.CombineSessionIsolation(statuses)
}

func (s *Service) externalExecutionWorkflowContractHash(ctx context.Context, w db.Workflow, nodes []db.WorkflowNode) (string, error) {
	return s.externalExecutionWorkflowContractHashWith(ctx, s.queries, w, nodes)
}

func (s *Service) externalExecutionWorkflowContractHashWith(ctx context.Context, q *db.Queries, w db.Workflow, nodes []db.WorkflowNode) (string, error) {
	rawEdges := []map[string]interface{}{}
	if len(w.Edges) > 0 {
		if err := json.Unmarshal(w.Edges, &rawEdges); err != nil {
			return "", httpx.BadRequest("workflow edges 不是合法 JSON")
		}
	}
	nodeKeys := make([]string, 0, len(nodes))
	for _, node := range nodes {
		nodeKeys = append(nodeKeys, node.NodeKey)
	}
	edges, err := normalizeWorkflowEdges(nodeKeys, rawEdges)
	if err != nil {
		return "", err
	}
	agentHashes := map[uuid.UUID]string{}
	contractNodes := make([]executioncontract.WorkflowNode, 0, len(nodes))
	for _, node := range nodes {
		agentHash, ok := agentHashes[node.AgentID]
		if !ok {
			agentRow, err := q.GetAgentByID(ctx, node.AgentID)
			if err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					return "", httpx.Conflict("workflow node Agent 当前不可用于外部执行")
				}
				return "", err
			}
			capability, err := q.GetAgentCapabilityByAgentID(ctx, node.AgentID)
			if err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					return "", httpx.Conflict("workflow node Agent 缺少 capability")
				}
				return "", err
			}
			inputSchema := map[string]interface{}{}
			outputSchema := map[string]interface{}{}
			if json.Unmarshal(capability.InputSchema, &inputSchema) != nil || json.Unmarshal(capability.OutputSchema, &outputSchema) != nil {
				return "", httpx.Conflict("workflow node Agent capability 无效")
			}
			mcpToolName := ""
			if agentRow.MCPToolName != nil {
				mcpToolName = *agentRow.MCPToolName
			}
			authHeaderName := ""
			if agentRow.EndpointAuthHeaderName != nil {
				authHeaderName = *agentRow.EndpointAuthHeaderName
			}
			agentHash, err = executioncontract.AgentHash(executioncontract.Agent{
				ID: node.AgentID.String(), ConnectionMode: agentRow.ConnectionMode,
				EndpointURL: agentRow.EndpointURL, MCPToolName: mcpToolName,
				MCPTransport: agentRow.MCPTransport, AuthHeaderName: authHeaderName,
				CapabilityVersion: capability.Version, InputSchema: inputSchema, OutputSchema: outputSchema,
			})
			if err != nil {
				return "", httpx.Conflict("workflow node Agent capability 无效")
			}
			agentHashes[node.AgentID] = agentHash
		}
		config := map[string]interface{}{}
		if len(node.Config) > 0 && json.Unmarshal(node.Config, &config) != nil {
			return "", httpx.BadRequest("workflow node config 不是合法 JSON")
		}
		contractNodes = append(contractNodes, executioncontract.WorkflowNode{
			ID: node.ID.String(), Key: node.NodeKey, Type: node.NodeType, AgentID: node.AgentID.String(),
			Config: config, Position: node.Position, AgentContractHash: agentHash,
		})
	}
	hash, err := executioncontract.WorkflowHash(executioncontract.Workflow{ID: w.ID.String(), Edges: edges, Nodes: contractNodes})
	if err != nil {
		return "", httpx.Conflict("workflow execution contract 无效")
	}
	return hash, nil
}

// StartExternalExecutionWorkflowRun keeps target ownership and result ownership
// separate. The run ID is derived from the verified caller plus its request ID,
// so retries remain idempotent without allowing cross-service collisions.
func (s *Service) StartExternalExecutionWorkflowRun(
	ctx context.Context,
	callerServiceID string,
	targetOwnerID, actorUserID, workflowID, externalRequestID uuid.UUID,
	input map[string]interface{},
) (*WorkflowRunResponse, error) {
	callerServiceID = strings.TrimSpace(callerServiceID)
	if callerServiceID == "" || targetOwnerID == uuid.Nil || actorUserID == uuid.Nil || workflowID == uuid.Nil || externalRequestID == uuid.Nil {
		return nil, httpx.BadRequest("external workflow 执行参数无效")
	}
	input, inputJSON, err := normalizeExternalExecutionWorkflowInput(input)
	if err != nil {
		return nil, httpx.BadRequest("input 不是合法 JSON")
	}
	if replay, found, err := s.lookupExternalExecutionWorkflowRun(
		ctx,
		callerServiceID,
		actorUserID,
		workflowID,
		externalRequestID,
		input,
		defaultWorkflowRunMaxAttempts,
	); err != nil || found {
		return replay, err
	}

	if s.runtime == nil {
		return nil, httpx.Internal("workflow runtime 未配置")
	}
	w, nodes, err := s.getWorkflowForOwner(ctx, targetOwnerID, workflowID)
	if err != nil {
		return nil, err
	}
	if w.Status != "active" {
		return nil, httpx.Conflict("workflow 当前不可执行")
	}
	if len(nodes) == 0 {
		return nil, httpx.Conflict("workflow 没有可执行节点")
	}
	if _, err := workflowGraphFromDefinition(w, nodes); err != nil {
		return nil, err
	}
	if err := s.validateWorkflowStoredAgentsAvailable(ctx, uuid.Nil, nodes, true); err != nil {
		return nil, err
	}
	runID := externalExecutionWorkflowRunID(callerServiceID, externalRequestID)
	run, err := s.queries.CreatePendingExternalExecutionWorkflowRun(ctx, db.CreatePendingExternalExecutionWorkflowRunParams{
		ID:          runID,
		WorkflowID:  workflowID,
		UserID:      actorUserID,
		Input:       inputJSON,
		MaxAttempts: defaultWorkflowRunMaxAttempts,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		replay, found, lookupErr := s.lookupExternalExecutionWorkflowRun(
			ctx,
			callerServiceID,
			actorUserID,
			workflowID,
			externalRequestID,
			input,
			defaultWorkflowRunMaxAttempts,
		)
		if lookupErr != nil {
			return nil, lookupErr
		}
		if found {
			return replay, nil
		}
		// No row and no identity: the insert was refused by admission.
		return nil, errWorkflowAdmissionDraining
	}
	if err != nil {
		log.Error().Err(err).Str("workflow_id", workflowID.String()).Str("external_request_id", externalRequestID.String()).Msg("workflow.StartExternalExecutionWorkflowRun")
		return nil, httpx.Internal("创建 external workflow_run 失败")
	}
	resp := workflowRunToResponse(run, nil)
	return &resp, nil
}

func externalExecutionWorkflowRunID(callerServiceID string, externalRequestID uuid.UUID) uuid.UUID {
	return uuid.NewHash(sha256.New(), uuid.NameSpaceOID, []byte(callerServiceID+"\x00"+externalRequestID.String()), 5)
}

// LookupExternalExecutionWorkflowRun performs the read-only half of external
// workflow execution idempotency. The deterministic caller/request identity is
// resolved without consulting the mutable Workflow definition. A committed
// row must still match every execution semantic; a missing row is returned as
// a clean miss and never creates a workflow run.
func (s *Service) LookupExternalExecutionWorkflowRun(
	ctx context.Context,
	callerServiceID string,
	actorUserID, workflowID, externalRequestID uuid.UUID,
	input map[string]interface{},
) (*WorkflowRunResponse, bool, error) {
	callerServiceID = strings.TrimSpace(callerServiceID)
	if callerServiceID == "" || actorUserID == uuid.Nil || workflowID == uuid.Nil || externalRequestID == uuid.Nil {
		return nil, false, httpx.BadRequest("external workflow 执行参数无效")
	}
	normalizedInput, _, err := normalizeExternalExecutionWorkflowInput(input)
	if err != nil {
		return nil, false, httpx.BadRequest("input 不是合法 JSON")
	}
	return s.lookupExternalExecutionWorkflowRun(
		ctx,
		callerServiceID,
		actorUserID,
		workflowID,
		externalRequestID,
		normalizedInput,
		defaultWorkflowRunMaxAttempts,
	)
}

func (s *Service) lookupExternalExecutionWorkflowRun(
	ctx context.Context,
	callerServiceID string,
	actorUserID, workflowID, externalRequestID uuid.UUID,
	input map[string]interface{},
	maxAttempts int32,
) (*WorkflowRunResponse, bool, error) {
	runID := externalExecutionWorkflowRunID(callerServiceID, externalRequestID)
	run, err := s.queries.GetWorkflowRunByID(ctx, runID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, false, nil
		}
		log.Error().Err(err).
			Str("workflow_id", workflowID.String()).
			Str("external_request_id", externalRequestID.String()).
			Msg("workflow.LookupExternalExecutionWorkflowRun")
		return nil, false, httpx.Internal("查询 external workflow_run 失败")
	}
	if !externalExecutionWorkflowRunMatches(run, workflowID, actorUserID, input, maxAttempts) {
		return nil, false, httpx.Conflict("external_request_id 已用于其他 workflow 执行")
	}

	resp := workflowRunToResponse(run, nil)
	return &resp, true, nil
}

func normalizeExternalExecutionWorkflowInput(input map[string]interface{}) (map[string]interface{}, []byte, error) {
	if input == nil {
		input = map[string]interface{}{}
	}
	encoded, err := json.Marshal(input)
	if err != nil {
		return nil, nil, err
	}
	normalized := map[string]interface{}{}
	if err := json.Unmarshal(encoded, &normalized); err != nil {
		return nil, nil, err
	}
	return normalized, encoded, nil
}

func externalExecutionWorkflowRunMatches(run db.WorkflowRun, workflowID, actorUserID uuid.UUID, input map[string]interface{}, maxAttempts int32) bool {
	if run.WorkflowID != workflowID || run.UserID != actorUserID || run.MaxAttempts != maxAttempts {
		return false
	}
	existing := map[string]interface{}{}
	if len(run.Input) > 0 && json.Unmarshal(run.Input, &existing) != nil {
		return false
	}
	normalizedInput, _, err := normalizeExternalExecutionWorkflowInput(input)
	if err != nil {
		return false
	}
	return reflect.DeepEqual(existing, normalizedInput)
}

func (s *Service) CompareWorkflowRuns(ctx context.Context, userID, baseRunID, candidateRunID uuid.UUID) (*WorkflowRunComparisonResponse, error) {
	baseRun, err := s.getWorkflowRunForOwner(ctx, userID, baseRunID)
	if err != nil {
		return nil, err
	}
	candidateRun, err := s.getWorkflowRunForOwner(ctx, userID, candidateRunID)
	if err != nil {
		return nil, err
	}
	if baseRun.WorkflowID != candidateRun.WorkflowID {
		return nil, httpx.Conflict("只能对比同一个 workflow 的运行")
	}
	baseSteps, err := s.queries.ListWorkflowRunSteps(ctx, baseRun.ID)
	if err != nil {
		log.Error().Err(err).Str("workflow_run_id", baseRun.ID.String()).Msg("workflow.CompareWorkflowRuns: base steps")
		return nil, httpx.Internal("查询 workflow_run_steps 失败")
	}
	candidateSteps, err := s.queries.ListWorkflowRunSteps(ctx, candidateRun.ID)
	if err != nil {
		log.Error().Err(err).Str("workflow_run_id", candidateRun.ID.String()).Msg("workflow.CompareWorkflowRuns: candidate steps")
		return nil, httpx.Internal("查询 workflow_run_steps 失败")
	}
	for _, side := range []struct {
		run   *db.WorkflowRun
		steps []db.WorkflowRunStep
	}{{&baseRun, baseSteps}, {&candidateRun, candidateSteps}} {
		if err := s.showWorkflowRunAsViewed(ctx, userID, side.run, side.steps); err != nil {
			return nil, err
		}
	}
	resp := compareWorkflowRuns(baseRun, candidateRun, baseSteps, candidateSteps)
	return &resp, nil
}

func (s *Service) PauseWorkflowRun(ctx context.Context, userID, workflowRunID uuid.UUID) (*WorkflowRunResponse, error) {
	run, err := s.getWorkflowRunForOwner(ctx, userID, workflowRunID)
	if err != nil {
		return nil, err
	}
	switch run.Status {
	case workflowRunStatusPaused:
		return s.GetWorkflowRun(ctx, userID, workflowRunID)
	case workflowRunStatusPending:
	case workflowRunStatusRunning:
		if run.ClaimedAt == nil {
			return nil, httpx.Conflict("同步执行中的 workflow_run 不支持暂停")
		}
	default:
		return nil, httpx.Conflict("只有 pending / running workflow_run 可以暂停")
	}
	if _, err := s.queries.PauseWorkflowRun(ctx, workflowRunID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return s.GetWorkflowRun(ctx, userID, workflowRunID)
		}
		log.Error().Err(err).Str("workflow_run_id", workflowRunID.String()).Msg("workflow.PauseWorkflowRun")
		return nil, httpx.Internal("暂停 workflow_run 失败")
	}
	return s.GetWorkflowRun(ctx, userID, workflowRunID)
}

func (s *Service) ResumeWorkflowRun(ctx context.Context, userID, workflowRunID uuid.UUID) (*WorkflowRunResponse, error) {
	run, err := s.getWorkflowRunForOwner(ctx, userID, workflowRunID)
	if err != nil {
		return nil, err
	}
	if run.Status != workflowRunStatusPaused {
		return nil, httpx.Conflict("只有 paused workflow_run 可以恢复")
	}
	if run.ClaimedAt != nil {
		return nil, httpx.Conflict("workflow_run 仍在完成暂停，请稍后再恢复")
	}
	if _, err := s.queries.ResumeWorkflowRun(ctx, workflowRunID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			current, getErr := s.GetWorkflowRun(ctx, userID, workflowRunID)
			if getErr != nil {
				return nil, getErr
			}
			if current.Status == workflowRunStatusPaused && current.ClaimedAt != "" {
				return nil, httpx.Conflict("workflow_run 仍在完成暂停，请稍后再恢复")
			}
			return current, nil
		}
		log.Error().Err(err).Str("workflow_run_id", workflowRunID.String()).Msg("workflow.ResumeWorkflowRun")
		return nil, httpx.Internal("恢复 workflow_run 失败")
	}
	return s.GetWorkflowRun(ctx, userID, workflowRunID)
}

func (s *Service) CancelWorkflowRun(ctx context.Context, userID, workflowRunID uuid.UUID) (*WorkflowRunResponse, error) {
	// Lightweight query fakes used by the pure service tests do not expose a
	// transaction pool. Production always takes the durable evidence path below.
	if s.pool == nil {
		return s.cancelWorkflowRunCompatibility(ctx, userID, workflowRunID)
	}
	evidence, err := s.requestWorkflowCancellation(
		ctx, userID, workflowRunID, "OWNER_CANCEL_REQUESTED",
		cancellationRequester{userID: userID, via: cancellationRequestedViaOwner},
	)
	if err != nil {
		return nil, err
	}
	if evidence.State == "not_applied" {
		return nil, httpx.Conflict("只有 pending / running / paused workflow_run 可以取消")
	}
	if evidence.State == "requested" || evidence.State == "stopping" {
		if err := s.reconcileWorkflowCancellation(ctx, userID, workflowRunID); err != nil {
			log.Error().Err(err).Str("workflow_run_id", workflowRunID.String()).Msg("workflow.CancelWorkflowRun: reconcile")
			return nil, httpx.Internal("workflow child 取消状态正在确认")
		}
	}
	return s.GetWorkflowRun(ctx, userID, workflowRunID)
}

func (s *Service) cancelWorkflowRunCompatibility(ctx context.Context, userID, workflowRunID uuid.UUID) (*WorkflowRunResponse, error) {
	run, err := s.getWorkflowRunForOwner(ctx, userID, workflowRunID)
	if err != nil {
		return nil, err
	}
	switch run.Status {
	case workflowRunStatusCanceled:
		return s.GetWorkflowRun(ctx, userID, workflowRunID)
	case workflowRunStatusPending, workflowRunStatusRunning, workflowRunStatusPaused:
	default:
		return nil, httpx.Conflict("只有 pending / running / paused workflow_run 可以取消")
	}
	if _, err := s.queries.CancelWorkflowRun(ctx, workflowRunID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return s.GetWorkflowRun(ctx, userID, workflowRunID)
		}
		log.Error().Err(err).Str("workflow_run_id", workflowRunID.String()).Msg("workflow.CancelWorkflowRun")
		return nil, httpx.Internal("取消 workflow_run 失败")
	}
	return s.GetWorkflowRun(ctx, userID, workflowRunID)
}

func (s *Service) ListWorkflowRuns(ctx context.Context, userID, workflowID uuid.UUID, limit int32) (*WorkflowRunListResponse, error) {
	if limit <= 0 || limit > 50 {
		limit = 20
	}
	return s.ListWorkflowRunsPage(ctx, userID, workflowID, "", "", "created_desc", 1, limit)
}

// ListWorkflowRunsPage returns workflow run history with server-side search,
// status filtering, sorting, and pagination.
func (s *Service) ListWorkflowRunsPage(ctx context.Context, userID, workflowID uuid.UUID, query, status, sort string, page, size int32) (*WorkflowRunListResponse, error) {
	page, size = normalizeWorkflowListPage(page, size)
	query = normalizeWorkflowListQuery(query)
	status = normalizeWorkflowRunStatusFilter(status)
	sort = normalizeWorkflowRunListSort(sort)
	offset := (page - 1) * size
	if _, _, err := s.getWorkflowForOwner(ctx, userID, workflowID); err != nil {
		return nil, err
	}
	rows, err := s.queries.ListWorkflowRunsByWorkflow(ctx, db.ListWorkflowRunsByWorkflowParams{
		WorkflowID: workflowID,
		Query:      query,
		Status:     status,
		Sort:       sort,
		Limit:      size,
		Offset:     offset,
		UserID:     userID,
	})
	if err != nil {
		log.Error().Err(err).Str("workflow_id", workflowID.String()).Msg("workflow.ListWorkflowRuns")
		return nil, httpx.Internal("查询 workflow_runs 失败")
	}
	total, err := s.queries.CountWorkflowRunsByWorkflow(ctx, db.CountWorkflowRunsByWorkflowParams{
		WorkflowID: workflowID,
		Query:      query,
		Status:     status,
		UserID:     userID,
	})
	if err != nil {
		log.Error().Err(err).Str("workflow_id", workflowID.String()).Msg("workflow.ListWorkflowRuns: count")
		return nil, httpx.Internal("查询 workflow_run 数量失败")
	}
	items := make([]WorkflowRunResponse, 0, len(rows))
	runIDs := make([]uuid.UUID, 0, len(rows))
	for _, run := range rows {
		runIDs = append(runIDs, run.ID)
	}
	stepsByRunID, err := s.listWorkflowRunStepsByRunIDs(ctx, runIDs)
	if err != nil {
		log.Error().Err(err).Str("workflow_id", workflowID.String()).Msg("workflow.ListWorkflowRuns: steps")
		return nil, httpx.Internal("查询 workflow_run_steps 失败")
	}
	for _, run := range rows {
		item := workflowRunToResponse(run, stepsByRunID[run.ID])
		if err := s.projectWorkflowRun(ctx, userID, &item); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	if s.pool != nil {
		if err := decorateWorkflowRunStopEvidence(ctx, s.pool, items); err != nil {
			log.Warn().Err(err).Msg("workflow.ListWorkflowRuns: decorate")
		}
	}
	return &WorkflowRunListResponse{
		Items:        items,
		Total:        total,
		Page:         page,
		Size:         size,
		Query:        query,
		Sort:         sort,
		StatusFilter: status,
	}, nil
}

func normalizeWorkflowRunStatusFilter(status string) string {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case workflowRunStatusPending:
		return workflowRunStatusPending
	case workflowRunStatusRunning:
		return workflowRunStatusRunning
	case workflowRunStatusPaused:
		return workflowRunStatusPaused
	case workflowRunStatusCanceled:
		return workflowRunStatusCanceled
	case workflowRunStatusSuccess:
		return workflowRunStatusSuccess
	case workflowRunStatusFailed:
		return workflowRunStatusFailed
	default:
		return ""
	}
}

func normalizeWorkflowRunListSort(sort string) string {
	switch strings.ToLower(strings.TrimSpace(sort)) {
	case "created_asc":
		return "created_asc"
	case "updated_desc":
		return "updated_desc"
	case "updated_asc":
		return "updated_asc"
	case "finished_desc":
		return "finished_desc"
	case "finished_asc":
		return "finished_asc"
	case "status_asc":
		return "status_asc"
	case "status_desc":
		return "status_desc"
	default:
		return "created_desc"
	}
}

func (s *Service) prepareWorkflowExecution(
	ctx context.Context,
	userID, workflowID uuid.UUID,
	req *RunWorkflowRequest,
) (db.Workflow, []db.WorkflowNode, *workflowGraph, map[string]interface{}, []byte, int32, error) {
	var w db.Workflow
	var nodes []db.WorkflowNode
	var err error
	if versionID, versionErr := s.requestedWorkflowVersionID(ctx, workflowID, req); versionErr != nil {
		return db.Workflow{}, nil, nil, nil, nil, 0, versionErr
	} else if versionID != nil {
		def, loadErr := s.loadOwnedWorkflowVersion(ctx, userID, workflowID, versionID)
		w, nodes, err = def.workflow, def.nodes, loadErr
	} else {
		w, nodes, err = s.getWorkflowForOwner(ctx, userID, workflowID)
	}
	if err != nil {
		return db.Workflow{}, nil, nil, nil, nil, 0, err
	}
	if w.Status == workflowStatusArchived {
		return db.Workflow{}, nil, nil, nil, nil, 0, errWorkflowArchived
	}
	if len(nodes) == 0 {
		return db.Workflow{}, nil, nil, nil, nil, 0, httpx.BadRequest("workflow 没有可执行节点")
	}
	graph, err := workflowGraphFromDefinition(w, nodes)
	if err != nil {
		return db.Workflow{}, nil, nil, nil, nil, 0, err
	}
	input := map[string]interface{}{}
	maxAttempts := defaultWorkflowRunMaxAttempts
	if req != nil {
		if req.Input != nil {
			input = req.Input
		}
		if req.MaxAttempts > 0 {
			if req.MaxAttempts > 10 {
				return db.Workflow{}, nil, nil, nil, nil, 0, httpx.Unprocessable("max_attempts 不能超过 10")
			}
			maxAttempts = req.MaxAttempts
		}
	}
	inputJSON, err := json.Marshal(input)
	if err != nil {
		return db.Workflow{}, nil, nil, nil, nil, 0, httpx.BadRequest("input 不是合法 JSON")
	}
	if err := s.validateWorkflowStoredAgentsAvailable(ctx, userID, nodes, true); err != nil {
		return db.Workflow{}, nil, nil, nil, nil, 0, err
	}
	return w, nodes, graph, input, inputJSON, maxAttempts, nil
}

func workflowChildRunIDFromResponse(resp *runtime.RunResponse) (uuid.UUID, error) {
	if resp == nil {
		return uuid.Nil, errors.New("workflow runtime 返回空响应")
	}
	raw := strings.TrimSpace(resp.RunID)
	if raw == "" {
		return uuid.Nil, errors.New("workflow node runID 为空")
	}
	runID, err := uuid.Parse(raw)
	if err != nil || runID == uuid.Nil {
		return uuid.Nil, errors.New("workflow node runID 无效")
	}
	return runID, nil
}

// workflowNodeRunIdempotencyKey keeps the human node key out of the wire key.
// Node keys may contain any valid Unicode text, while Run idempotency keys are
// deliberately restricted to printable ASCII. Hashing the normalized semantic
// key preserves deterministic retries without narrowing the workflow schema.
func workflowNodeRunIdempotencyKey(workflowRunID uuid.UUID, nodeKey string) string {
	digest := sha256.Sum256([]byte(strings.TrimSpace(nodeKey)))
	return fmt.Sprintf("workflow/%s/node/%x", workflowRunID, digest)
}

func isWorkflowContextError(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

func (s *Service) waitForRuntimeRunCompletion(ctx context.Context, userID, runID uuid.UUID) (*runtime.RunResponse, error) {
	if runID == uuid.Nil {
		return nil, fmt.Errorf("workflow node runID 为空")
	}
	if s.runUpdates != nil && s.runUpdates.Healthy() {
		subscription, err := s.runUpdates.SubscribeRun(runID)
		if err == nil {
			defer subscription.Close()
			return s.waitForRuntimeRunCompletionByEvent(ctx, userID, runID, subscription)
		}
	}
	return s.waitForRuntimeRunCompletionByPolling(ctx, userID, runID)
}

func (s *Service) waitForRuntimeRunCompletionByPolling(
	ctx context.Context,
	userID, runID uuid.UUID,
) (*runtime.RunResponse, error) {
	deadline, timeout := workflowChildWaitDeadline(ctx)
	return s.waitForRuntimeRunCompletionByPollingUntil(ctx, userID, runID, deadline, timeout, "poll")
}

// workflowChildWaitDeadline bounds one observation of a child Run. The
// executor waits until the attempt's deadline (carried by ctx); waiting is
// only observation and its end never decides the attempt by itself.
func workflowChildWaitDeadline(ctx context.Context) (time.Time, time.Duration) {
	if deadline, ok := ctx.Deadline(); ok {
		return deadline, time.Until(deadline)
	}
	timeout := workflowNodeRunPollInterval * workflowNodeRunPollMaxLoops
	return time.Now().Add(timeout), timeout
}

func (s *Service) waitForRuntimeRunCompletionByEvent(
	ctx context.Context,
	userID, runID uuid.UUID,
	subscription runtime.RunUpdateSubscription,
) (*runtime.RunResponse, error) {
	deadline, timeout := workflowChildWaitDeadline(ctx)
	reason := "event_initial"
	for {
		if s.observer != nil {
			s.observer.ObserveWorker(runtime.WorkerObservation{
				Category: "workflow.child_run.query", Reason: reason, BatchSize: 1,
			})
		}
		childRun, err := s.runtime.GetRunUnprojected(ctx, userID, runID)
		if err != nil {
			return nil, err
		}
		childRun.Status = normalizeRunStatus(childRun.Status)
		switch childRun.Status {
		case runtimeRunStatusSuccess, runtimeRunStatusFailed, runtimeRunStatusTimeout, runtimeRunStatusCanceled:
			return childRun, nil
		case runtimeRunStatusRunning, runtimeRunStatusPending:
		default:
			return childRun, nil
		}

		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil, fmt.Errorf("workflow node run %s did not finish within %s", runID.String(), timeout)
		}
		healthCheck := 2 * time.Second
		if remaining < healthCheck {
			healthCheck = remaining
		}
		waitCtx, cancel := context.WithTimeout(ctx, healthCheck)
		waitErr := subscription.Wait(waitCtx)
		cancel()
		if waitErr == nil {
			reason = "event_wake"
			continue
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if time.Until(deadline) <= 0 {
			reason = "deadline_final"
			continue
		}
		if !s.runUpdates.Healthy() {
			return s.waitForRuntimeRunCompletionByPollingUntil(ctx, userID, runID, deadline, timeout, "degraded_poll")
		}
		if !errors.Is(waitErr, context.DeadlineExceeded) {
			// Advisory wake failures degrade to the pre-existing database path;
			// they are not Workflow business failures.
			return s.waitForRuntimeRunCompletionByPollingUntil(ctx, userID, runID, deadline, timeout, "degraded_poll")
		}
	}
}

func (s *Service) waitForRuntimeRunCompletionByPollingUntil(
	ctx context.Context,
	userID, runID uuid.UUID,
	deadline time.Time,
	timeout time.Duration,
	reason string,
) (*runtime.RunResponse, error) {
	for time.Now().Before(deadline) {
		if s.observer != nil {
			s.observer.ObserveWorker(runtime.WorkerObservation{
				Category: "workflow.child_run.query", Reason: reason, BatchSize: 1,
			})
		}
		childRun, err := s.runtime.GetRunUnprojected(ctx, userID, runID)
		if err != nil {
			return nil, err
		}
		childRun.Status = normalizeRunStatus(childRun.Status)
		switch childRun.Status {
		case runtimeRunStatusSuccess, runtimeRunStatusFailed, runtimeRunStatusTimeout, runtimeRunStatusCanceled:
			return childRun, nil
		case runtimeRunStatusRunning, runtimeRunStatusPending:
		default:
			return childRun, nil
		}
		wait := workflowNodeRunPollInterval
		if remaining := time.Until(deadline); remaining < wait {
			wait = remaining
		}
		if wait <= 0 {
			break
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	return nil, fmt.Errorf("workflow node run %s did not finish within %s", runID.String(), timeout)
}

// GetWorkflowRun 返回给查看者的 workflow run：各节点 Agent 的输出按创作者是否是查看者过滤。
func (s *Service) GetWorkflowRun(ctx context.Context, userID, workflowRunID uuid.UUID) (*WorkflowRunResponse, error) {
	return s.workflowRunForViewer(ctx, userID, workflowRunID, false)
}

func (s *Service) workflowRunForViewer(ctx context.Context, userID, workflowRunID uuid.UUID, executor bool) (*WorkflowRunResponse, error) {
	resp, err := s.readWorkflowRun(ctx, userID, workflowRunID, executor)
	if err != nil {
		return nil, err
	}
	if err := s.projectWorkflowRun(ctx, userID, resp); err != nil {
		return nil, err
	}
	return resp, nil
}

// GetWorkflowRunUnprojected 与 GetWorkflowRun 的权限相同但返回原文，只给内部调用方。
func (s *Service) GetWorkflowRunUnprojected(ctx context.Context, userID, workflowRunID uuid.UUID) (*WorkflowRunResponse, error) {
	return s.readWorkflowRun(ctx, userID, workflowRunID, false)
}

func (s *Service) readWorkflowRun(ctx context.Context, userID, workflowRunID uuid.UUID, executor bool) (*WorkflowRunResponse, error) {
	if s.pool == nil {
		run, err := s.getWorkflowRunForOwner(ctx, userID, workflowRunID)
		if err != nil {
			return nil, err
		}
		steps, err := s.queries.ListWorkflowRunSteps(ctx, workflowRunID)
		if err != nil {
			log.Error().Err(err).Str("workflow_run_id", workflowRunID.String()).Msg("workflow.GetWorkflowRun: steps")
			return nil, httpx.Internal("查询 workflow_run_steps 失败")
		}
		resp := workflowRunToResponse(run, steps)
		return &resp, nil
	}
	// One REPEATABLE READ READ ONLY transaction: the run (with its revision),
	// steps, logical nodes and stop evidence come from one snapshot.
	var resp *WorkflowRunResponse
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		q := s.queries.WithTx(tx)
		read := q.GetOrdinaryWorkflowRunByID
		if executor {
			read = q.GetWorkflowRunByID
		}
		run, err := read(ctx, workflowRunID)
		if errors.Is(err, pgx.ErrNoRows) || (err == nil && run.UserID != userID) {
			return httpx.NotFound("workflow_run 不存在")
		}
		if err != nil {
			return err
		}
		steps, err := q.ListWorkflowRunSteps(ctx, workflowRunID)
		if err != nil {
			return err
		}
		built := workflowRunToResponse(run, steps)
		items := []WorkflowRunResponse{built}
		if err := decorateWorkflowRunStopEvidence(ctx, tx, items); err != nil {
			return err
		}
		resp = &items[0]
		rows, err := tx.Query(ctx, `
			SELECT node_key, state, COALESCE(effective_attempt, 0), COALESCE(skip_reason, '')
			FROM workflow_run_nodes WHERE workflow_run_id = $1 ORDER BY node_key
		`, workflowRunID)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var node WorkflowRunNodeResponse
			if err := rows.Scan(&node.NodeKey, &node.State, &node.EffectiveAttempt, &node.SkipReason); err != nil {
				return err
			}
			resp.Nodes = append(resp.Nodes, node)
		}
		return rows.Err()
	})
	if err != nil {
		if isWorkflowHTTPError(err) {
			return nil, err
		}
		log.Error().Err(err).Str("workflow_run_id", workflowRunID.String()).Msg("workflow.GetWorkflowRun")
		return nil, httpx.Internal("查询 workflow_run 失败")
	}
	return resp, nil
}

// decorateWorkflowRunStopEvidence adds the unconfirmed-children markers, the
// pinned version number and the revision. A child is unconfirmed when its
// stop record or the run's public cancellation ended without a stop
// confirmation, or when Runtime classifies it so; finished retryable runs use
// the same child union and classifier as the Retry/Rerun gate, so the marker
// agrees with what Retry will require.
func decorateWorkflowRunStopEvidence(ctx context.Context, q db.DBTX, items []WorkflowRunResponse) error {
	if q == nil || len(items) == 0 {
		return nil
	}
	ids := make([]uuid.UUID, 0, len(items))
	byID := map[string]int{}
	for i, item := range items {
		if id, err := uuid.Parse(item.ID); err == nil {
			ids = append(ids, id)
			byID[item.ID] = i
		}
	}
	rows, err := q.Query(ctx, `
		SELECT r.id,
		       EXISTS (SELECT 1 FROM workflow_step_stops s WHERE s.workflow_run_id = r.id AND s.state = 'unconfirmed')
		       OR EXISTS (SELECT 1 FROM workflow_run_cancellations c WHERE c.workflow_run_id = r.id AND c.state = 'unconfirmed'),
		       r.unconfirmed_children_acknowledged_by,
		       (SELECT v.version FROM workflow_versions v WHERE v.id = r.workflow_version_id),
		       r.revision
		FROM workflow_runs r WHERE r.id = ANY($1::uuid[])
	`, ids)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id uuid.UUID
		var unconfirmed bool
		var acknowledgedBy *uuid.UUID
		var version *int32
		var revision int64
		if err := rows.Scan(&id, &unconfirmed, &acknowledgedBy, &version, &revision); err != nil {
			return err
		}
		item := &items[byID[id.String()]]
		item.HasUnconfirmedChildren = unconfirmed
		if acknowledgedBy != nil {
			item.UnconfirmedChildrenAcknowledgedBy = acknowledgedBy.String()
		}
		if version != nil {
			item.WorkflowVersion = *version
		}
		item.Revision = revision
	}
	if err := rows.Err(); err != nil {
		return err
	}
	rows.Close()
	return decorateWorkflowRunChildEvidence(ctx, q, items)
}

// decorateWorkflowRunChildEvidence marks finished runs (any terminal status:
// Retry and step Rerun both read this evidence) whose child Runs Runtime
// classifies as unconfirmed. It reads the children of the whole page in one
// query and classifies them in three, with the same union and classifier as
// the Retry/Rerun gate.
func decorateWorkflowRunChildEvidence(ctx context.Context, q db.DBTX, items []WorkflowRunResponse) error {
	byID := map[uuid.UUID][]int{}
	ids := []uuid.UUID{}
	for i, item := range items {
		if item.HasUnconfirmedChildren {
			continue
		}
		switch item.Status {
		case workflowRunStatusFailed, workflowRunStatusCanceled, workflowRunStatusSuccess:
		default:
			continue
		}
		id, err := uuid.Parse(item.ID)
		if err != nil {
			continue
		}
		if _, seen := byID[id]; !seen {
			ids = append(ids, id)
		}
		byID[id] = append(byID[id], i)
	}
	if len(ids) == 0 {
		return nil
	}
	rows, err := q.Query(ctx, `
		SELECT DISTINCT workflow_run_id, child_id FROM (
		    SELECT workflow_run_id, run_id AS child_id FROM workflow_step_launches
		    WHERE workflow_run_id = ANY($1::uuid[]) AND run_id IS NOT NULL
		    UNION ALL
		    SELECT workflow_run_id, run_id FROM workflow_run_steps
		    WHERE workflow_run_id = ANY($1::uuid[]) AND run_id IS NOT NULL
		) children
	`, ids)
	if err != nil {
		return err
	}
	childrenOf := map[uuid.UUID][]uuid.UUID{}
	children := []uuid.UUID{}
	seenChild := map[uuid.UUID]bool{}
	for rows.Next() {
		var runID, childID uuid.UUID
		if err := rows.Scan(&runID, &childID); err != nil {
			rows.Close()
			return err
		}
		childrenOf[runID] = append(childrenOf[runID], childID)
		if !seenChild[childID] {
			seenChild[childID] = true
			children = append(children, childID)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	evidence, err := runtime.ClassifyWorkflowChildStops(ctx, q, children)
	if err != nil {
		return err
	}
	for runID, childIDs := range childrenOf {
		for _, childID := range childIDs {
			if evidence[childID].State != runtime.WorkflowChildStopUnconfirmed {
				continue
			}
			for _, i := range byID[runID] {
				items[i].HasUnconfirmedChildren = true
			}
			break
		}
	}
	return nil
}

func (s *Service) getWorkflowRunForOwner(ctx context.Context, userID, workflowRunID uuid.UUID) (db.WorkflowRun, error) {
	run, err := s.queries.GetOrdinaryWorkflowRunByID(ctx, workflowRunID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return db.WorkflowRun{}, httpx.NotFound("workflow_run 不存在")
		}
		log.Error().Err(err).Str("workflow_run_id", workflowRunID.String()).Msg("workflow.getWorkflowRunForOwner")
		return db.WorkflowRun{}, httpx.Internal("查询 workflow_run 失败")
	}
	if run.UserID != userID {
		return db.WorkflowRun{}, httpx.NotFound("workflow_run 不存在")
	}
	return run, nil
}

func (s *Service) workflowRunStopped(ctx context.Context, userID, workflowRunID uuid.UUID) (bool, *WorkflowRunResponse, error) {
	run, err := s.queries.GetWorkflowRunByID(ctx, workflowRunID)
	if err != nil {
		log.Error().Err(err).Str("workflow_run_id", workflowRunID.String()).Msg("workflow.workflowRunStopped")
		return false, nil, httpx.Internal("查询 workflow_run 状态失败")
	}
	switch run.Status {
	case workflowRunStatusPaused, workflowRunStatusCanceled:
		resp, err := s.GetWorkflowRun(ctx, userID, workflowRunID)
		return true, resp, err
	default:
		return false, nil, nil
	}
}

func (s *Service) ClaimAndRunPendingWorkflow(ctx context.Context) (bool, error) {
	execute, claimed, err := s.ClaimPendingWorkflow(ctx)
	if err != nil || !claimed {
		return claimed, err
	}
	execute(ctx)
	return true, nil
}

// ClaimPendingWorkflow claims one pending run under a new execution lease
// and returns the function that executes it. The worker runs it in its own
// goroutine; executing keeps the lease renewed and releases it at the end.
func (s *Service) ClaimPendingWorkflow(ctx context.Context) (func(context.Context), bool, error) {
	if s.runtime == nil {
		return nil, false, httpx.Internal("workflow runtime 未配置")
	}
	if s.pool == nil {
		return nil, false, httpx.Internal("workflow 存储未配置")
	}
	run, lease, err := s.claimPendingWorkflowRunWithLease(ctx)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		log.Error().Err(err).Msg("workflow.ClaimPendingWorkflow: claim")
		return nil, false, httpx.Internal("认领 workflow_run 失败")
	}
	return func(execParent context.Context) {
		execCtx, stop := s.keepWorkflowRunLease(execParent, lease)
		defer s.releaseWorkflowRunLease(context.WithoutCancel(execParent), lease)
		defer stop()
		if err := s.executeClaimedWorkflowRun(execCtx, run); err != nil {
			log.Warn().Err(err).Str("workflow_run_id", run.ID.String()).Msg("workflow: execute claimed run")
		}
	}, true, nil
}

func (s *Service) RequeueStaleWorkflowRuns(ctx context.Context, staleAfter time.Duration) (int64, error) {
	if s.pool != nil {
		// Lease expiry, measured by the database clock, replaces the
		// claimed_at age; staleAfter only applies to the fake query layer.
		total, err := s.RecoverExpiredWorkflowRunLeases(ctx)
		if err != nil {
			log.Error().Err(err).Msg("workflow.RecoverExpiredWorkflowRunLeases")
			return 0, httpx.Internal("恢复超时 workflow_run 失败")
		}
		return total, nil
	}
	if staleAfter < 0 {
		staleAfter = 0
	}
	total, err := s.queries.RequeueStaleWorkflowRuns(ctx, time.Now().Add(-staleAfter))
	if err != nil {
		log.Error().Err(err).Dur("stale_after", staleAfter).Msg("workflow.RequeueStaleWorkflowRuns")
		return 0, httpx.Internal("恢复超时 workflow_run 失败")
	}
	return total, nil
}

func (s *Service) executeClaimedWorkflowRun(ctx context.Context, run db.WorkflowRun) error {
	if _, leased := workflowRunLeaseFrom(ctx); !leased && run.ClaimedAt != nil {
		defer s.releasePausedWorkflowRunClaim(ctx, run.ID, *run.ClaimedAt, run.AttemptCount)
	}

	w, nodes, err := s.getWorkflowRunDefinition(ctx, run)
	if err != nil {
		return s.failWorkflowRun(ctx, run.ID, err.Error())
	}
	if len(nodes) == 0 {
		return s.failWorkflowRun(ctx, run.ID, "workflow 没有可执行节点")
	}
	graph, err := workflowGraphFromDefinition(w, nodes)
	if err != nil {
		return s.failWorkflowRun(ctx, run.ID, err.Error())
	}
	input := map[string]interface{}{}
	if len(run.Input) > 0 {
		if err := json.Unmarshal(run.Input, &input); err != nil {
			return s.failWorkflowRun(ctx, run.ID, "workflow_run input 不是合法 JSON")
		}
	}
	// A reclaimed run resumes from its persisted attempts; nothing is deleted.
	if err := s.validateWorkflowStoredAgentsAvailable(ctx, run.UserID, nodes, true); err != nil {
		return s.failWorkflowRun(ctx, run.ID, err.Error())
	}
	_, err = s.executeWorkflowRun(ctx, w, nodes, graph, run, input)
	return workflowExecutionError(err)
}

func (s *Service) releasePausedWorkflowRunClaim(ctx context.Context, workflowRunID uuid.UUID, claimedAt time.Time, attemptCount int32) {
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), workflowRunClaimReleaseTimeout)
	defer cancel()
	if _, err := s.queries.ReleasePausedWorkflowRunClaim(releaseCtx, db.ReleasePausedWorkflowRunClaimParams{
		ID:                   workflowRunID,
		ExpectedClaimedAt:    claimedAt,
		ExpectedAttemptCount: attemptCount,
	}); err != nil {
		log.Warn().Err(err).Str("workflow_run_id", workflowRunID.String()).Msg("workflow.releasePausedWorkflowRunClaim")
	}
}

func (s *Service) getWorkflowForOwner(ctx context.Context, userID, workflowID uuid.UUID) (db.Workflow, []db.WorkflowNode, error) {
	if s.pool != nil {
		def, err := s.loadOwnedWorkflowVersion(ctx, userID, workflowID, nil)
		return def.workflow, def.nodes, err
	}
	w, err := s.queries.GetWorkflowByID(ctx, workflowID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return db.Workflow{}, nil, httpx.NotFound("workflow 不存在")
		}
		log.Error().Err(err).Str("workflow_id", workflowID.String()).Msg("workflow.getWorkflowForOwner")
		return db.Workflow{}, nil, httpx.Internal("查询 workflow 失败")
	}
	if w.UserID != userID {
		return db.Workflow{}, nil, httpx.NotFound("workflow 不存在")
	}
	nodes, err := s.queries.ListWorkflowNodes(ctx, workflowID)
	if err != nil {
		log.Error().Err(err).Str("workflow_id", workflowID.String()).Msg("workflow.getWorkflowForOwner: nodes")
		return db.Workflow{}, nil, httpx.Internal("查询 workflow 节点失败")
	}
	return w, nodes, nil
}

// getWorkflowRunDefinition reads the definition version a run executes.
func (s *Service) getWorkflowRunDefinition(ctx context.Context, run db.WorkflowRun) (db.Workflow, []db.WorkflowNode, error) {
	if s.pool == nil {
		return s.getWorkflowDefinition(ctx, run.WorkflowID)
	}
	versionID, err := s.workflowRunVersionID(ctx, run.ID)
	if err != nil {
		log.Error().Err(err).Str("workflow_run_id", run.ID.String()).Msg("workflow.getWorkflowRunDefinition")
		return db.Workflow{}, nil, httpx.Internal("查询 workflow 版本失败")
	}
	def, err := loadWorkflowVersion(ctx, s.pool, run.WorkflowID, &versionID)
	if err != nil {
		log.Error().Err(err).Str("workflow_run_id", run.ID.String()).Msg("workflow.getWorkflowRunDefinition")
		return db.Workflow{}, nil, httpx.Internal("查询 workflow 版本失败")
	}
	return def.workflow, def.nodes, nil
}

func (s *Service) getWorkflowDefinition(ctx context.Context, workflowID uuid.UUID) (db.Workflow, []db.WorkflowNode, error) {
	w, err := s.queries.GetWorkflowByID(ctx, workflowID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return db.Workflow{}, nil, httpx.NotFound("workflow 不存在")
		}
		log.Error().Err(err).Str("workflow_id", workflowID.String()).Msg("workflow.getWorkflowDefinition")
		return db.Workflow{}, nil, httpx.Internal("查询 workflow 失败")
	}
	nodes, err := s.queries.ListWorkflowNodes(ctx, workflowID)
	if err != nil {
		log.Error().Err(err).Str("workflow_id", workflowID.String()).Msg("workflow.getWorkflowDefinition: nodes")
		return db.Workflow{}, nil, httpx.Internal("查询 workflow 节点失败")
	}
	return w, nodes, nil
}

func (s *Service) listWorkflowNodesByWorkflowIDs(ctx context.Context, workflowIDs []uuid.UUID) (map[uuid.UUID][]db.WorkflowNode, error) {
	grouped := map[uuid.UUID][]db.WorkflowNode{}
	if len(workflowIDs) == 0 {
		return grouped, nil
	}
	nodes, err := s.queries.ListWorkflowNodesByWorkflowIDs(ctx, workflowIDs)
	if err != nil {
		return nil, err
	}
	for _, node := range nodes {
		grouped[node.WorkflowID] = append(grouped[node.WorkflowID], node)
	}
	return grouped, nil
}

func (s *Service) listWorkflowRunStepsByRunIDs(ctx context.Context, runIDs []uuid.UUID) (map[uuid.UUID][]db.WorkflowRunStep, error) {
	grouped := map[uuid.UUID][]db.WorkflowRunStep{}
	if len(runIDs) == 0 {
		return grouped, nil
	}
	steps, err := s.queries.ListWorkflowRunStepsByRunIDs(ctx, runIDs)
	if err != nil {
		return nil, err
	}
	for _, step := range steps {
		grouped[step.WorkflowRunID] = append(grouped[step.WorkflowRunID], step)
	}
	return grouped, nil
}

type workflowAgentRef struct {
	NodeKey string
	Title   string
	AgentID uuid.UUID
}

func (s *Service) validateWorkflowRequestAgentsAvailable(ctx context.Context, userID uuid.UUID, nodes []WorkflowNodeRequest, requireRuntimeOnline bool) error {
	refs := make([]workflowAgentRef, 0, len(nodes))
	for _, node := range nodes {
		refs = append(refs, workflowAgentRef{
			NodeKey: strings.TrimSpace(node.Key),
			Title:   strings.TrimSpace(node.Title),
			AgentID: node.AgentID,
		})
	}
	return s.validateWorkflowAgentsAvailable(ctx, userID, refs, requireRuntimeOnline)
}

func (s *Service) validateWorkflowStoredAgentsAvailable(ctx context.Context, userID uuid.UUID, nodes []db.WorkflowNode, requireRuntimeOnline bool) error {
	return s.validateWorkflowStoredAgentsAvailableWith(ctx, s.queries, userID, nodes, requireRuntimeOnline)
}

func (s *Service) validateWorkflowStoredAgentsAvailableWith(ctx context.Context, q *db.Queries, userID uuid.UUID, nodes []db.WorkflowNode, requireRuntimeOnline bool) error {
	refs := make([]workflowAgentRef, 0, len(nodes))
	for _, node := range nodes {
		refs = append(refs, workflowAgentRef{
			NodeKey: node.NodeKey,
			Title:   node.Title,
			AgentID: node.AgentID,
		})
	}
	return s.validateWorkflowAgentsAvailableWith(ctx, q, userID, refs, requireRuntimeOnline)
}

func (s *Service) validateWorkflowAgentsAvailable(ctx context.Context, userID uuid.UUID, refs []workflowAgentRef, requireRuntimeOnline bool) error {
	return s.validateWorkflowAgentsAvailableWith(ctx, s.queries, userID, refs, requireRuntimeOnline)
}

func (s *Service) validateWorkflowAgentsAvailableWith(ctx context.Context, q *db.Queries, userID uuid.UUID, refs []workflowAgentRef, requireRuntimeOnline bool) error {
	for _, ref := range refs {
		if ref.AgentID == uuid.Nil {
			return httpx.BadRequest("workflow node agent_id 不能为空")
		}
		agentRow, err := q.GetAgentByID(ctx, ref.AgentID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return httpx.Conflict("workflow node Agent 当前不可用于工作流: " + workflowAgentRefLabel(ref))
			}
			log.Error().Err(err).Str("agent_id", ref.AgentID.String()).Msg("workflow.validateWorkflowAgentsAvailable: GetAgentByID")
			return httpx.Internal("校验 workflow Agent 失败")
		}
		if agentRow.LifecycleStatus != "active" || (agentRow.Visibility != "public" && agentRow.CreatorID != userID) {
			return httpx.Conflict("workflow node Agent 当前不可用于工作流: " + workflowAgentRefLabel(ref))
		}
		if agentRow.CreatorID != userID && hasReservedWorkflowAgentTag(agentRow.Tags) {
			return httpx.Conflict("workflow node Agent 当前不可用于工作流: " + workflowAgentRefLabel(ref))
		}
		callable, err := s.workflowAgentCallableWith(ctx, q, agentRow, requireRuntimeOnline)
		if err != nil {
			return err
		}
		if !callable {
			return httpx.Conflict("workflow node Agent 当前不可调用: " + workflowAgentRefLabel(ref))
		}
	}
	return nil
}

func hasReservedWorkflowAgentTag(tags []string) bool {
	for _, tag := range tags {
		switch strings.ToLower(strings.TrimSpace(tag)) {
		case "internal", "test", "testing", "validation":
			return true
		}
		switch strings.TrimSpace(tag) {
		case "内部", "测试", "验收":
			return true
		}
	}
	return false
}

func (s *Service) workflowAgentCallable(ctx context.Context, agentRow db.Agent, requireRuntimeOnline bool) (bool, error) {
	return s.workflowAgentCallableWith(ctx, s.queries, agentRow, requireRuntimeOnline)
}

func (s *Service) workflowAgentCallableWith(ctx context.Context, q *db.Queries, agentRow db.Agent, requireRuntimeOnline bool) (bool, error) {
	if agentRow.ConnectionMode == "runtime" {
		hasActiveSession, err := q.HasActiveRuntimeSessionForAgent(ctx, agentRow.ID)
		if err != nil {
			log.Error().Err(err).Str("agent_id", agentRow.ID.String()).Msg("workflow.workflowAgentCallable: HasActiveRuntimeSessionForAgent")
			return false, httpx.Internal("校验 Workflow 的 Runtime Worker 连接状态失败")
		}
		// Runtime Session is the current source of truth. A newly registered
		// Runtime Agent has no historical availability snapshot yet, while an
		// active Session already proves that it can accept work. Likewise, a
		// recovered Session supersedes an older unreachable snapshot.
		if hasActiveSession {
			return true, nil
		}
		if requireRuntimeOnline {
			return false, nil
		}
	}

	snapshot, err := q.GetAgentAvailabilitySnapshot(ctx, agentRow.ID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		log.Error().Err(err).Str("agent_id", agentRow.ID.String()).Msg("workflow.workflowAgentCallable: GetAgentAvailabilitySnapshot")
		return false, httpx.Internal("校验 workflow Agent 可用性失败")
	}
	if snapshot.AvailabilityStatus == "unreachable" {
		return false, nil
	}
	return true, nil
}

func workflowAgentRefLabel(ref workflowAgentRef) string {
	if ref.Title != "" {
		return ref.Title
	}
	if ref.NodeKey != "" {
		return ref.NodeKey
	}
	return ref.AgentID.String()
}

func (s *Service) failWorkflowRun(ctx context.Context, workflowRunID uuid.UUID, message string) error {
	msg := truncate(message, maxStoredErrorBytes)
	if err := s.failWorkflowRunAtomic(ctx, workflowRunID, msg); err != nil {
		if errors.Is(err, errWorkflowRunLeaseLost) {
			return err
		}
		log.Error().Err(err).Str("workflow_run_id", workflowRunID.String()).Msg("workflow.failWorkflowRun")
		return httpx.Internal("更新 workflow_run 失败")
	}
	return httpx.Internal("workflow 执行失败: " + msg)
}

func (s *Service) copyWorkflowRunStep(ctx context.Context, workflowRunID uuid.UUID, sourceStep db.WorkflowRunStep) error {
	return s.fencedWrite(ctx, workflowRunID, func(q *db.Queries) error {
		return copyWorkflowRunStepWith(ctx, q, workflowRunID, sourceStep)
	})
}

func copyWorkflowRunStepWith(ctx context.Context, q *db.Queries, workflowRunID uuid.UUID, sourceStep db.WorkflowRunStep) error {
	step, err := q.CreateWorkflowRunStep(ctx, db.CreateWorkflowRunStepParams{
		WorkflowRunID:  workflowRunID,
		WorkflowNodeID: sourceStep.WorkflowNodeID,
		NodeKey:        sourceStep.NodeKey,
		AgentID:        sourceStep.AgentID,
		Input:          sourceStep.Input,
		Sequence:       sourceStep.Sequence,
	})
	if err != nil {
		log.Error().Err(err).Str("workflow_run_id", workflowRunID.String()).Str("node_key", sourceStep.NodeKey).Msg("workflow.copyWorkflowRunStep: create")
		return httpx.Internal("复制 workflow step 失败")
	}
	output := sourceStep.Output
	if len(output) == 0 {
		output = []byte(`{}`)
	}
	if _, err := q.MarkWorkflowRunStepSuccess(ctx, db.MarkWorkflowRunStepSuccessParams{
		ID:     step.ID,
		RunID:  sourceStep.RunID,
		Output: output,
	}); err != nil {
		log.Error().Err(err).Str("workflow_run_id", workflowRunID.String()).Str("node_key", sourceStep.NodeKey).Msg("workflow.copyWorkflowRunStep: success")
		return httpx.Internal("复制 workflow step 输出失败")
	}
	return nil
}

type workflowGraph struct {
	Parents  map[string][]string
	Children map[string][]string
	Levels   [][]db.WorkflowNode
	Sequence map[string]int32
	Sinks    []string
}

func normalizeWorkflowEdgesFromRequest(nodes []WorkflowNodeRequest, rawEdges []map[string]interface{}) ([]map[string]interface{}, error) {
	nodeKeys := make([]string, 0, len(nodes))
	for _, node := range nodes {
		nodeKeys = append(nodeKeys, strings.TrimSpace(node.Key))
	}
	// Omitted/null edges retain the legacy sequential default. Persist it as
	// explicit edges so an intentional [] remains an independent graph after
	// saving, loading, validation and external execution contract hashing.
	if rawEdges == nil {
		rawEdges = sequentialWorkflowEdges(nodeKeys)
	}
	return normalizeWorkflowEdges(nodeKeys, rawEdges)
}

func sequentialWorkflowEdges(nodeKeys []string) []map[string]interface{} {
	edges := make([]map[string]interface{}, 0)
	for i := 1; i < len(nodeKeys); i++ {
		edges = append(edges, map[string]interface{}{"from": nodeKeys[i-1], "to": nodeKeys[i]})
	}
	return edges
}

func validateWorkflowGraphFromRequest(nodes []WorkflowNodeRequest, edges []map[string]interface{}) error {
	dbNodes := make([]db.WorkflowNode, 0, len(nodes))
	for i, node := range nodes {
		dbNodes = append(dbNodes, db.WorkflowNode{
			NodeKey:  strings.TrimSpace(node.Key),
			AgentID:  node.AgentID,
			Position: int32(i),
		})
	}
	_, err := buildWorkflowGraph(dbNodes, edges)
	return err
}

func workflowGraphFromDefinition(w db.Workflow, nodes []db.WorkflowNode) (*workflowGraph, error) {
	rawEdges := []map[string]interface{}{}
	if len(w.Edges) > 0 {
		if err := json.Unmarshal(w.Edges, &rawEdges); err != nil {
			return nil, httpx.BadRequest("workflow edges 不是合法 JSON")
		}
	}
	nodeKeys := make([]string, 0, len(nodes))
	for _, node := range nodes {
		nodeKeys = append(nodeKeys, node.NodeKey)
	}
	edges, err := normalizeWorkflowEdges(nodeKeys, rawEdges)
	if err != nil {
		return nil, err
	}
	return buildWorkflowGraph(nodes, edges)
}

func normalizeWorkflowEdges(nodeKeys []string, rawEdges []map[string]interface{}) ([]map[string]interface{}, error) {
	if len(rawEdges) == 0 {
		return []map[string]interface{}{}, nil
	}
	known := map[string]struct{}{}
	for _, key := range nodeKeys {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		if _, exists := known[key]; exists {
			return nil, httpx.BadRequest("workflow node key 不能重复: " + key)
		}
		known[key] = struct{}{}
	}
	seen := map[string]struct{}{}
	edges := make([]map[string]interface{}, 0, len(rawEdges))
	for _, raw := range rawEdges {
		from := workflowEdgeEndpoint(raw, "from", "source", "source_key", "sourceKey")
		to := workflowEdgeEndpoint(raw, "to", "target", "target_key", "targetKey")
		if from == "" || to == "" {
			return nil, httpx.BadRequest("workflow edge 必须包含 from/to")
		}
		if from == to {
			return nil, httpx.BadRequest("workflow edge 不能连接自身: " + from)
		}
		if _, ok := known[from]; !ok {
			return nil, httpx.BadRequest("workflow edge from 不存在: " + from)
		}
		if _, ok := known[to]; !ok {
			return nil, httpx.BadRequest("workflow edge to 不存在: " + to)
		}
		key := from + "->" + to
		if _, ok := seen[key]; ok {
			return nil, httpx.BadRequest("workflow edge 不能重复: " + key)
		}
		seen[key] = struct{}{}
		edge := map[string]interface{}{"from": from, "to": to}
		for k, v := range raw {
			if isWorkflowEndpointKey(k) {
				continue
			}
			edge[k] = v
		}
		edges = append(edges, edge)
	}
	return edges, nil
}

func buildWorkflowGraph(nodes []db.WorkflowNode, edges []map[string]interface{}) (*workflowGraph, error) {
	index := map[string]int{}
	byKey := map[string]db.WorkflowNode{}
	for i, node := range nodes {
		index[node.NodeKey] = i
		byKey[node.NodeKey] = node
	}
	parents := map[string][]string{}
	children := map[string][]string{}
	inDegree := map[string]int{}
	for _, node := range nodes {
		parents[node.NodeKey] = []string{}
		children[node.NodeKey] = []string{}
		inDegree[node.NodeKey] = 0
	}
	for _, edge := range edges {
		from := workflowEdgeEndpoint(edge, "from")
		to := workflowEdgeEndpoint(edge, "to")
		if _, ok := byKey[from]; !ok {
			return nil, httpx.BadRequest("workflow edge from 不存在: " + from)
		}
		if _, ok := byKey[to]; !ok {
			return nil, httpx.BadRequest("workflow edge to 不存在: " + to)
		}
		children[from] = append(children[from], to)
		parents[to] = append(parents[to], from)
		inDegree[to]++
	}
	sortWorkflowKeys := func(keys []string) {
		sort.Slice(keys, func(i, j int) bool {
			return index[keys[i]] < index[keys[j]]
		})
	}
	for key := range parents {
		sortWorkflowKeys(parents[key])
		sortWorkflowKeys(children[key])
	}
	ready := make([]string, 0)
	for _, node := range nodes {
		if inDegree[node.NodeKey] == 0 {
			ready = append(ready, node.NodeKey)
		}
	}
	sortWorkflowKeys(ready)
	levels := [][]db.WorkflowNode{}
	sequence := map[string]int32{}
	processed := 0
	var seq int32
	for len(ready) > 0 {
		current := append([]string{}, ready...)
		ready = []string{}
		level := make([]db.WorkflowNode, 0, len(current))
		for _, key := range current {
			level = append(level, byKey[key])
			sequence[key] = seq
			seq++
			processed++
			for _, child := range children[key] {
				inDegree[child]--
			}
		}
		for _, node := range nodes {
			if inDegree[node.NodeKey] == 0 {
				if _, alreadySequenced := sequence[node.NodeKey]; !alreadySequenced {
					ready = append(ready, node.NodeKey)
				}
			}
		}
		sortWorkflowKeys(ready)
		levels = append(levels, level)
	}
	if processed != len(nodes) {
		return nil, httpx.BadRequest("workflow edges 存在环，无法执行 DAG")
	}
	sinks := make([]string, 0)
	for _, node := range nodes {
		if len(children[node.NodeKey]) == 0 {
			sinks = append(sinks, node.NodeKey)
		}
	}
	sortWorkflowKeys(sinks)
	return &workflowGraph{
		Parents:  parents,
		Children: children,
		Levels:   levels,
		Sequence: sequence,
		Sinks:    sinks,
	}, nil
}

func workflowEdgeEndpoint(edge map[string]interface{}, keys ...string) string {
	for _, key := range keys {
		if raw, ok := edge[key]; ok {
			if s, ok := raw.(string); ok {
				return strings.TrimSpace(s)
			}
		}
	}
	return ""
}

func isWorkflowEndpointKey(key string) bool {
	switch key {
	case "from", "to", "source", "target", "source_key", "target_key", "sourceKey", "targetKey":
		return true
	default:
		return false
	}
}

func workflowFinalOutput(outputsByNode map[string]map[string]interface{}, sinks []string) map[string]interface{} {
	terminalOutputs := map[string]interface{}{}
	for _, key := range sinks {
		terminalOutputs[key] = outputsByNode[key]
	}
	if len(sinks) == 1 {
		final := map[string]interface{}{}
		for k, v := range outputsByNode[sinks[0]] {
			final[k] = v
		}
		final["terminal_nodes"] = append([]string{}, sinks...)
		final["workflow_outputs"] = workflowOutputsMap(outputsByNode)
		return final
	}
	return map[string]interface{}{
		"terminal_nodes":   append([]string{}, sinks...),
		"terminal_outputs": terminalOutputs,
		"workflow_outputs": workflowOutputsMap(outputsByNode),
	}
}

func workflowOutputsMap(outputsByNode map[string]map[string]interface{}) map[string]interface{} {
	out := map[string]interface{}{}
	keys := make([]string, 0, len(outputsByNode))
	for key := range outputsByNode {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		out[key] = outputsByNode[key]
	}
	return out
}

func workflowToResponse(w db.Workflow, nodes []db.WorkflowNode) WorkflowResponse {
	edges := []map[string]interface{}{}
	_ = json.Unmarshal(w.Edges, &edges)
	out := WorkflowResponse{
		ID:          w.ID.String(),
		Name:        w.Name,
		Description: w.Description,
		Status:      w.Status,
		Nodes:       make([]WorkflowNodeResponse, 0, len(nodes)),
		Edges:       edges,
		CreatedAt:   w.CreatedAt.UTC().Format(time.RFC3339),
		UpdatedAt:   w.UpdatedAt.UTC().Format(time.RFC3339),
	}
	for _, node := range nodes {
		out.Nodes = append(out.Nodes, workflowNodeToResponse(node))
	}
	return out
}

func workflowNodeToResponse(node db.WorkflowNode) WorkflowNodeResponse {
	config := map[string]interface{}{}
	_ = json.Unmarshal(node.Config, &config)
	return WorkflowNodeResponse{
		ID:       node.ID.String(),
		Key:      node.NodeKey,
		Type:     node.NodeType,
		AgentID:  node.AgentID.String(),
		Title:    node.Title,
		Config:   config,
		Position: node.Position,
	}
}

func workflowRunToResponse(run db.WorkflowRun, steps []db.WorkflowRunStep) WorkflowRunResponse {
	input := map[string]interface{}{}
	_ = json.Unmarshal(run.Input, &input)
	output := map[string]interface{}{}
	if len(run.Output) > 0 {
		_ = json.Unmarshal(run.Output, &output)
	}
	resp := WorkflowRunResponse{
		ID:           run.ID.String(),
		WorkflowID:   run.WorkflowID.String(),
		Status:       run.Status,
		Input:        input,
		Output:       output,
		Steps:        make([]WorkflowRunStepResponse, 0, len(steps)),
		AttemptCount: run.AttemptCount,
		MaxAttempts:  run.MaxAttempts,
		StartedAt:    run.StartedAt.UTC().Format(time.RFC3339),
		CreatedAt:    run.CreatedAt.UTC().Format(time.RFC3339),
		UpdatedAt:    run.UpdatedAt.UTC().Format(time.RFC3339),
	}
	if run.ErrorMessage != nil {
		resp.Error = *run.ErrorMessage
	}
	if run.NextRetryAt != nil {
		resp.NextRetryAt = run.NextRetryAt.UTC().Format(time.RFC3339)
	}
	if run.ClaimedAt != nil {
		resp.ClaimedAt = run.ClaimedAt.UTC().Format(time.RFC3339)
	}
	if run.LastWorkerError != nil {
		resp.LastWorkerError = *run.LastWorkerError
	}
	if run.FinishedAt != nil {
		resp.FinishedAt = run.FinishedAt.UTC().Format(time.RFC3339)
	}
	latest := map[uuid.UUID]int32{}
	for _, step := range steps {
		if step.Attempt > latest[step.WorkflowNodeID] {
			latest[step.WorkflowNodeID] = step.Attempt
		}
	}
	for _, step := range steps {
		stepResp := workflowRunStepToResponse(step)
		stepResp.Effective = step.Attempt == latest[step.WorkflowNodeID]
		resp.Steps = append(resp.Steps, stepResp)
	}
	return resp
}

func workflowRunStepToResponse(step db.WorkflowRunStep) WorkflowRunStepResponse {
	input := map[string]interface{}{}
	_ = json.Unmarshal(step.Input, &input)
	output := map[string]interface{}{}
	if len(step.Output) > 0 {
		_ = json.Unmarshal(step.Output, &output)
	}
	resp := WorkflowRunStepResponse{
		ID:        step.ID.String(),
		NodeID:    step.WorkflowNodeID.String(),
		NodeKey:   step.NodeKey,
		AgentID:   step.AgentID.String(),
		Status:    step.Status,
		Input:     input,
		Output:    output,
		Sequence:  step.Sequence,
		StartedAt: step.StartedAt.UTC().Format(time.RFC3339),
		Attempt:   step.Attempt,
		Source:    step.Source,
		startedAt: step.StartedAt,
	}
	if step.RunID != nil {
		resp.RunID = step.RunID.String()
	}
	if step.ErrorMessage != nil {
		resp.Error = *step.ErrorMessage
	}
	if step.FinishedAt != nil {
		resp.FinishedAt = step.FinishedAt.UTC().Format(time.RFC3339)
		resp.finishedAt = *step.FinishedAt
	}
	return resp
}

func latestWorkflowStepByNodeKey(steps []db.WorkflowRunStep) map[string]db.WorkflowRunStep {
	out := map[string]db.WorkflowRunStep{}
	for _, step := range steps {
		out[step.NodeKey] = step
	}
	return out
}

func workflowAffectedNodeKeys(graph *workflowGraph, nodeKey string) map[string]struct{} {
	affected := map[string]struct{}{nodeKey: {}}
	queue := []string{nodeKey}
	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]
		for _, child := range graph.Children[current] {
			if _, ok := affected[child]; ok {
				continue
			}
			affected[child] = struct{}{}
			queue = append(queue, child)
		}
	}
	return affected
}

func workflowStepOutputMap(step db.WorkflowRunStep) (map[string]interface{}, error) {
	output := map[string]interface{}{}
	if len(step.Output) == 0 {
		return output, nil
	}
	if err := json.Unmarshal(step.Output, &output); err != nil {
		return nil, fmt.Errorf("workflow step %s output 不是合法 JSON", step.NodeKey)
	}
	return output, nil
}

func compareWorkflowRuns(baseRun, candidateRun db.WorkflowRun, baseSteps, candidateSteps []db.WorkflowRunStep) WorkflowRunComparisonResponse {
	baseByKey := latestWorkflowStepByNodeKey(baseSteps)
	candidateByKey := latestWorkflowStepByNodeKey(candidateSteps)
	resp := WorkflowRunComparisonResponse{
		BaseRunID:       baseRun.ID.String(),
		CandidateRunID:  candidateRun.ID.String(),
		WorkflowID:      baseRun.WorkflowID.String(),
		StatusChanged:   baseRun.Status != candidateRun.Status,
		OutputChanged:   !jsonBytesEqual(baseRun.Output, candidateRun.Output),
		ChangedNodeKeys: []string{},
		Steps:           []WorkflowRunStepCompareResponse{},
	}
	for _, key := range orderedWorkflowStepKeys(baseSteps, candidateSteps) {
		baseStep, hasBase := baseByKey[key]
		candidateStep, hasCandidate := candidateByKey[key]
		step := WorkflowRunStepCompareResponse{NodeKey: key}
		if hasBase {
			step.BaseStatus = baseStep.Status
			if baseStep.RunID != nil {
				step.BaseRunID = baseStep.RunID.String()
			}
		}
		if hasCandidate {
			step.CandidateStatus = candidateStep.Status
			if candidateStep.RunID != nil {
				step.CandidateRunID = candidateStep.RunID.String()
			}
		}
		step.StatusChanged = !hasBase || !hasCandidate || baseStep.Status != candidateStep.Status
		step.RunChanged = !hasBase || !hasCandidate || workflowRunIDString(baseStep.RunID) != workflowRunIDString(candidateStep.RunID)
		step.OutputChanged = !hasBase || !hasCandidate || !jsonBytesEqual(baseStep.Output, candidateStep.Output)
		step.ErrorChanged = !hasBase || !hasCandidate || stringPtrValue(baseStep.ErrorMessage) != stringPtrValue(candidateStep.ErrorMessage)
		step.Changed = step.StatusChanged || step.RunChanged || step.OutputChanged || step.ErrorChanged
		if step.Changed {
			resp.ChangedNodeKeys = append(resp.ChangedNodeKeys, key)
		}
		resp.Steps = append(resp.Steps, step)
	}
	return resp
}

func orderedWorkflowStepKeys(baseSteps, candidateSteps []db.WorkflowRunStep) []string {
	seen := map[string]struct{}{}
	keys := []string{}
	add := func(steps []db.WorkflowRunStep) {
		for _, step := range steps {
			if _, ok := seen[step.NodeKey]; ok {
				continue
			}
			seen[step.NodeKey] = struct{}{}
			keys = append(keys, step.NodeKey)
		}
	}
	add(baseSteps)
	add(candidateSteps)
	return keys
}

func jsonBytesEqual(left, right []byte) bool {
	return reflect.DeepEqual(jsonComparableValue(left), jsonComparableValue(right))
}

func jsonComparableValue(raw []byte) interface{} {
	if len(raw) == 0 {
		return map[string]interface{}{}
	}
	var out interface{}
	if err := json.Unmarshal(raw, &out); err != nil {
		return string(raw)
	}
	return out
}

func workflowRunIDString(id *uuid.UUID) string {
	if id == nil {
		return ""
	}
	return id.String()
}

func stringPtrValue(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}
