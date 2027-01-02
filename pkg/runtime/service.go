package runtime

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/OpenLinker-ai/openlinker-core/pkg/mcpbinding"
	"github.com/OpenLinker-ai/openlinker-core/pkg/mcpclient"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog/log"

	"github.com/OpenLinker-ai/openlinker-core/pkg/agentpresence"
	"github.com/OpenLinker-ai/openlinker-core/pkg/browserpolicy"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/credential"
	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/endpointurl"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/interaction"
	"github.com/OpenLinker-ai/openlinker-core/pkg/skillpackage"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
)

// errMsgMaxLen 错误消息截断长度，避免巨大 body 灌进 DB / 响应。
const errMsgMaxLen = 500

const defaultRunEventsLimit int32 = 100
const maxRunEventsLimit int32 = 500
const maxAgentResponseEvents = 50
const maxAgentResponseBodyBytes = 4 << 20
const taskCallbackSecretByteLen = 32
const maxRunMessageContentLen = 10000

const (
	maxArtifactTitleLen    = 200
	maxArtifactSourceIDLen = 200
	maxArtifactMimeTypeLen = 200
	maxArtifactFileURILen  = 2000
	maxArtifactFileNameLen = 500
)

const nextActionSourceAgent = "agent"
const maxA2AContextIDLen = 200
const maxConversationHistoryRuns int32 = 50
const maxConversationHistoryMessages = 120
const runtimePrincipalScopePrefix = "ps1_"
const runtimePrincipalScopeKeyDomain = "openlinker/runtime-principal-scope/key/v1"
const runtimePrincipalScopeIDDomain = "openlinker/runtime-principal-scope/id/v1\x00"

const (
	connectionModeDirectHTTP = "direct_http"
	connectionModeMCPServer  = "mcp_server"
	connectionModeRuntime    = "runtime"

	runtimeTokenPrefixLen = credential.PrefixLen

	// agentTokenTouchInterval mirrors the throttle in TouchAgentRuntimeToken so
	// fresh tokens skip the write round trip on every Runtime request.
	agentTokenTouchInterval = 5 * time.Minute
	// agentTokenTouchTimeout bounds the best-effort write, which can wait on a
	// credential issuance or revocation holding the token row lock.
	agentTokenTouchTimeout = time.Second
)

var allowedAgentResponseEventTypes = map[string]struct{}{
	"run.message.delta":  {},
	"run.status.changed": {},
	"run.artifact.delta": {},
}

// TaskCallbackEnqueuer 触发 task callback，payload 来自 run_events。
type TaskCallbackEnqueuer interface {
	EnqueueRunEvent(ctx context.Context, event db.RunEvent) error
}

// Service invokes Agents and maintains the Runtime Run/Attempt state.
// Core-owned HTTP/MCP calls create and confirm a fenced Attempt before any
// network I/O. Progress is written through EventStore and terminal facts only
// through ResultFinalizer (or the database deadline reconciler after a crash).
type Service struct {
	interactions       *interaction.Service
	recovery           *workauthority.Fence
	attachments        RunAttachments
	queries            *db.Queries
	requirements       runRequirementQueries
	pool               *pgxpool.Pool
	cfg                *config.Config
	httpClient         *http.Client
	taskCallbackSvc    TaskCallbackEnqueuer
	eventStore         *EventStore
	resultFinalizer    *ResultFinalizer
	cancellation       *RuntimeCancellationCoordinator
	coreInstanceID     uuid.UUID
	coreExecutions     *coreAttemptRegistry
	effectWorker       *RunEffectWorker
	browserControl     *BrowserHumanControl
	browserObservation *BrowserObservation
	// Derived once from Config.EffectiveRuntimeMasterSecret. The root secret is
	// never copied into Run metadata or exposed to a Runtime worker.
	runtimePrincipalScopeKey []byte
}

// StartCoreAttemptCancellationCoordinator starts the single Core-scoped
// database fallback for local HTTP/MCP Attempts. Redis run.cancel signals
// remain the immediate path; this coordinator only closes missed-signal gaps.
func (s *Service) StartCoreAttemptCancellationCoordinator(ctx context.Context) {
	if s != nil && s.coreExecutions != nil {
		s.coreExecutions.startCancellationCoordinator(ctx)
	}
}

type runInvocation struct {
	runID            uuid.UUID
	userID           uuid.UUID
	agent            db.Agent
	req              *RunRequest
	taskCallback     *RunTaskCallbackResponse
	delegation       *Delegation
	runtimeAvailable bool
}

type createRunOptions struct {
	batchRole                 string
	beforeReplay              func(context.Context, uuid.UUID) error
	workSession               *workSessionCreation
	caller                    callerAuthority
	mcpGrant                  *mcpbinding.Reference
	exactMCPInput             bool
	delegation                *Delegation
	allowOfflineQueuedRuntime bool
	ownerOfflineWaitWindow    bool
	replayOfRunID             *uuid.UUID
	// singleAcceptedExecution snapshots max_attempts = 1. Runtime counts
	// only accepted Attempts against max_attempts (offers have their own
	// budget), so an unaccepted offer can still be redispatched while an
	// accepted Attempt that ends without a result is never re-executed.
	// Workflow children use it: node retries happen only in the workflow.
	singleAcceptedExecution bool
	// beforeCreate runs inside the same transaction, immediately before the
	// child Run is inserted. Runtime-scoped delegation uses it to revalidate
	// the accepted parent Attempt under durable locks; a successful return is
	// therefore authorization for this transaction only.
	beforeCreate func(context.Context, pgx.Tx) error
	// afterCreate records cross-domain creation evidence in the same transaction
	// as the Run. It is invoked only for the winning insert, never for replay.
	afterCreate func(context.Context, pgx.Tx, uuid.UUID) error
}

type preparedTaskCallbackSubscription struct {
	targetURL       string
	secret          string
	eventTypes      []string
	authScheme      *string
	authCredentials *string
	metadata        []byte
}

// Delegation describes an Agent-mediated child run executed within an active parent run.
type Delegation struct {
	ParentRunID   uuid.UUID
	CallerAgentID uuid.UUID
	Reason        string
}

// SetTaskCallbackEnqueuer 注入 task callback 触发器。
func (s *Service) SetTaskCallbackEnqueuer(w TaskCallbackEnqueuer) {
	s.taskCallbackSvc = w
}

// SetRunEffectHandlers wires the durable terminal-effect dispatchers. It does
// not start the worker; coreapi starts one worker under the process root
// context after every handler has been constructed.
func (s *Service) SetRunEffectHandlers(
	webhook WebhookRunEffectHandler,
	delivery DeliveryRunEffectHandler,
) {
	if s == nil {
		return
	}
	if s.effectWorker == nil {
		s.effectWorker = NewRunEffectWorker(s.queries, webhook, delivery)
		return
	}
	s.effectWorker.SetHandlers(webhook, delivery)
}

// runtimeEndpointMaxIdleConnsPerHost raises net/http's default of two idle
// connections per host, so concurrent direct_http and mcp_server calls to one
// Agent endpoint reuse validated connections instead of redialing. Pure
// connection-pool tuning: redirects, headers, timeouts and dial checks are
// unchanged.
const runtimeEndpointMaxIdleConnsPerHost = 32

func newRuntimeEndpointHTTPClient(timeout time.Duration, allowLocalHTTP bool) *http.Client {
	client := endpointurl.NewHTTPClient(timeout, allowLocalHTTP)
	if transport, ok := client.Transport.(*http.Transport); ok {
		transport.MaxIdleConnsPerHost = runtimeEndpointMaxIdleConnsPerHost
	}
	return client
}

// NewService 构造 Service。HTTP client timeout 取自 cfg.RunTimeoutSeconds（默认 60s）。
func NewService(pool *pgxpool.Pool, cfg *config.Config) *Service {
	timeout := time.Duration(cfg.RunTimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	queries := db.New(pool)
	svc := &Service{
		recovery:                 workauthority.NewFence(pool),
		queries:                  queries,
		requirements:             queries,
		pool:                     pool,
		cfg:                      cfg,
		eventStore:               NewEventStore(pool),
		httpClient:               newRuntimeEndpointHTTPClient(timeout, cfg.AllowLocalHTTPEndpoints),
		runtimePrincipalScopeKey: deriveRuntimePrincipalScopeKey(cfg),
		browserControl:           NewBrowserHumanControl(pool),
		browserObservation: NewBrowserObservation(
			pool, nil, uuid.Nil, cfg.BrowserObservationQuota,
		),
	}
	svc.resultFinalizer = NewResultFinalizer(pool, nil, nil)
	svc.cancellation = NewRuntimeCancellationCoordinator(pool)
	svc.coreExecutions = newCoreAttemptRegistry(queries, defaultCoreCancellationPollInterval)
	svc.effectWorker = NewRunEffectWorker(queries, nil, nil)
	return svc
}

func (s *Service) SetRecoveryFence(fence *workauthority.Fence) {
	s.recovery = fence
}

// ConfigureCoreRuntime binds Core-owned Attempts to the process identity used
// by cluster membership. It must be called during startup before serving Runs.
func (s *Service) ConfigureCoreRuntime(coreInstanceID uuid.UUID) {
	if s == nil || coreInstanceID == uuid.Nil {
		return
	}
	s.coreInstanceID = coreInstanceID
	// The observation is created before the process identity is known, so it is
	// handed over here. Without this it keeps the zero instance and fails every
	// start closed, which is safe but makes the whole surface unusable.
	s.browserObservation.BindInstance(coreInstanceID)
}

func (s *Service) BrowserObservation() *BrowserObservation {
	if s == nil {
		return nil
	}
	return s.browserObservation
}

func (s *Service) BrowserHumanControl() *BrowserHumanControl {
	if s == nil {
		return nil
	}
	return s.browserControl
}

// FinalizeRuntimeResult is the transport-neutral Runtime Result entrypoint.
// Task 6 adapters authenticate and decode envelopes before calling it.
func (s *Service) FinalizeRuntimeResult(
	ctx context.Context,
	principal RuntimeResultPrincipal,
	req RuntimeResultRequest,
) (RuntimeResultAck, error) {
	if s == nil || s.resultFinalizer == nil {
		return RuntimeResultAck{}, errNilResultFinalizer
	}
	return s.resultFinalizer.Finalize(ctx, principal, req)
}

// AppendRuntimeEvent persists one Runtime execution Event and emits
// projections only for the transaction winner. A replay receives its original
// ACK without duplicating callbacks, messages, or artifacts.
func (s *Service) AppendRuntimeEvent(
	ctx context.Context,
	principal RuntimeEventPrincipal,
	identity RuntimeAttemptIdentity,
	req RuntimeEventRequest,
) (RuntimeEventAck, error) {
	if s == nil || s.eventStore == nil {
		return RuntimeEventAck{}, httpx.Internal("运行事件存储未初始化")
	}
	ack, err := s.eventStore.Append(ctx, principal, identity, req)
	if err != nil {
		return RuntimeEventAck{}, err
	}
	if req.EventType == "run.browser.lifecycle" && s.browserObservation != nil {
		// Projected separately from takeover: observation needs the identity of a
		// running Attempt, which the pause projection never records.
		//
		// Deliberately not gated on Inserted: a projection that failed after the
		// event was appended is only ever retried as a replay, and skipping
		// replays would drop it for good. ProjectFromEvent carries its own
		// replay fences instead. The error is returned rather than dropped:
		// acking while the projection failed would leave observation quietly
		// unusable with nothing to show for it.
		if projectionErr := s.browserObservation.ProjectFromEvent(
			ctx,
			identity,
			req.Payload,
			ack.ClientEventSeq,
		); projectionErr != nil {
			return RuntimeEventAck{}, httpx.Internal("浏览器观察身份投影失败")
		}
	}
	if req.EventType == "run.browser.lifecycle" && s.browserControl != nil {
		if projectionErr := s.browserControl.PauseFromEvent(
			ctx,
			identity,
			req.Payload,
		); projectionErr != nil {
			return RuntimeEventAck{}, projectionErr
		}
	}
	if !ack.Inserted {
		return ack, nil
	}

	payloadJSON, canonicalErr := CanonicalizeRFC8785(req.Payload)
	if canonicalErr != nil {
		// EventStore already validated and committed these exact semantics. Never
		// turn a post-commit projection failure into a false append failure.
		log.Error().Err(canonicalErr).Str("run_id", identity.RunID.String()).
			Str("event_id", ack.EventID.String()).Msg("runtime.AppendRuntimeEvent: canonical projection payload")
		return ack, nil
	}
	clientEventID := ack.ClientEventID
	clientEventSeq := ack.ClientEventSeq
	attemptID := identity.AttemptID
	fencingToken := identity.FencingToken
	event := db.RunEvent{
		ID:                 ack.EventID,
		RunID:              identity.RunID,
		Sequence:           ack.Sequence,
		EventType:          req.EventType,
		Payload:            payloadJSON,
		CreatedAt:          ack.CreatedAt,
		ClientEventID:      &clientEventID,
		ClientEventSeq:     &clientEventSeq,
		AttemptID:          &attemptID,
		FencingToken:       &fencingToken,
		PayloadFingerprint: nil,
	}
	s.triggerTaskCallbackEvent(&event)
	if req.EventType == "run.message.delta" {
		s.recordRunMessageBestEffort(
			ctx,
			identity.RunID,
			&ack.Sequence,
			"agent",
			messageContentFromMap(req.Payload),
			req.Payload,
		)
	}
	if req.EventType == "run.artifact.delta" {
		s.recordArtifactDeltaBestEffort(ctx, identity, &ack.Sequence, req.Payload)
	}
	return ack, nil
}

func (s *Service) agentA2AContext(runID uuid.UUID, delegation *Delegation) *AgentA2AContext {
	ctx := &AgentA2AContext{
		CurrentRunID: runID.String(),
	}
	if delegation != nil {
		ctx.ParentRunID = delegation.ParentRunID.String()
		ctx.CallerAgentID = delegation.CallerAgentID.String()
	}
	return ctx
}

func (s *Service) agentA2AContextForRequest(runID uuid.UUID, delegation *Delegation, req *RunRequest) *AgentA2AContext {
	base := s.agentA2AContext(runID, delegation)
	if req == nil {
		return base
	}
	base.Protocol = req.CreationProtocol
	base.Method = req.CreationMethod
	reqCtx := req.A2AContext
	if reqCtx == nil {
		return base
	}
	base.MessageID = reqCtx.MessageID
	base.ProtocolContextID = reqCtx.ProtocolContextID
	base.ProtocolTaskID = reqCtx.ProtocolTaskID
	if base.ProtocolTaskID == "" {
		base.ProtocolTaskID = runID.String()
	}
	base.RootContextID = reqCtx.RootContextID
	base.ParentContextID = reqCtx.ParentContextID
	base.ParentTaskID = reqCtx.ParentTaskID
	base.TraceID = reqCtx.TraceID
	base.ReferenceTaskIDs = append([]string(nil), reqCtx.ReferenceTaskIDs...)
	base.AcceptedOutputModes = append([]string(nil), reqCtx.AcceptedOutputModes...)
	base.Extensions = append([]string(nil), reqCtx.Extensions...)
	return base
}

func (s *Service) agentA2AContextForRun(ctx context.Context, runID uuid.UUID) *AgentA2AContext {
	base := s.agentA2AContext(runID, nil)
	delegation, err := s.queries.GetRunDelegationByChild(ctx, runID)
	if err == nil {
		base.ParentRunID = delegation.ParentRunID.String()
		base.CallerAgentID = delegation.CallerAgentID.String()
	}
	if err != nil && !errors.Is(err, pgx.ErrNoRows) && !isContextErr(err) {
		log.Warn().Err(err).Str("run_id", runID.String()).Msg("runtime.agentA2AContextForRun")
	}
	mapping, err := s.queries.GetA2AContextMappingByRun(ctx, runID)
	if err == nil {
		applyA2AContextMappingToAgentContext(base, mapping)
		return base
	}
	if err != nil && !errors.Is(err, pgx.ErrNoRows) && !isContextErr(err) {
		log.Warn().Err(err).Str("run_id", runID.String()).Msg("runtime.agentA2AContextForRun.mapping")
	}
	return base
}

func (s *Service) conversationContextForRun(ctx context.Context, runID uuid.UUID) *ConversationContext {
	if s == nil || s.queries == nil || s.pool == nil || runID == uuid.Nil {
		return nil
	}
	mapping, err := s.queries.GetA2AContextMappingByRun(ctx, runID)
	if err == nil {
		return s.conversationContextFromMapping(ctx, mapping)
	}
	if err != nil && !errors.Is(err, pgx.ErrNoRows) && !isContextErr(err) {
		log.Warn().Err(err).Str("run_id", runID.String()).Msg("runtime.conversationContextForRun")
	}
	return nil
}

func (s *Service) conversationContextFromMapping(ctx context.Context, mapping db.A2AContextMapping) *ConversationContext {
	return conversationContextFromMapping(ctx, s.queries, mapping)
}

func conversationContextFromMapping(ctx context.Context, queries *db.Queries, mapping db.A2AContextMapping) *ConversationContext {
	sessionKey := conversationSessionKey(mapping)
	conversation := &ConversationContext{
		ID:                  sessionKey,
		SessionKey:          sessionKey,
		ProtocolContextID:   mapping.ProtocolContextID,
		RootContextID:       mapping.RootContextID,
		CurrentRunID:        mapping.RunID.String(),
		CurrentProtocolTask: mapping.ProtocolTaskID,
		Source:              "core",
	}
	if queries == nil || sessionKey == "" {
		return conversation
	}
	historyMappings, err := queries.ListA2AContextMappingsBeforeRunByRoot(ctx, db.ListA2AContextMappingsBeforeRunByRootParams{
		UserID:        mapping.UserID,
		RootContextID: mapping.RootContextID,
		CreatedAt:     mapping.CreatedAt,
		RunID:         mapping.RunID,
		Limit:         maxConversationHistoryRuns,
	})
	if err != nil {
		log.Warn().Err(err).Str("run_id", mapping.RunID.String()).Msg("runtime.conversationContextFromMapping.list")
		conversation.Truncated = true
		return conversation
	}
	return populateConversationHistory(ctx, queries, mapping.RunID, conversation, historyMappings)
}

func conversationContextBeforeMapping(ctx context.Context, queries *db.Queries, mapping db.A2AContextMapping) *ConversationContext {
	sessionKey := conversationSessionKey(mapping)
	conversation := &ConversationContext{
		ID:                  sessionKey,
		SessionKey:          sessionKey,
		ProtocolContextID:   mapping.ProtocolContextID,
		RootContextID:       mapping.RootContextID,
		CurrentRunID:        mapping.RunID.String(),
		CurrentProtocolTask: mapping.ProtocolTaskID,
		Source:              "core",
	}
	if queries == nil || sessionKey == "" {
		return conversation
	}
	historyMappings, err := queries.ListRecentA2AContextMappingsByRoot(ctx, db.ListRecentA2AContextMappingsByRootParams{
		UserID:        mapping.UserID,
		RootContextID: mapping.RootContextID,
		Limit:         maxConversationHistoryRuns,
	})
	if err != nil {
		log.Warn().Err(err).Str("run_id", mapping.RunID.String()).Msg("runtime.conversationContextBeforeMapping.list")
		conversation.Truncated = true
		return conversation
	}
	return populateConversationHistory(ctx, queries, mapping.RunID, conversation, historyMappings)
}

func populateConversationHistory(
	ctx context.Context,
	queries *db.Queries,
	runID uuid.UUID,
	conversation *ConversationContext,
	historyMappings []db.A2AContextMapping,
) *ConversationContext {
	if int32(len(historyMappings)) >= maxConversationHistoryRuns {
		conversation.Truncated = true
	}
	historyRunIDs := make([]uuid.UUID, 0, len(historyMappings))
	for _, historyMapping := range historyMappings {
		historyRunIDs = append(historyRunIDs, historyMapping.RunID)
	}
	if len(historyRunIDs) == 0 {
		return conversation
	}
	messages, err := queries.ListRunMessagesByRuns(ctx, historyRunIDs)
	if err != nil {
		log.Warn().Err(err).Str("run_id", runID.String()).Msg("runtime.populateConversationHistory.messages")
		conversation.Truncated = true
		return conversation
	}
	messagesByRunID := make(map[uuid.UUID][]db.RunMessage, len(historyRunIDs))
	for _, message := range messages {
		messagesByRunID[message.RunID] = append(messagesByRunID[message.RunID], message)
	}
	for _, historyMapping := range historyMappings {
		messages := messagesByRunID[historyMapping.RunID]
		for _, message := range messages {
			if len(conversation.HistoryBeforeCurrent) >= maxConversationHistoryMessages {
				conversation.Truncated = true
				return conversation
			}
			conversation.HistoryBeforeCurrent = append(conversation.HistoryBeforeCurrent, conversationMessageFromRunMessage(message))
		}
	}
	return conversation
}

func runA2AContextMappingParams(
	runID, userID, agentID uuid.UUID,
	ctx *RunA2AContextRequest,
) db.UpsertA2AContextMappingParams {
	return db.UpsertA2AContextMappingParams{
		RunID:             runID,
		UserID:            userID,
		AgentID:           agentID,
		ProtocolContextID: ctx.ProtocolContextID,
		ProtocolTaskID:    ctx.ProtocolTaskID,
		RootContextID:     ctx.RootContextID,
		ParentContextID:   ctx.ParentContextID,
		ParentTaskID:      ctx.ParentTaskID,
		ParentRunID:       parseOptionalUUID(ctx.ParentRunID),
		CallerAgentID:     parseOptionalUUID(ctx.CallerAgentID),
		TargetAgentID:     parseOptionalUUID(ctx.TargetAgentID),
		TraceID:           ctx.TraceID,
		ReferenceTaskIDs:  ctx.ReferenceTaskIDs,
		Source:            ctx.Source,
	}
}

func pendingA2AContextMapping(params db.UpsertA2AContextMappingParams) db.A2AContextMapping {
	return db.A2AContextMapping{
		RunID:             params.RunID,
		UserID:            params.UserID,
		AgentID:           params.AgentID,
		ProtocolContextID: params.ProtocolContextID,
		ProtocolTaskID:    params.ProtocolTaskID,
		RootContextID:     params.RootContextID,
		ParentContextID:   params.ParentContextID,
		ParentTaskID:      params.ParentTaskID,
		ParentRunID:       params.ParentRunID,
		CallerAgentID:     params.CallerAgentID,
		TargetAgentID:     params.TargetAgentID,
		TraceID:           params.TraceID,
		ReferenceTaskIDs:  append([]string(nil), params.ReferenceTaskIDs...),
		Source:            params.Source,
	}
}

func conversationSessionKey(mapping db.A2AContextMapping) string {
	if strings.TrimSpace(mapping.RootContextID) != "" {
		return strings.TrimSpace(mapping.RootContextID)
	}
	if strings.TrimSpace(mapping.ProtocolContextID) != "" {
		return strings.TrimSpace(mapping.ProtocolContextID)
	}
	return mapping.RunID.String()
}

func conversationMessageFromRunMessage(message db.RunMessage) ConversationMessage {
	payload := map[string]interface{}{}
	if len(message.Payload) > 0 {
		if err := json.Unmarshal(message.Payload, &payload); err != nil {
			payload = map[string]interface{}{"raw": string(message.Payload)}
		}
	}
	return ConversationMessage{
		RunID:         message.RunID.String(),
		EventSequence: message.EventSequence,
		Role:          message.Role,
		Content:       message.Content,
		Payload:       payload,
		CreatedAt:     message.CreatedAt.UTC().Format(time.RFC3339Nano),
	}
}

const playgroundLineageInvalidMessage = "Playground 上一轮任务关系无效"

func isPlaygroundMultiTurnMetadata(metadata map[string]interface{}) bool {
	if metadata == nil {
		return false
	}
	source, _ := metadata["source"].(string)
	client, _ := metadata["client"].(string)
	return strings.TrimSpace(source) == "playground" && strings.TrimSpace(client) == "multi_turn_runner"
}

func validatePlaygroundLineageShape(metadata map[string]interface{}, a2a *RunA2AContextRequest) error {
	if !isPlaygroundMultiTurnMetadata(metadata) {
		return nil
	}
	if a2a == nil || strings.TrimSpace(a2a.ProtocolContextID) == "" ||
		strings.TrimSpace(a2a.RootContextID) == "" ||
		strings.TrimSpace(a2a.ProtocolContextID) != strings.TrimSpace(a2a.RootContextID) ||
		strings.TrimSpace(a2a.ProtocolTaskID) == "" || a2a.Source != "a2a_protocol" {
		return httpx.BadRequest(playgroundLineageInvalidMessage)
	}
	parentRunID := strings.TrimSpace(a2a.ParentRunID)
	parentTaskID := strings.TrimSpace(a2a.ParentTaskID)
	if parentRunID == "" && parentTaskID == "" && len(a2a.ReferenceTaskIDs) == 0 {
		return nil
	}
	if parentRunID == "" || parentTaskID == "" ||
		len(a2a.ReferenceTaskIDs) != 1 || a2a.ReferenceTaskIDs[0] != parentTaskID {
		return httpx.BadRequest(playgroundLineageInvalidMessage)
	}
	return nil
}

func validatePlaygroundLineage(
	ctx context.Context,
	queries *db.Queries,
	metadata map[string]interface{},
	a2a *RunA2AContextRequest,
	runID, userID, agentID uuid.UUID,
) error {
	if err := validatePlaygroundLineageShape(metadata, a2a); err != nil {
		return err
	}
	if !isPlaygroundMultiTurnMetadata(metadata) || strings.TrimSpace(a2a.ParentRunID) == "" {
		return nil
	}
	parentRunID, err := uuid.Parse(strings.TrimSpace(a2a.ParentRunID))
	if err != nil || parentRunID == runID {
		return httpx.BadRequest(playgroundLineageInvalidMessage)
	}
	parent, err := queries.GetA2AContextMappingByRun(ctx, parentRunID)
	if errors.Is(err, pgx.ErrNoRows) {
		return httpx.BadRequest(playgroundLineageInvalidMessage)
	}
	if err != nil {
		return err
	}
	if parent.UserID != userID || parent.AgentID != agentID ||
		strings.TrimSpace(parent.RootContextID) != strings.TrimSpace(a2a.RootContextID) ||
		strings.TrimSpace(parent.ProtocolTaskID) != strings.TrimSpace(a2a.ParentTaskID) {
		return httpx.BadRequest(playgroundLineageInvalidMessage)
	}
	return nil
}

func agentA2AContextMap(ctx *AgentA2AContext) map[string]interface{} {
	if ctx == nil {
		return nil
	}
	value := map[string]interface{}{
		"current_run_id": ctx.CurrentRunID,
	}
	if ctx.MessageID != "" {
		value["message_id"] = ctx.MessageID
	}
	if ctx.Protocol != "" {
		value["protocol"] = ctx.Protocol
	}
	if ctx.Method != "" {
		value["method"] = ctx.Method
	}
	if ctx.ParentRunID != "" {
		value["parent_run_id"] = ctx.ParentRunID
	}
	if ctx.CallerAgentID != "" {
		value["caller_agent_id"] = ctx.CallerAgentID
	}
	if ctx.ProtocolContextID != "" {
		value["protocol_context_id"] = ctx.ProtocolContextID
		value["context_id"] = ctx.ProtocolContextID
	}
	if ctx.ProtocolTaskID != "" {
		value["protocol_task_id"] = ctx.ProtocolTaskID
		value["task_id"] = ctx.ProtocolTaskID
	}
	if ctx.RootContextID != "" {
		value["root_context_id"] = ctx.RootContextID
	}
	if ctx.ParentContextID != "" {
		value["parent_context_id"] = ctx.ParentContextID
	}
	if ctx.ParentTaskID != "" {
		value["parent_task_id"] = ctx.ParentTaskID
	}
	if ctx.TraceID != "" {
		value["trace_id"] = ctx.TraceID
	}
	if len(ctx.ReferenceTaskIDs) > 0 {
		value["reference_task_ids"] = ctx.ReferenceTaskIDs
	}
	if len(ctx.AcceptedOutputModes) > 0 {
		value["accepted_output_modes"] = ctx.AcceptedOutputModes
	}
	if len(ctx.Extensions) > 0 {
		value["extensions"] = ctx.Extensions
	}
	return value
}

func normalizeRunA2AContextRequest(raw *RunA2AContextRequest, delegation *Delegation, targetAgentID uuid.UUID) (*RunA2AContextRequest, error) {
	if raw == nil {
		return nil, nil
	}
	ctx := &RunA2AContextRequest{
		MessageID:           trimA2AContextField(raw.MessageID),
		ProtocolContextID:   trimA2AContextField(raw.ProtocolContextID),
		ProtocolTaskID:      trimA2AContextField(raw.ProtocolTaskID),
		RootContextID:       trimA2AContextField(raw.RootContextID),
		ParentContextID:     trimA2AContextField(raw.ParentContextID),
		ParentTaskID:        trimA2AContextField(raw.ParentTaskID),
		ParentRunID:         strings.TrimSpace(raw.ParentRunID),
		CallerAgentID:       strings.TrimSpace(raw.CallerAgentID),
		TargetAgentID:       strings.TrimSpace(raw.TargetAgentID),
		TraceID:             trimA2AContextField(raw.TraceID),
		ReferenceTaskIDs:    normalizeA2AReferenceTaskIDs(raw.ReferenceTaskIDs),
		Source:              strings.TrimSpace(raw.Source),
		AcceptedOutputModes: normalizeA2AStringSet(raw.AcceptedOutputModes),
		Extensions:          normalizeA2AStringSet(raw.Extensions),
		Visibility:          strings.TrimSpace(raw.Visibility),
	}
	options, err := normalizeIJSONObject(raw.Options, false)
	if err != nil {
		return nil, idempotencyHTTPError(err)
	}
	ctx.Options = options
	if ctx.ProtocolContextID == "" && ctx.RootContextID != "" {
		ctx.ProtocolContextID = ctx.RootContextID
	}
	if ctx.RootContextID == "" && ctx.ProtocolContextID != "" {
		ctx.RootContextID = ctx.ProtocolContextID
	}
	if ctx.Source == "" {
		if delegation != nil {
			ctx.Source = "agent_delegation"
		} else {
			ctx.Source = "a2a_protocol"
		}
	}
	if ctx.Source != "a2a_protocol" && ctx.Source != "agent_delegation" {
		return nil, httpx.BadRequest("a2a_context.source 取值非法")
	}
	if delegation != nil {
		if ctx.ParentRunID == "" {
			ctx.ParentRunID = delegation.ParentRunID.String()
		}
		if ctx.CallerAgentID == "" {
			ctx.CallerAgentID = delegation.CallerAgentID.String()
		}
	}
	if targetAgentID != uuid.Nil && ctx.TargetAgentID == "" {
		ctx.TargetAgentID = targetAgentID.String()
	}
	for _, rawID := range []struct {
		label string
		value string
	}{
		{label: "parent_run_id", value: ctx.ParentRunID},
		{label: "caller_agent_id", value: ctx.CallerAgentID},
		{label: "target_agent_id", value: ctx.TargetAgentID},
	} {
		if rawID.value == "" {
			continue
		}
		if _, err := uuid.Parse(rawID.value); err != nil {
			return nil, httpx.BadRequest("a2a_context." + rawID.label + " 不是合法 UUID")
		}
	}
	return ctx, nil
}

func trimA2AContextField(raw string) string {
	value := strings.TrimSpace(raw)
	runes := []rune(value)
	if len(runes) > maxA2AContextIDLen {
		return string(runes[:maxA2AContextIDLen])
	}
	return value
}

func normalizeA2AReferenceTaskIDs(raw []string) []string {
	seen := map[string]struct{}{}
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		item = trimA2AContextField(item)
		if item == "" {
			continue
		}
		if _, ok := seen[item]; ok {
			continue
		}
		seen[item] = struct{}{}
		out = append(out, item)
	}
	sort.Strings(out)
	return out
}

func normalizeA2AStringSet(raw []string) []string {
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		if _, ok := seen[item]; ok {
			continue
		}
		seen[item] = struct{}{}
		out = append(out, item)
	}
	sort.Strings(out)
	return out
}

func materializeRunA2AContext(raw *RunA2AContextRequest, runID uuid.UUID) *RunA2AContextRequest {
	if raw == nil {
		return nil
	}
	ctx := *raw
	ctx.ReferenceTaskIDs = append([]string{}, raw.ReferenceTaskIDs...)
	ctx.AcceptedOutputModes = append([]string{}, raw.AcceptedOutputModes...)
	ctx.Extensions = append([]string{}, raw.Extensions...)
	ctx.Options = copyRunInput(raw.Options)
	if ctx.ProtocolContextID == "" {
		ctx.ProtocolContextID = "ctx-" + runID.String()
	}
	if ctx.RootContextID == "" {
		ctx.RootContextID = ctx.ProtocolContextID
	}
	if ctx.ProtocolTaskID == "" {
		ctx.ProtocolTaskID = runID.String()
	}
	return &ctx
}

func parseOptionalUUID(raw string) *uuid.UUID {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	parsed, err := uuid.Parse(raw)
	if err != nil {
		return nil
	}
	return &parsed
}

func copyRunInput(input map[string]interface{}) map[string]interface{} {
	out := make(map[string]interface{}, len(input)+6)
	for k, v := range input {
		out[k] = v
	}
	return out
}

func trustedRunMetadata(input map[string]interface{}) map[string]interface{} {
	out := copyRunInput(input)
	// These fields affect execution identity and session reuse. Only Core may
	// populate them after persisting the matching A2A context mapping.
	delete(out, "a2a")
	delete(out, "conversation")
	delete(out, "_openlinker_runtime_authority")
	delete(out, interaction.MetadataKey)
	delete(out, skillpackage.MetadataKey)
	delete(out, mcpbinding.MetadataKey)
	delete(out, mcpbinding.CallMetadataKey)
	return out
}

// Metadata keys that must never reach an endpoint the platform does not
// control: another party's platform identity, the caller's order/request
// bookkeeping, internal service topology, and Core's private execution
// authority.
//
// This is the second line of defence. Cloud and Core no longer put these into
// execution metadata at the source, but replayed legacy executions restore
// metadata verbatim from stored records, so the outbound projection is what
// actually guarantees they never leave the platform.
var thirdPartyDeniedMetadataKeys = map[string]struct{}{
	interaction.MetadataKey:         {},
	mcpbinding.MetadataKey:          {},
	mcpbinding.CallMetadataKey:      {},
	skillpackage.MetadataKey:        {},
	"_openlinker_runtime_authority": {},
	"actor_user_id":                 {},
	"buyer_user_id":                 {},
	"caller_service_id":             {},
	"external_order_id":             {},
	"external_request_id":           {},
	"principal_scope_id":            {},
	"seller_user_id":                {},
	"target_owner_user_id":          {},
	"trace_id":                      {},
	"user_id":                       {},
	"x-openlinker-user-id":          {},
}

// thirdPartyAgentMetadata projects run metadata for delivery to an endpoint the
// platform does not control (direct_http and mcp_server). Caller-supplied
// metadata is forwarded untouched so custom keys keep working; platform
// identity is replaced by principal_scope_id, an HMAC over (user, agent) that
// cannot be reversed into a platform user id.
//
// Only top-level keys are removed: everything Cloud and Core inject lives at
// the top level, while nested values belong to the caller and must survive
// unmodified. The runtime connection mode does not go through here — it keeps
// the full private authority, since Runtime Worker is not a third party.
func (s *Service) thirdPartyAgentMetadata(
	metadata map[string]interface{}, userID, agentID uuid.UUID,
) (map[string]interface{}, error) {
	scopeID, err := runtimePrincipalScopeID(s.runtimePrincipalScopeKey, userID, agentID)
	if err != nil {
		return nil, fmt.Errorf("derive third-party Agent principal scope: %w", err)
	}
	out := make(map[string]interface{}, len(metadata)+1)
	for key, value := range metadata {
		normalizedKey := strings.ToLower(strings.TrimSpace(key))
		if _, denied := thirdPartyDeniedMetadataKeys[normalizedKey]; denied {
			continue
		}
		out[key] = value
	}
	out["principal_scope_id"] = scopeID
	return out, nil
}

func deriveRuntimePrincipalScopeKey(cfg *config.Config) []byte {
	rootSecret := cfg.EffectiveRuntimeMasterSecret()
	if rootSecret == "" {
		return nil
	}
	mac := hmac.New(sha256.New, []byte(rootSecret))
	_, _ = mac.Write([]byte(runtimePrincipalScopeKeyDomain))
	return mac.Sum(nil)
}

func runtimePrincipalScopeID(key []byte, userID, agentID uuid.UUID) (string, error) {
	if len(key) == 0 {
		return "", errors.New("runtime principal scope key is unavailable")
	}
	if userID == uuid.Nil || agentID == uuid.Nil {
		return "", errors.New("runtime principal scope identity is incomplete")
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(runtimePrincipalScopeIDDomain))
	_, _ = mac.Write(userID[:])
	_, _ = mac.Write(agentID[:])
	return runtimePrincipalScopePrefix + base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}

func (s *Service) attachRuntimeAuthority(
	metadata map[string]interface{},
	userID, agentID uuid.UUID,
	executionProfile string,
	profile runtimeAgentExecutionProfile,
) error {
	if metadata == nil {
		return errors.New("runtime authority metadata is unavailable")
	}
	if executionProfile != "" &&
		executionProfile != runtimeExecutionProfileStandard &&
		executionProfile != runtimeExecutionProfileBrowser {
		return errors.New("runtime execution profile is invalid")
	}
	principalScopeID, err := runtimePrincipalScopeID(s.runtimePrincipalScopeKey, userID, agentID)
	if err != nil {
		return err
	}
	authority := map[string]interface{}{
		"principal_scope_id": principalScopeID,
		"source":             "core",
	}
	if executionProfile != "" {
		authority["execution_profile"] = executionProfile
	}
	if executionProfile == runtimeExecutionProfileBrowser {
		if !profile.Browser || profile.InteractionPolicyGeneration < 1 {
			return errors.New("runtime Browser interaction policy is invalid")
		}
		digest, policyErr := browserpolicy.ValidateCanonical(
			profile.InteractionPolicy,
			profile.BrowserMutationOrigins,
		)
		if policyErr != nil || digest != profile.BrowserMutationOriginsSHA256 {
			return errors.New("runtime Browser mutation origins are invalid")
		}
		authority["browser_interaction_policy"] = profile.InteractionPolicy
		authority["browser_interaction_policy_generation"] = profile.InteractionPolicyGeneration
		authority["browser_mutation_origins"] = append([]string{}, profile.BrowserMutationOrigins...)
		authority["browser_mutation_origins_sha256"] = digest
	}
	metadata["_openlinker_runtime_authority"] = authority
	return nil
}

func attachRunA2AContextToInput(
	input map[string]interface{},
	ctx *RunA2AContextRequest,
	inputSchema map[string]interface{},
) {
	if input == nil || ctx == nil {
		return
	}
	if ctx.ProtocolContextID != "" && inputSchemaAllowsServerField(inputSchema, "a2a_context_id") {
		input["a2a_context_id"] = ctx.ProtocolContextID
	}
	if ctx.ProtocolTaskID != "" && inputSchemaAllowsServerField(inputSchema, "a2a_task_id") {
		input["a2a_task_id"] = ctx.ProtocolTaskID
	}
	if ctx.RootContextID != "" && inputSchemaAllowsServerField(inputSchema, "a2a_root_context_id") {
		input["a2a_root_context_id"] = ctx.RootContextID
	}
	if ctx.ParentContextID != "" && inputSchemaAllowsServerField(inputSchema, "a2a_parent_context_id") {
		input["a2a_parent_context_id"] = ctx.ParentContextID
	}
	if ctx.ParentTaskID != "" && inputSchemaAllowsServerField(inputSchema, "a2a_parent_task_id") {
		input["a2a_parent_task_id"] = ctx.ParentTaskID
	}
	if len(ctx.ReferenceTaskIDs) > 0 && inputSchemaAllowsServerField(inputSchema, "a2a_reference_task_ids") {
		input["a2a_reference_task_ids"] = ctx.ReferenceTaskIDs
	}
}

func runA2AContextResponseFromRequest(ctx *RunA2AContextRequest) *RunA2AContextResponse {
	if ctx == nil {
		return nil
	}
	return &RunA2AContextResponse{
		ProtocolContextID: ctx.ProtocolContextID,
		ProtocolTaskID:    ctx.ProtocolTaskID,
		RootContextID:     ctx.RootContextID,
		ParentContextID:   ctx.ParentContextID,
		ParentTaskID:      ctx.ParentTaskID,
		ParentRunID:       ctx.ParentRunID,
		CallerAgentID:     ctx.CallerAgentID,
		TargetAgentID:     ctx.TargetAgentID,
		TraceID:           ctx.TraceID,
		ReferenceTaskIDs:  append([]string(nil), ctx.ReferenceTaskIDs...),
		Source:            ctx.Source,
	}
}

func runA2AContextResponseFromMapping(mapping db.A2AContextMapping) *RunA2AContextResponse {
	resp := &RunA2AContextResponse{
		ProtocolContextID: mapping.ProtocolContextID,
		ProtocolTaskID:    mapping.ProtocolTaskID,
		RootContextID:     mapping.RootContextID,
		ParentContextID:   mapping.ParentContextID,
		ParentTaskID:      mapping.ParentTaskID,
		TraceID:           mapping.TraceID,
		ReferenceTaskIDs:  append([]string(nil), mapping.ReferenceTaskIDs...),
		Source:            mapping.Source,
	}
	if mapping.ParentRunID != nil {
		resp.ParentRunID = mapping.ParentRunID.String()
	}
	if mapping.CallerAgentID != nil {
		resp.CallerAgentID = mapping.CallerAgentID.String()
	}
	if mapping.TargetAgentID != nil {
		resp.TargetAgentID = mapping.TargetAgentID.String()
	}
	return resp
}

func applyA2AContextMappingToAgentContext(ctx *AgentA2AContext, mapping db.A2AContextMapping) {
	if ctx == nil {
		return
	}
	ctx.ProtocolContextID = mapping.ProtocolContextID
	ctx.ProtocolTaskID = mapping.ProtocolTaskID
	ctx.RootContextID = mapping.RootContextID
	ctx.ParentContextID = mapping.ParentContextID
	ctx.ParentTaskID = mapping.ParentTaskID
	ctx.TraceID = mapping.TraceID
	ctx.ReferenceTaskIDs = append([]string(nil), mapping.ReferenceTaskIDs...)
	if mapping.ParentRunID != nil && ctx.ParentRunID == "" {
		ctx.ParentRunID = mapping.ParentRunID.String()
	}
	if mapping.CallerAgentID != nil && ctx.CallerAgentID == "" {
		ctx.CallerAgentID = mapping.CallerAgentID.String()
	}
}

// Run 调用 Agent。
//
// 流程见 Service 注释。Core 不执行商业结算；财务字段仅保留为外部兼容记录。
//
// source 标记调用来源：'web' / 'mcp' / 'api'，写入 runs.source 以便 /usage 分类显示。
// 传空字符串时默认 'web'，便于旧调用方零修改。
func (s *Service) Run(ctx context.Context, userID uuid.UUID, req *RunRequest, source string) (*RunResponse, error) {
	resp, err := s.RunUnprojected(ctx, userID, req, source)
	if err != nil {
		return nil, err
	}
	return s.ProjectRunForViewer(ctx, userID, resp)
}

// RunUnprojected 返回未按查看者过滤的结果，只给要把输出继续传递的内部调用方（如工作流节点）。
func (s *Service) RunUnprojected(ctx context.Context, userID uuid.UUID, req *RunRequest, source string) (*RunResponse, error) {
	invocation, resp, err := s.createRunningRun(ctx, userID, req, source, createRunOptions{caller: runCaller(ctx, req, source, true)})
	if err != nil {
		return nil, err
	}
	if invocation == nil {
		return resp, nil
	}
	if s.isQueuedRuntime(invocation) {
		return resp, nil
	}
	return s.executeRun(ctx, invocation), nil
}

// StartRun 创建 running run 并在后台执行；调用方可用 GetRun/ListRunEvents/SSE 查询进度。
func (s *Service) StartRun(ctx context.Context, userID uuid.UUID, req *RunRequest, source string) (*RunResponse, error) {
	resp, err := s.startRunWithOptions(ctx, userID, req, source, createRunOptions{
		caller:                    runCaller(ctx, req, source, false),
		allowOfflineQueuedRuntime: true,
	})
	if err != nil {
		return nil, err
	}
	return s.ProjectRunForViewer(ctx, userID, resp)
}

func (s *Service) StartAsyncRESTRun(ctx context.Context, userID uuid.UUID, req *RunRequest, source string) (*RunResponse, error) {
	resp, err := s.startRunWithOptions(ctx, userID, req, source, createRunOptions{
		allowOfflineQueuedRuntime: true,
		ownerOfflineWaitWindow:    true,
		caller:                    requestCaller(ctx, restAsync),
	})
	if err != nil {
		return nil, err
	}
	return s.ProjectRunForViewer(ctx, userID, resp)
}

func (s *Service) startRunWithOptions(
	ctx context.Context,
	userID uuid.UUID,
	req *RunRequest,
	source string,
	opts createRunOptions,
) (*RunResponse, error) {
	invocation, resp, err := s.createRunningRun(ctx, userID, req, source, opts)
	if err != nil {
		return nil, err
	}
	if invocation == nil {
		return resp, nil
	}
	if s.isQueuedRuntime(invocation) {
		if !invocation.runtimeAvailable {
			resp.NextAction = queuedRuntimeWaitingNextAction(resp.RunID, invocation.agent.ID)
		}
		return resp, nil
	}
	s.executeRunAsync(invocation)
	return resp, nil
}

func (s *Service) isQueuedRuntime(invocation *runInvocation) bool {
	return invocation != nil && isQueuedRuntimeMode(invocation.agent.ConnectionMode)
}

func isQueuedRuntimeMode(mode string) bool {
	return mode == connectionModeRuntime
}

// coreOwnsRuntimeConversation reports entrypoints whose callers cannot supply
// a typed conversation: MCP tools, Hosted service orders (including legacy
// "hosted" launch identities that are still recovered), workflow steps and
// Task runs. Native Runtime hosts require a trusted conversation, so Core
// issues an independent one. REST, A2A and delegated calls keep the context
// their caller chose.
func coreOwnsRuntimeConversation(protocol string) bool {
	switch protocol {
	case "mcp", "external_execution", "hosted", "workflow", "task", "plan", "authorized":
		return true
	default:
		return false
	}
}

func (s *Service) createRunningRun(
	ctx context.Context,
	userID uuid.UUID,
	req *RunRequest,
	source string,
	opts createRunOptions,
) (*runInvocation, *RunResponse, error) {
	if source == "" {
		source = "web"
	}
	switch source {
	case "web", "mcp", "api":
	default:
		return nil, nil, httpx.BadRequest("source 取值非法")
	}

	if opts.delegation != nil && opts.mcpGrant != nil {
		exact, err := s.interactions.RequiresExactMCPInput(ctx, opts.delegation.ParentRunID)
		if err != nil {
			return nil, nil, httpx.Internal("核对工具调用参数失败")
		}
		opts.exactMCPInput = exact
	}
	normalized, err := s.normalizeRunCreation(req, source, opts)
	if err != nil {
		return nil, nil, err
	}
	req = normalized.request
	agentID := normalized.agentID

	// A committed replay is resolved before mutable Agent availability checks.
	// Authentication and API-key scope checks have already happened at the
	// entrypoint, while lifecycle/offline changes must not invalidate a replay.
	if existingRunID, found, lookupErr := s.findExistingRunByIdentity(
		ctx,
		userID,
		normalized.idempotencyKeyHash,
		normalized.idempotencyFingerprint,
	); lookupErr != nil {
		var httpErr *httpx.HTTPError
		if errors.As(lookupErr, &httpErr) {
			return nil, nil, lookupErr
		}
		log.Error().Err(lookupErr).Str("user_id", userID.String()).Msg("runtime.Run: idempotency lookup")
		return nil, nil, httpx.Internal("查询幂等调用记录失败")
	} else if found {
		if opts.beforeReplay != nil {
			if err := opts.beforeReplay(ctx, existingRunID); err != nil {
				return nil, nil, err
			}
			return nil, &RunResponse{RunID: existingRunID.String(), Replayed: true}, nil
		}
		resp, replayErr := s.idempotencyReplayResponse(ctx, userID, existingRunID)
		return nil, resp, replayErr
	}

	// Validate mutable creation eligibility only after ruling out a committed
	// replay. Concurrent requests still race through the unique key below.

	target, err := s.queries.GetAgentRunTargetByID(ctx, agentID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil, httpx.NotFound("Agent 不存在")
		}
		log.Error().Err(err).Str("agent_id", agentID.String()).Msg("runtime.Run: GetAgentRunTargetByID")
		return nil, nil, httpx.Internal("查询 Agent 失败")
	}
	agent := target.Agent
	proof, err := s.authorizeCreation(ctx, userID, agent, opts)
	if err != nil {
		return nil, nil, err
	}
	inputSchema, schemaErr := validateRunTargetApplicationInput(target, req.Input)
	if schemaErr != nil {
		var httpErr *httpx.HTTPError
		if errors.As(schemaErr, &httpErr) {
			return nil, nil, httpErr
		}
		log.Error().Err(schemaErr).Str("agent_id", agentID.String()).Msg("runtime.Run: validate Agent input schema")
		return nil, nil, httpx.Internal("Agent input_schema 配置无效")
	}
	attachmentIDs, err := s.checkRunAttachments(userID, req.Input)
	if err != nil {
		return nil, nil, err
	}
	if agent.ConnectionMode == "" {
		agent.ConnectionMode = connectionModeDirectHTTP
	}
	runtimeAvailable := true
	runtimeProfile := runtimeAgentExecutionProfile{}
	presenceEnabled := s.agentPresenceEnabled()
	waitingReason := ""
	if !isQueuedRuntimeMode(agent.ConnectionMode) {
		allowLocalHTTP := s.cfg != nil && s.cfg.AllowLocalHTTPEndpoints
		if err := endpointurl.Validate(agent.EndpointURL, allowLocalHTTP); err != nil {
			log.Warn().Err(err).Str("agent_id", agent.ID.String()).Msg("runtime.Run: endpoint policy rejected")
			return nil, nil, httpx.Forbidden("Agent endpoint 当前不可调用")
		}
	} else {
		profile, profileErr := s.inspectRuntimeAgentExecutionProfile(ctx, agent.ID)
		if profileErr != nil {
			log.Error().Err(profileErr).Str("agent_id", agent.ID.String()).
				Msg("runtime.Run: inspect Runtime Agent profile")
			return nil, nil, httpx.Internal("检查 Runtime Worker 执行配置失败")
		}
		if profileErr = validateRuntimeAgentExecutionProfile(
			profile,
			agent.Visibility,
			agent.CreatorID,
			userID,
		); profileErr != nil {
			return nil, nil, profileErr
		}
		var available bool
		var checkErr error
		if proof.GrantID != nil {
			available, waitingReason, checkErr = s.collaborationAvailability(ctx, agent.ID)
			if !s.waitingReasonVisible(waitingReason) {
				waitingReason = ""
			}
			if waitingReason == RunWaitingReasonMissingFeature && !opts.allowOfflineQueuedRuntime {
				return nil, nil, httpx.NewError(http.StatusConflict, "RUNTIME_FEATURE_REQUIRED", "在线 Worker 未启用受邀调用")
			}
		} else if presenceEnabled {
			var sessions agentpresence.Summary
			sessions, checkErr = agentpresence.SummaryFor(ctx, s.queries, agent.ID)
			available = sessions.Online()
			waitingReason = decideRunWaitingReason(runWaitingFacts{sessions: sessions})
		} else {
			available, checkErr = s.queries.HasActiveRuntimeSessionForAgent(ctx, agent.ID)
		}
		if checkErr != nil {
			log.Error().Err(checkErr).Str("agent_id", agent.ID.String()).Msg("runtime.Run: HasActiveRuntimeSessionForAgent")
			return nil, nil, httpx.Internal("检查 Runtime Worker 连接状态失败")
		}
		if !available && !runtimeAgentAllowsOfflineQueue(
			profile,
			opts.allowOfflineQueuedRuntime,
		) {
			return nil, nil, httpx.Conflict("Agent runtime 当前离线，请稍后再试")
		}
		runtimeProfile = profile
		runtimeAvailable = available
	}
	if agent.ConnectionMode == connectionModeMCPServer && (agent.MCPToolName == nil || strings.TrimSpace(*agent.MCPToolName) == "") {
		log.Warn().Str("agent_id", agent.ID.String()).Msg("runtime.Run: missing mcp tool")
		return nil, nil, httpx.Forbidden("Agent MCP tool 未配置")
	}
	taskCallback, err := s.prepareTaskCallbackSubscription(taskCallbackConfigFromRunRequest(req))
	if err != nil {
		return nil, nil, err
	}
	requirementSnapshot, err := s.buildRunRequirementSnapshot(ctx, userID, agentID, req, source)
	if err != nil {
		return nil, nil, err
	}

	// The candidate UUID is generated after fingerprinting. Server-owned A2A
	// defaults derive from it and therefore never make retries drift.
	runID := uuid.New()
	runA2AContext := materializeRunA2AContext(req.A2AContext, runID)
	if runA2AContext == nil && isQueuedRuntimeMode(agent.ConnectionMode) && (proof.GrantID != nil || coreOwnsRuntimeConversation(req.CreationProtocol)) &&
		opts.delegation == nil && !isPlaygroundMultiTurnMetadata(req.Metadata) {
		// These entrypoints do not accept a typed conversation context. Give
		// each new Runtime invocation a Core-owned context after identity lookup
		// so old idempotency fingerprints and committed replays remain unchanged.
		runA2AContext = materializeRunA2AContext(&RunA2AContextRequest{
			Source:        "a2a_protocol",
			TargetAgentID: agentID.String(),
		}, runID)
	}
	normalizedReq := *req
	normalizedReq.Input = copyRunInput(req.Input)
	normalizedReq.Metadata = trustedRunMetadata(req.Metadata)
	executionProfile := ""
	if isQueuedRuntimeMode(agent.ConnectionMode) {
		executionProfile = runtimeExecutionProfileName(runtimeProfile)
	}
	if err := s.attachRuntimeAuthority(
		normalizedReq.Metadata,
		userID,
		agentID,
		executionProfile,
		runtimeProfile,
	); err != nil {
		log.Error().Err(err).Str("agent_id", agentID.String()).Msg("runtime.Run: attach Runtime authority")
		return nil, nil, httpx.Internal("生成 Runtime 调用身份失败")
	}
	normalizedReq.A2AContext = runA2AContext
	if opts.batchRole != "" {
		normalizedReq.Metadata["_openlinker_runtime_authority"].(map[string]any)["delegation_role"] = opts.batchRole
	}
	// A replay copies the source Run's stored input, which already holds any
	// A2A fields its own creation attached. Re-attaching would add fields to
	// Runs whose conversation was Core-owned and never part of their input.
	if req.A2AContext != nil && opts.replayOfRunID == nil && opts.workSession == nil && !opts.exactMCPInput {
		attachRunA2AContextToInput(normalizedReq.Input, runA2AContext, inputSchema)
	}
	req = &normalizedReq

	// 2. Core does not perform commercial settlement. Historical financial
	// columns remain in the run schema for compatibility and are always zero.
	const cost, fee, revenue int32 = 0, 0, 0

	// 3. 序列化 input 为 JSONB
	inputJSON, err := json.Marshal(req.Input)
	if err != nil {
		return nil, nil, httpx.BadRequest("input 不是合法 JSON")
	}
	metadataJSON, err := json.Marshal(req.Metadata)
	if err != nil {
		return nil, nil, httpx.BadRequest("metadata 不是合法 JSON")
	}

	endpointIdempotencySnapshot, maxAttempts := runEndpointIdempotencySnapshot(agent.ConnectionMode)
	if opts.singleAcceptedExecution {
		maxAttempts = 1
	}
	dispatchDeadlineAfter, runDeadlineAfter := s.runCreationDeadlineWindows(agent.ConnectionMode)
	if (opts.ownerOfflineWaitWindow || opts.workSession != nil) && presenceEnabled && isQueuedRuntimeMode(agent.ConnectionMode) &&
		waitingReason == RunWaitingReasonOffline {
		var windowErr error
		dispatchDeadlineAfter, runDeadlineAfter, windowErr = s.offlineWaitWindows(ctx, agent.ID)
		if windowErr != nil {
			log.Error().Err(windowErr).Str("agent_id", agent.ID.String()).Msg("runtime.Run: read offline wait")
			return nil, nil, httpx.Internal("读取 Agent 离线等待时长失败")
		}
	}

	// 4. The winner atomically writes the Run, its creation evidence and the
	// durable dispatch wake-up. A conflict performs only the second-statement
	// read required by PostgreSQL READ COMMITTED snapshot semantics.
	created := false
	replayed := false
	var createdRun db.Run
	var dispatchEvent *db.RunEvent
	var taskCallbackResp *RunTaskCallbackResponse
	err = s.runCreationTransaction(ctx, opts, func(tx pgx.Tx) error {
		if err := workauthority.CheckWrite(ctx, tx); err != nil {
			return httpx.ServiceUnavailable("")
		}
		q := s.queries.WithTx(tx)
		if err := proof.lockGrant(ctx, tx, userID, agentID); err != nil {
			return err
		}
		if gateErr := RequireRuntimeClusterOperation(ctx, tx, RuntimeClusterNewRun); gateErr != nil {
			return gateErr
		}
		if runtimeProfile.Browser {
			stored, lockErr := q.LockRuntimeAgentBrowserProfileForRunCreate(ctx, agentID)
			if lockErr != nil {
				if errors.Is(lockErr, pgx.ErrNoRows) {
					return httpx.Conflict("Browser 执行策略已变更，请重试")
				}
				return lockErr
			}
			lockedProfile, profileErr := runtimeAgentProfileFromStored(stored)
			if profileErr != nil || !sameRuntimeBrowserAuthority(lockedProfile, runtimeProfile) {
				return httpx.Conflict("Browser 执行策略已变更，请重试")
			}
		} else if isQueuedRuntimeMode(agent.ConnectionMode) {
			// Run creation shares the same per-Agent advisory lock as initial
			// Browser policy staging and first-Session classification. This
			// prevents a standard authority envelope from being committed in
			// the gap between an Owner declaring Browser intent and the first
			// matching Browser Session materializing the sticky profile.
			declaredBrowser, lockErr := q.LockRuntimeAgentBrowserDeclaration(ctx, agentID)
			if lockErr != nil {
				return lockErr
			}
			if declaredBrowser {
				return httpx.Conflict("Browser 执行策略尚未就绪，请等待匹配的 Runtime Session")
			}
		}
		if err := proof.recheck(ctx, tx, opts.caller, userID, agentID); err != nil {
			return err
		}
		if opts.replayOfRunID != nil {
			lockedSource, lockErr := q.LockReplaySourceForCreate(ctx, db.LockReplaySourceForCreateParams{
				ID:     *opts.replayOfRunID,
				UserID: userID,
			})
			if lockErr != nil {
				if errors.Is(lockErr, pgx.ErrNoRows) {
					return errReplaySourceNotReplayable
				}
				return lockErr
			}
			if !lockedSource.InputAvailable {
				return errReplayInputUnavailable
			}
		}
		if opts.beforeCreate != nil {
			if authorizeErr := opts.beforeCreate(ctx, tx); authorizeErr != nil {
				return authorizeErr
			}
		}
		if opts.mcpGrant != nil {
			refreshed, e := q.GetAgentRunTargetByID(ctx, agentID)
			if e != nil {
				return e
			}
			if _, e = validateRunTargetApplicationInput(refreshed, req.Input); e != nil {
				return e
			}
			agent = refreshed.Agent
		}
		if lineageErr := validatePlaygroundLineage(
			ctx,
			q,
			req.Metadata,
			runA2AContext,
			runID,
			userID,
			agentID,
		); lineageErr != nil {
			return lineageErr
		}
		var a2aMappingParams *db.UpsertA2AContextMappingParams
		createMetadataJSON := metadataJSON
		if runA2AContext != nil {
			params := runA2AContextMappingParams(runID, userID, agentID, runA2AContext)
			a2aMappingParams = &params
			trustedMetadata := trustedRunMetadata(req.Metadata)
			if authorityErr := s.attachRuntimeAuthority(
				trustedMetadata,
				userID,
				agentID,
				executionProfile,
				runtimeProfile,
			); authorityErr != nil {
				return authorityErr
			}
			if opts.batchRole != "" {
				trustedMetadata["_openlinker_runtime_authority"].(map[string]any)["delegation_role"] = opts.batchRole
			}
			trustedMetadata["a2a"] = agentA2AContextMap(s.agentA2AContextForRequest(runID, opts.delegation, req))
			trustedMetadata["conversation"] = conversationContextBeforeMapping(ctx, q, pendingA2AContextMapping(params))
			marshaledMetadata, marshalErr := json.Marshal(trustedMetadata)
			if marshalErr != nil {
				return marshalErr
			}
			createMetadataJSON = marshaledMetadata
			// Core-connected HTTP and MCP executions reuse this in-memory
			// request after the transaction. Give them the same trusted
			// metadata persisted for this Run; never restore caller-owned
			// metadata.a2a or metadata.conversation values. Only queued Runtime
			// Runs carry the private execution-profile claim marker.
			req.Metadata = trustedMetadata
		}

		if runtimeProfile.Browser {
			proof.Entry = ""
		}
		if err := proof.stage(ctx, tx, runID); err != nil {
			return err
		}
		run, createErr := q.CreateRun(ctx, db.CreateRunParams{
			ID:                          runID,
			UserID:                      userID,
			AgentID:                     agentID,
			Input:                       inputJSON,
			CostCents:                   cost,
			PlatformFeeCents:            fee,
			CreatorRevenueCents:         revenue,
			Source:                      source,
			IdempotencyKeyHash:          normalized.idempotencyKeyHash,
			IdempotencyFingerprint:      normalized.idempotencyFingerprint,
			RequestMetadata:             createMetadataJSON,
			ConnectionModeSnapshot:      agent.ConnectionMode,
			EndpointIdempotencySnapshot: endpointIdempotencySnapshot,
			MaxOfferCount:               20,
			MaxAttempts:                 maxAttempts,
			DispatchDeadlineAfterMs:     dispatchDeadlineAfter.Milliseconds(),
			RunDeadlineAfterMs:          runDeadlineAfter.Milliseconds(),
			ReplayOfRunID:               opts.replayOfRunID,
		})
		if errors.Is(createErr, pgx.ErrNoRows) {
			record, lookupErr := q.GetRunIdempotencyRecord(ctx, db.GetRunIdempotencyRecordParams{
				UserID:             userID,
				IdempotencyKeyHash: normalized.idempotencyKeyHash,
			})
			if lookupErr != nil {
				return lookupErr
			}
			if len(record.IdempotencyFingerprint) != sha256.Size ||
				subtle.ConstantTimeCompare(record.IdempotencyFingerprint, normalized.idempotencyFingerprint) != 1 {
				return idempotencyHTTPError(&IdempotencyError{Class: IdempotencyErrorKeyReused})
			}
			runID = record.ID
			replayed = true
			return nil
		}
		if createErr != nil {
			return createErr
		}
		if proof.Entry != "" {
			if err := countLostOrigin(ctx, tx); err != nil {
				return err
			}
		}
		if agent.ConnectionMode == connectionModeRuntime && opts.batchRole == "" {
			if err := mcpbinding.Snapshot(ctx, tx, run.ID, agentID, s.cfg.EffectiveRuntimeMasterSecret()); err != nil {
				return err
			}
			if err := skillpackage.Snapshot(ctx, tx, run.ID, agentID); err != nil {
				return err
			}
		}
		created = true
		createdRun = run
		runID = run.ID
		if opts.afterCreate != nil {
			if createErr = opts.afterCreate(ctx, tx, runID); createErr != nil {
				return createErr
			}
		}
		if s.interactions != nil && agent.ConnectionMode == connectionModeRuntime && opts.batchRole == "" {
			if createErr = s.interactions.Snapshot(ctx, tx, runID, interactionCanWait(ctx, opts, req, source)); createErr != nil {
				if errors.Is(createErr, interaction.ErrStale) {
					return httpx.Conflict("交互策略当前不可用")
				}
				return createErr
			}
		}
		if a2aMappingParams != nil {
			_, mappingErr := q.UpsertA2AContextMapping(ctx, *a2aMappingParams)
			if mappingErr != nil {
				return mappingErr
			}
		}
		if taskCallback != nil {
			var callerAgentID *uuid.UUID
			if opts.delegation != nil {
				callerAgentID = &opts.delegation.CallerAgentID
			}
			sub, createErr := q.CreateTaskCallbackSubscription(ctx, db.CreateTaskCallbackSubscriptionParams{
				RunID:           runID,
				OwnerUserID:     userID,
				CallerAgentID:   callerAgentID,
				TargetURL:       taskCallback.targetURL,
				Secret:          taskCallback.secret,
				EventTypes:      taskCallback.eventTypes,
				AuthScheme:      taskCallback.authScheme,
				AuthCredentials: taskCallback.authCredentials,
				Metadata:        taskCallback.metadata,
			})
			if createErr != nil {
				return createErr
			}
			taskCallbackResp = runTaskCallbackResponseFromSubscription(sub, taskCallback.secret)
		}
		var parentRunID *uuid.UUID
		if opts.delegation != nil {
			parentRunID = &opts.delegation.ParentRunID
			if _, createErr = q.CreateRunDelegation(ctx, db.CreateRunDelegationParams{
				ChildRunID:    runID,
				ParentRunID:   opts.delegation.ParentRunID,
				CallerAgentID: opts.delegation.CallerAgentID,
				Reason:        opts.delegation.Reason,
			}); createErr != nil {
				return createErr
			}
			if eventErr := createRunEvent(ctx, q, opts.delegation.ParentRunID, nil, "run.child.created", map[string]interface{}{
				"child_run_id":    runID.String(),
				"caller_agent_id": opts.delegation.CallerAgentID.String(),
				"target_agent_id": agentID.String(),
				"reason":          opts.delegation.Reason,
				"billing_mode":    "free_delegation",
				"a2a_context":     runA2AContextResponseFromRequest(runA2AContext),
			}); eventErr != nil {
				return eventErr
			}
		}
		payload := map[string]interface{}{
			"agent_id":   agentID.String(),
			"user_id":    userID.String(),
			"status":     "running",
			"cost_cents": cost,
		}
		if opts.replayOfRunID != nil {
			payload["replay_of_run_id"] = opts.replayOfRunID.String()
		}
		if opts.delegation != nil {
			payload["caller_agent_id"] = opts.delegation.CallerAgentID.String()
			payload["billing_mode"] = "free_delegation"
		}
		if runA2AContext != nil {
			payload["a2a_context"] = runA2AContextResponseFromRequest(runA2AContext)
		}
		if eventErr := createRunEvent(ctx, q, runID, parentRunID, "run.created", payload); eventErr != nil {
			return eventErr
		}
		signalPayload, marshalErr := json.Marshal(map[string]interface{}{
			"agent_id":        agentID.String(),
			"connection_mode": agent.ConnectionMode,
			"run_id":          runID.String(),
			"source":          source,
		})
		if marshalErr != nil {
			return marshalErr
		}
		if _, signalErr := q.CreateRuntimeSignal(ctx, db.CreateRuntimeSignalParams{
			EventType: "run.available",
			AgentID:   agentID,
			RunID:     &runID,
			Payload:   signalPayload,
		}); signalErr != nil {
			return signalErr
		}
		if requirementSnapshot != nil {
			evidence, createErr := q.CreateRunRequirementEvidence(ctx, requirementSnapshot.createParams(runID))
			if createErr != nil {
				return createErr
			}
			if eventErr := createRunEvent(ctx, q, runID, parentRunID, runRequirementsSnapshottedEvent, runRequirementEvidencePayload(evidence)); eventErr != nil {
				return eventErr
			}
		}
		if messageErr := createRunMessage(ctx, q, runID, nil, "user", messageContentFromMap(req.Input), req.Input); messageErr != nil {
			return messageErr
		}
		if isQueuedRuntimeMode(agent.ConnectionMode) {
			// Event append locks the Run row. Finish all initial events before
			// committing run.available; otherwise SKIP LOCKED can consume that
			// wake as an empty queue while a post-commit append holds the row.
			eventType := "run.dispatch.pending"
			payload := map[string]interface{}{"connection_mode": agent.ConnectionMode, "agent_id": agent.ID.String()}
			if !runtimeAvailable && opts.allowOfflineQueuedRuntime {
				eventType = "run.dispatch.waiting_runtime"
				payload["reason"] = "runtime_offline"
				payload["recommended_action"] = "start_worker"
				payload["next_action"] = queuedRuntimeWaitingNextAction(runID.String(), agent.ID)
			}
			if waitingReason != "" {
				payload[runWaitingReasonPayloadKey] = waitingReason
			}
			event, eventErr := createRunEventRecord(ctx, q, runID, nil, eventType, payload)
			if eventErr != nil {
				return eventErr
			}
			dispatchEvent = &event
			if notifyErr := recordRunWaitingNotification(ctx, q, agent, userID, waitingReason); notifyErr != nil {
				return notifyErr
			}
		}
		return nil
	})
	if err != nil {
		if workSessionRootError(err) {
			return nil, nil, httpx.Conflict("此会话只允许通过会话入口发送消息")
		}
		if interaction.PolicyRequired(err) {
			return nil, nil, httpx.Conflict("交互策略当前不可用")
		}
		if opts.workSession != nil {
			return nil, nil, err
		}
		if opts.batchRole != "" || opts.delegation != nil {
			var transport *RuntimeTransportError
			var lease *RuntimeLeaseError
			if errors.As(err, &transport) || errors.As(err, &lease) || errors.Is(err, errBatchDenied) ||
				errors.Is(err, errBatchExpired) || errors.Is(err, errBatchLimit) || errors.Is(err, errBatchNotFound) {
				return nil, nil, err
			}
		}
		if errors.Is(err, errReplayInputUnavailable) {
			return nil, nil, replayInputUnavailableError()
		}
		if errors.Is(err, errReplaySourceNotReplayable) {
			return nil, nil, httpx.Conflict("原调用已不在可回放的死信状态")
		}
		var httpErr *httpx.HTTPError
		if errors.As(err, &httpErr) {
			return nil, nil, err
		}
		log.Error().Err(err).Str("user_id", userID.String()).Str("agent_id", agentID.String()).
			Msg("runtime.Run: pre-call tx")
		return nil, nil, httpx.Internal("创建调用记录失败")
	}
	if replayed {
		if opts.beforeReplay != nil {
			if err := opts.beforeReplay(ctx, runID); err != nil {
				return nil, nil, err
			}
			return nil, &RunResponse{RunID: runID.String(), Replayed: true}, nil
		}
		resp, replayErr := s.idempotencyReplayResponse(ctx, userID, runID)
		return nil, resp, replayErr
	}
	if !created {
		return nil, nil, httpx.Internal("创建调用记录失败")
	}
	if opts.workSession != nil {
		opts.workSession.event = dispatchEvent
		opts.workSession.attachments = attachmentIDs
	} else {
		if dispatchEvent != nil {
			s.triggerTaskCallbackEvent(dispatchEvent)
		}
		s.bindRunAttachments(runID, attachmentIDs)
	}

	invocation := &runInvocation{
		runID:            runID,
		userID:           userID,
		agent:            agent,
		req:              req,
		taskCallback:     taskCallbackResp,
		delegation:       opts.delegation,
		runtimeAvailable: runtimeAvailable,
	}
	resp := runToResponse(&createdRun)
	resp.AgentSlug = agent.Slug
	resp.AgentName = agent.Name
	if resp.AgentConnectionMode == "" {
		resp.AgentConnectionMode = agent.ConnectionMode
	}
	resp.A2AContext = runA2AContextResponseFromRequest(runA2AContext)
	resp.TaskCallback = taskCallbackResp
	attachRunBrowserPolicyFromProfile(executionProfile, runtimeProfile, resp)
	resp.WaitingReason = waitingReason
	if opts.replayOfRunID != nil {
		resp.ReplayOfRunID = opts.replayOfRunID.String()
	}
	if opts.delegation != nil {
		resp.ParentRunID = opts.delegation.ParentRunID.String()
		resp.CallerAgentID = opts.delegation.CallerAgentID.String()
		resp.BillingMode = "free_delegation"
	}
	if opts.workSession == nil {
		s.attachRunRequirementEvidence(ctx, runID, resp)
	}
	decorateNextAction(resp)
	return invocation, resp, nil
}

func runEndpointIdempotencySnapshot(connectionMode string) (*bool, int32) {
	if connectionMode == connectionModeDirectHTTP || connectionMode == connectionModeMCPServer {
		// Agent execution configuration does not expose this capability yet.
		// Fail closed: a direct endpoint is single-attempt until the declaration
		// can be snapshotted into the Run (and later its immutable Release).
		supported := false
		return &supported, 1
	}
	return nil, 3
}

func (s *Service) runCreationDeadlineWindows(connectionMode string) (time.Duration, time.Duration) {
	if isQueuedRuntimeMode(connectionMode) {
		return 10 * time.Minute, 60 * time.Minute
	}
	endpointTimeout := 60 * time.Second
	if s.cfg != nil && s.cfg.RunTimeoutSeconds > 0 {
		endpointTimeout = time.Duration(s.cfg.RunTimeoutSeconds) * time.Second
	}
	dispatchWindow := endpointTimeout / 2
	if dispatchWindow < time.Second {
		dispatchWindow = time.Second
	}
	if dispatchWindow > 30*time.Second {
		dispatchWindow = 30 * time.Second
	}
	runWindow := endpointTimeout + 30*time.Second
	if runWindow <= dispatchWindow {
		runWindow = dispatchWindow + time.Second
	}
	return dispatchWindow, runWindow
}

func runStartedEventPayload(agent db.Agent, userID uuid.UUID) map[string]interface{} {
	connectionMode := strings.TrimSpace(agent.ConnectionMode)
	if connectionMode == "" {
		connectionMode = connectionModeDirectHTTP
	}
	payload := map[string]interface{}{
		"agent_id":        agent.ID.String(),
		"user_id":         userID.String(),
		"status":          "running",
		"connection_mode": connectionMode,
	}
	switch connectionMode {
	case connectionModeMCPServer:
		payload["transport"] = "mcp_server"
		if host := endpointHost(agent.EndpointURL); host != "" {
			payload["endpoint_host"] = host
		}
		if agent.MCPToolName != nil && strings.TrimSpace(*agent.MCPToolName) != "" {
			payload["mcp_tool_name"] = strings.TrimSpace(*agent.MCPToolName)
		}
	case connectionModeRuntime:
		payload["transport"] = "runtime"
	default:
		payload["transport"] = "http_endpoint"
		if host := endpointHost(agent.EndpointURL); host != "" {
			payload["endpoint_host"] = host
		}
	}
	return payload
}

func endpointHost(endpoint string) string {
	u, err := url.Parse(strings.TrimSpace(endpoint))
	if err != nil || u == nil || u.Host == "" {
		return ""
	}
	return u.Host
}

func taskCallbackConfigFromRunRequest(req *RunRequest) *TaskCallbackConfig {
	if req == nil {
		return nil
	}
	if req.TaskCallback != nil {
		return req.TaskCallback
	}
	if req.PushNotification != nil {
		return req.PushNotification
	}
	if req.PushNotificationAlias != nil {
		return req.PushNotificationAlias
	}
	return req.PushNotificationConfig
}

func (s *Service) prepareTaskCallbackSubscription(cfg *TaskCallbackConfig) (*preparedTaskCallbackSubscription, error) {
	if cfg == nil {
		return nil, nil
	}
	targetURL := strings.TrimSpace(cfg.URL)
	if targetURL == "" {
		return nil, httpx.BadRequest("task_callback.url 不能为空")
	}
	allowLocalHTTP := s.cfg != nil && s.cfg.AllowLocalHTTPEndpoints
	if err := endpointurl.Validate(targetURL, allowLocalHTTP); err != nil {
		return nil, httpx.BadRequest("task_callback.url 必须是 HTTPS；本地开发需开启 ALLOW_LOCAL_HTTP_ENDPOINTS 后才允许 loopback HTTP")
	}
	eventTypes, err := normalizeRunTaskCallbackEventTypes(taskCallbackEventTypesFromRunConfig(cfg))
	if err != nil {
		return nil, err
	}
	sort.Strings(eventTypes)
	metadataMap := cfg.Metadata
	if metadataMap == nil {
		metadataMap = map[string]interface{}{}
	}
	metadata, err := json.Marshal(metadataMap)
	if err != nil {
		return nil, httpx.BadRequest("task_callback.metadata 格式错误")
	}
	secret := strings.TrimSpace(cfg.Secret)
	if secret == "" {
		generated, err := generateRunTaskCallbackSecret()
		if err != nil {
			log.Error().Err(err).Msg("runtime.prepareTaskCallbackSubscription: generate secret")
			return nil, httpx.Internal("生成 task callback secret 失败")
		}
		secret = generated
	}
	authScheme, authCredentials := callbackAuthFromRunConfig(cfg)
	return &preparedTaskCallbackSubscription{
		targetURL:       targetURL,
		secret:          secret,
		eventTypes:      eventTypes,
		authScheme:      stringPtrOrNil(authScheme),
		authCredentials: stringPtrOrNil(authCredentials),
		metadata:        metadata,
	}, nil
}

func taskCallbackEventTypesFromRunConfig(cfg *TaskCallbackConfig) []string {
	if cfg == nil {
		return nil
	}
	if len(cfg.EventTypes) > 0 {
		return cfg.EventTypes
	}
	return cfg.EventTypesAlias
}

func normalizeRunTaskCallbackEventTypes(raw []string) ([]string, error) {
	if len(raw) == 0 {
		return []string{"run.completed", "run.failed", "run.canceled"}, nil
	}
	allowed := map[string]struct{}{
		"run.created":                  {},
		"run.started":                  {},
		"run.dispatch.pending":         {},
		"run.dispatch.claimed":         {},
		"run.requirements.snapshotted": {},
		"run.message.delta":            {},
		"run.artifact.delta":           {},
		"run.status.changed":           {},
		"run.child.created":            {},
		"run.child.completed":          {},
		"run.completed":                {},
		"run.failed":                   {},
		"run.canceled":                 {},
	}
	out := make([]string, 0, len(raw))
	seen := make(map[string]struct{}, len(raw))
	for _, eventType := range raw {
		eventType = strings.TrimSpace(eventType)
		if eventType == "" {
			continue
		}
		if _, ok := allowed[eventType]; !ok {
			return nil, httpx.BadRequest("task_callback.event_types 包含不支持的事件类型")
		}
		if _, ok := seen[eventType]; ok {
			continue
		}
		seen[eventType] = struct{}{}
		out = append(out, eventType)
	}
	if len(out) == 0 {
		return nil, httpx.BadRequest("task_callback.event_types 至少包含一个事件类型")
	}
	return out, nil
}

func callbackAuthFromRunConfig(cfg *TaskCallbackConfig) (string, string) {
	if cfg == nil {
		return "", ""
	}
	if cfg.Authentication != nil {
		scheme := strings.TrimSpace(cfg.Authentication.Scheme)
		credentials := strings.TrimSpace(cfg.Authentication.Credentials)
		if scheme != "" && credentials != "" {
			return scheme, credentials
		}
	}
	if strings.TrimSpace(cfg.Token) != "" {
		return "Bearer", strings.TrimSpace(cfg.Token)
	}
	return "", ""
}

func generateRunTaskCallbackSecret() (string, error) {
	buf := make([]byte, taskCallbackSecretByteLen)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

func runTaskCallbackResponseFromSubscription(sub db.TaskCallbackSubscription, secret string) *RunTaskCallbackResponse {
	resp := &RunTaskCallbackResponse{
		ID:                  sub.ID.String(),
		RunID:               sub.RunID.String(),
		TargetURL:           sub.TargetURL,
		EventTypes:          sub.EventTypes,
		AuthScheme:          stringPtrValue(sub.AuthScheme),
		Status:              sub.Status,
		ConsecutiveFailures: sub.ConsecutiveFailures,
		Secret:              secret,
		CreatedAt:           sub.CreatedAt.Format(time.RFC3339),
		UpdatedAt:           sub.UpdatedAt.Format(time.RFC3339),
	}
	return resp
}

func (s *Service) executeRunAsync(invocation *runInvocation) {
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), s.asyncRunTimeout())
		defer cancel()
		_ = s.executeRun(ctx, invocation)
	}()
}

func (s *Service) asyncRunTimeout() time.Duration {
	timeout := time.Duration(s.cfg.RunTimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	return timeout + 30*time.Second
}

func (s *Service) executeRun(ctx context.Context, invocation *runInvocation) *RunResponse {
	resp := s.executeCoreAttempt(ctx, invocation)
	if invocation.delegation != nil {
		resp.ParentRunID = invocation.delegation.ParentRunID.String()
		resp.CallerAgentID = invocation.delegation.CallerAgentID.String()
		resp.BillingMode = "free_delegation"
		decorateNextAction(resp)
	}
	if invocation.taskCallback != nil {
		resp.TaskCallback = invocation.taskCallback
	}
	s.attachRunRequirementEvidence(ctx, invocation.runID, resp)
	return resp
}

func (s *Service) callAgent(
	ctx context.Context, agent *db.Agent, runID, userID uuid.UUID, req *RunRequest, delegation *Delegation,
) (map[string]interface{}, []AgentEvent, *AgentError, error) {
	switch agent.ConnectionMode {
	case "", connectionModeDirectHTTP:
		return s.callAgentEndpoint(ctx, agent, runID, userID, req, delegation)
	case connectionModeMCPServer:
		return s.callMCPServer(ctx, agent, runID, userID, req, delegation)
	case connectionModeRuntime:
		return nil, nil, nil, errors.New("runtime run must be assigned through OpenLinker Runtime")
	default:
		return nil, nil, &AgentError{Code: "UNSUPPORTED_CONNECTION_MODE", Message: "Agent connection_mode 不支持"}, nil
	}
}

// GetRun 查单条调用详情；调用者本人和被调用 Agent 创作者可看。非创作者读到的是过滤后的输出。
func (s *Service) GetRun(ctx context.Context, userID, runID uuid.UUID) (*RunResponse, error) {
	resp, err := s.GetRunUnprojected(ctx, userID, runID)
	if err != nil {
		return nil, err
	}
	return s.ProjectRunForViewer(ctx, userID, resp)
}

// GetRunUnprojected 与 GetRun 的权限相同但返回原文，只给内部调用方，不得直接返回给查看者。
func (s *Service) GetRunUnprojected(ctx context.Context, userID, runID uuid.UUID) (*RunResponse, error) {
	run, err := s.runDetails(ctx, userID, runID, false)
	if err != nil {
		return nil, err
	}
	if _, err := s.recovery.Admit(ctx); err != nil {
		return nil, httpx.ServiceUnavailable("")
	}
	return run, nil
}

func (s *Service) runDetails(ctx context.Context, userID, runID uuid.UUID, engine bool) (*RunResponse, error) {
	read := s.queries.GetOrdinaryRunByID
	if engine {
		read = s.queries.GetRunByID
	}
	r, err := read(ctx, runID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, httpx.NotFound("调用记录不存在")
		}
		log.Error().Err(err).Str("run_id", runID.String()).Msg("runtime.GetRun: GetRunByID")
		return nil, httpx.Internal("查询调用记录失败")
	}
	if engine && r.UserID != userID {
		return nil, httpx.NotFound("调用记录不存在")
	}
	agent, agentErr := s.queries.GetAgentByID(ctx, r.AgentID)
	if agentErr != nil && !errors.Is(agentErr, pgx.ErrNoRows) {
		log.Error().Err(agentErr).Str("agent_id", r.AgentID.String()).Msg("runtime.GetRun: GetAgentByID")
		return nil, httpx.Internal("查询调用记录失败")
	}
	if r.UserID != userID && (agentErr != nil || agent.CreatorID != userID) {
		// 不暴露存在性，统一 404
		return nil, httpx.NotFound("调用记录不存在")
	}
	resp := runToResponse(&r)
	resp.CanReplay = runReplayCapability(ctx, s.queries, userID, r) && s.workSessionReplayAllowed(ctx, runID)
	if agentErr == nil {
		resp.AgentSlug = agent.Slug
		resp.AgentName = agent.Name
		if resp.AgentConnectionMode == "" {
			resp.AgentConnectionMode = agent.ConnectionMode
		}
	} else {
		s.attachRunAgentSummary(ctx, r.AgentID, resp)
	}
	s.attachRunA2AContext(ctx, runID, resp)
	if err := s.attachRunTransportEvidence(ctx, runID, resp); err != nil {
		log.Error().Err(err).Str("run_id", runID.String()).Msg("runtime.GetRun: GetRunAttemptTransportEvidence")
		return nil, httpx.Internal("查询调用传输证据失败")
	}
	s.attachRunRequirementEvidence(ctx, runID, resp)
	s.attachRunBrowserPolicyEvidence(ctx, runID, resp)
	s.attachRunEvidenceSummary(ctx, runID, resp)
	s.attachRunWaitingReason(ctx, runID, resp)
	delegation, err := s.queries.GetRunDelegationByChild(ctx, runID)
	if err == nil {
		resp.ParentRunID = delegation.ParentRunID.String()
		resp.CallerAgentID = delegation.CallerAgentID.String()
		resp.BillingMode = "free_delegation"
		decorateNextAction(resp)
		return resp, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		log.Error().Err(err).Str("run_id", runID.String()).Msg("runtime.GetRun: GetRunDelegationByChild")
		return nil, httpx.Internal("查询调用关系失败")
	}
	return resp, nil
}

// GetRunWaitStatus performs the narrow authorization and lifecycle read used
// by Prefer: wait. Full Run evidence is assembled only for the HTTP response.
func (s *Service) GetRunWaitStatus(ctx context.Context, userID, runID uuid.UUID) (string, error) {
	status, err := s.queries.GetRunStatusForViewer(ctx, db.GetRunStatusForViewerParams{
		RunID: runID, ViewerID: userID,
	})
	if err == nil {
		return status, nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return "", httpx.NotFound("调用记录不存在")
	}
	log.Error().Err(err).Str("run_id", runID.String()).Msg("runtime.GetRunWaitStatus")
	return "", httpx.Internal("查询调用记录失败")
}

func (s *Service) attachRunA2AContext(ctx context.Context, runID uuid.UUID, resp *RunResponse) {
	if resp == nil {
		return
	}
	mapping, err := s.queries.GetA2AContextMappingByRun(ctx, runID)
	if err == nil {
		resp.A2AContext = runA2AContextResponseFromMapping(mapping)
		return
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		log.Warn().Err(err).Str("run_id", runID.String()).Msg("runtime.attachRunA2AContext")
	}
}

func (s *Service) attachRunAgentSummary(ctx context.Context, agentID uuid.UUID, resp *RunResponse) {
	if resp == nil {
		return
	}
	resp.AgentID = agentID.String()
	agent, err := s.queries.GetAgentByID(ctx, agentID)
	if err != nil {
		log.Warn().Err(err).Str("agent_id", agentID.String()).Msg("runtime.attachRunAgentSummary: GetAgentByID")
		return
	}
	resp.AgentSlug = agent.Slug
	resp.AgentName = agent.Name
	if resp.AgentConnectionMode == "" {
		resp.AgentConnectionMode = agent.ConnectionMode
	}
}

func (s *Service) attachRunTransportEvidence(ctx context.Context, runID uuid.UUID, resp *RunResponse) error {
	if resp == nil {
		return nil
	}
	evidence, err := s.queries.GetRunAttemptTransportEvidence(ctx, runID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	resp.RuntimeTransport = evidence.Transport
	resp.RuntimeTransportReason = stringPtrValue(evidence.TransportReason)
	changedAt := evidence.TransportChangedAt
	resp.RuntimeTransportChangedAt = &changedAt
	return nil
}

type persistedRuntimeAuthority struct {
	ExecutionProfile                   string   `json:"execution_profile"`
	BrowserInteractionPolicy           string   `json:"browser_interaction_policy"`
	BrowserInteractionPolicyGeneration int64    `json:"browser_interaction_policy_generation"`
	BrowserMutationOrigins             []string `json:"browser_mutation_origins"`
	BrowserMutationOriginsSHA256       string   `json:"browser_mutation_origins_sha256"`
}

func attachRunBrowserPolicyFromProfile(
	executionProfile string,
	profile runtimeAgentExecutionProfile,
	resp *RunResponse,
) {
	if executionProfile != runtimeExecutionProfileBrowser || resp == nil {
		return
	}
	attachValidatedRunBrowserPolicy(
		persistedRuntimeAuthority{
			ExecutionProfile:                   executionProfile,
			BrowserInteractionPolicy:           profile.InteractionPolicy,
			BrowserInteractionPolicyGeneration: profile.InteractionPolicyGeneration,
			BrowserMutationOrigins:             profile.BrowserMutationOrigins,
			BrowserMutationOriginsSHA256:       profile.BrowserMutationOriginsSHA256,
		},
		resp,
	)
}

func (s *Service) attachRunBrowserPolicyEvidence(
	ctx context.Context,
	runID uuid.UUID,
	resp *RunResponse,
) {
	if resp == nil || resp.AgentConnectionMode != connectionModeRuntime {
		return
	}
	payload, err := s.queries.GetRunReplayPayload(ctx, runID)
	if err != nil {
		log.Warn().Err(err).Str("run_id", runID.String()).Msg(
			"runtime.attachRunBrowserPolicyEvidence: GetRunReplayPayload",
		)
		return
	}
	var metadata struct {
		Authority persistedRuntimeAuthority `json:"_openlinker_runtime_authority"`
	}
	if json.Unmarshal(payload.RequestMetadata, &metadata) != nil {
		return
	}
	attachValidatedRunBrowserPolicy(metadata.Authority, resp)
}

func attachValidatedRunBrowserPolicy(
	authority persistedRuntimeAuthority,
	resp *RunResponse,
) {
	if resp == nil || authority.ExecutionProfile != runtimeExecutionProfileBrowser ||
		authority.BrowserInteractionPolicyGeneration < 1 {
		return
	}
	digest, err := browserpolicy.ValidateCanonical(
		authority.BrowserInteractionPolicy,
		authority.BrowserMutationOrigins,
	)
	if err != nil || digest != authority.BrowserMutationOriginsSHA256 {
		return
	}
	resp.BrowserInteractionPolicy = authority.BrowserInteractionPolicy
	resp.BrowserInteractionPolicyGeneration = authority.BrowserInteractionPolicyGeneration
	resp.BrowserMutationOrigins = append([]string{}, authority.BrowserMutationOrigins...)
	resp.BrowserMutationOriginsSHA256 = digest
	resp.BrowserContractID = browserpolicy.ContractID
}

func (s *Service) attachRunEvidenceSummary(ctx context.Context, runID uuid.UUID, resp *RunResponse) {
	if resp == nil {
		return
	}
	summary := &RunEvidenceSummary{
		Status:         resp.Status,
		CoverageStatus: "none",
		PublicSafe:     false,
		EvidenceURL:    "/run/" + runID.String(),
	}
	if resp.RequirementEvidence != nil {
		summary.CoverageStatus = resp.RequirementEvidence.CoverageStatus
		summary.MatchedSkillCount = len(resp.RequirementEvidence.MatchedSkillIDs)
		summary.MissingSkillCount = len(resp.RequirementEvidence.MissingSkillIDs) + len(resp.RequirementEvidence.MissingMCPTools)
		summary.UsedMCPToolCount = len(resp.RequirementEvidence.UsedMCPTools)
	}
	if artifactSummary, err := s.queries.GetRunArtifactSummary(ctx, runID); err == nil {
		summary.ArtifactCount = int(artifactSummary.ArtifactCount)
		summary.PublicSafe = artifactSummary.PublicSafe
	} else {
		log.Warn().Err(err).Str("run_id", runID.String()).Msg("runtime.attachRunEvidenceSummary: GetRunArtifactSummary")
	}
	if messageCount, err := s.queries.CountRunMessagesByRun(ctx, runID); err == nil {
		summary.MessageCount = int(messageCount)
	} else {
		log.Warn().Err(err).Str("run_id", runID.String()).Msg("runtime.attachRunEvidenceSummary: CountRunMessagesByRun")
	}
	resp.EvidenceSummary = summary
}

// CancelRun cancels an owned Runtime Run through the durable coordinator.
func (s *Service) CancelRun(ctx context.Context, userID, runID uuid.UUID) (*RunResponse, error) {
	if err := workFlowOrdinaryRead(ctx, s.queries, runID); err != nil {
		return nil, err
	}
	resp, err := s.cancelRuntime(ctx, userID, runID)
	if err != nil {
		return nil, err
	}
	return s.ProjectRunForViewer(ctx, userID, resp)
}

func (s *Service) cancelRuntime(ctx context.Context, userID, runID uuid.UUID) (*RunResponse, error) {
	if s.cancellation == nil {
		return nil, httpx.Internal("取消服务暂不可用")
	}
	result, err := s.cancellation.CancelOwnedRun(ctx, userID, runID, "run canceled by user")
	if err != nil {
		switch {
		case errors.Is(err, ErrRuntimeCancellationNotFound):
			return nil, httpx.NotFound("调用记录不存在")
		case errors.Is(err, ErrRuntimeCancellationRunEnded):
			return nil, httpx.Conflict("run 已结束，不能取消")
		case errors.Is(err, ErrRuntimeCancellationInvalid):
			return nil, httpx.BadRequest("取消原因不合法")
		case IsRuntimeLeaseError(err, RuntimeLeaseErrorStaleLease):
			return nil, httpx.Conflict("run 状态已变化，请重试")
		default:
			log.Error().Err(err).Str("run_id", runID.String()).Str("user_id", userID.String()).
				Msg("runtime.CancelRun: durable Runtime cancellation")
			return nil, httpx.Internal("取消调用失败")
		}
	}
	if err := s.stopBatchOnCancel(ctx, runID); err != nil {
		log.Warn().Msg("runtime delegation stop deferred")
	}
	// Cancellation makes the Run terminal before the Runtime acknowledges that
	// its handler stopped. RuntimeContext.Emit deliberately rejects events after
	// cancellation, so a Browser provider cannot publish its deferred `closed`
	// lifecycle event on this path. Close the observation from Core's durable
	// cancellation evidence instead; replaying the same cancellation retries the
	// idempotent close if this process exited after the transaction committed.
	if s.browserObservation != nil && result.Cancellation.TargetAttemptID != nil {
		s.browserObservation.closeAttemptAsync(
			runID,
			*result.Cancellation.TargetAttemptID,
			"run_browser_closed",
		)
	}
	return s.runDetails(ctx, userID, runID, true)
}

// ListRunEvents 查询单个 run 的事件流；仅 owner 可看。
func (s *Service) ListRunEvents(ctx context.Context, userID, runID uuid.UUID, afterSequence, limit int32) ([]RunEventResponse, error) {
	r, err := s.queries.GetOrdinaryRunByID(ctx, runID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, httpx.NotFound("调用记录不存在")
		}
		log.Error().Err(err).Str("run_id", runID.String()).Msg("runtime.ListRunEvents: GetRunByID")
		return nil, httpx.Internal("查询调用记录失败")
	}
	if r.UserID != userID {
		return nil, httpx.NotFound("调用记录不存在")
	}

	if afterSequence < 0 {
		return nil, httpx.BadRequest("after_sequence 不能小于 0")
	}
	if limit <= 0 {
		limit = defaultRunEventsLimit
	}
	if limit > maxRunEventsLimit {
		limit = maxRunEventsLimit
	}

	events, err := s.queries.ListRunEventsByRun(ctx, db.ListRunEventsByRunParams{
		RunID:         runID,
		AfterSequence: afterSequence,
		Limit:         limit,
	})
	if err != nil {
		log.Error().Err(err).Str("run_id", runID.String()).Msg("runtime.ListRunEvents: ListRunEventsByRun")
		return nil, httpx.Internal("查询调用事件失败")
	}
	projection, err := s.projectionAfterRead(ctx, userID, r)
	if err != nil {
		return nil, err
	}
	resp := make([]RunEventResponse, 0, len(events))
	for _, event := range events {
		resp = append(resp, projectRunEvent(projection, s.runEventResponse(event)))
	}
	return resp, nil
}

// ListRunArtifacts returns persisted artifacts for a run. Only the run owner can read them.
func (s *Service) ListRunArtifacts(ctx context.Context, userID, runID uuid.UUID) ([]RunArtifactResponse, error) {
	r, artifacts, err := s.listRunArtifacts(ctx, userID, runID)
	if err != nil {
		return nil, err
	}
	projection, err := s.projectionAfterRead(ctx, userID, r)
	if err != nil {
		return nil, err
	}
	for i := range artifacts {
		artifacts[i] = projectRunArtifact(projection, artifacts[i])
	}
	return artifacts, nil
}

// ListRunArtifactsUnprojected 与 ListRunArtifacts 的权限相同但返回原文，只给内部调用方。
func (s *Service) ListRunArtifactsUnprojected(ctx context.Context, userID, runID uuid.UUID) ([]RunArtifactResponse, error) {
	_, artifacts, err := s.listRunArtifacts(ctx, userID, runID)
	return artifacts, err
}

func (s *Service) listRunArtifacts(ctx context.Context, userID, runID uuid.UUID) (db.Run, []RunArtifactResponse, error) {
	r, err := s.queries.GetOrdinaryRunByID(ctx, runID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return db.Run{}, nil, httpx.NotFound("调用记录不存在")
		}
		log.Error().Err(err).Str("run_id", runID.String()).Msg("runtime.ListRunArtifacts: GetRunByID")
		return db.Run{}, nil, httpx.Internal("查询调用记录失败")
	}
	if r.UserID != userID {
		return db.Run{}, nil, httpx.NotFound("调用记录不存在")
	}
	artifacts, err := s.queries.ListRunArtifactsByRun(ctx, runID)
	if err != nil {
		log.Error().Err(err).Str("run_id", runID.String()).Msg("runtime.ListRunArtifacts: ListRunArtifactsByRun")
		return db.Run{}, nil, httpx.Internal("查询运行产物失败")
	}
	resp := make([]RunArtifactResponse, 0, len(artifacts))
	for _, artifact := range artifacts {
		resp = append(resp, runArtifactToResponse(artifact))
	}
	return r, resp, nil
}

// ListRunMessages returns stable message replay records for a run.
func (s *Service) ListRunMessages(ctx context.Context, userID, runID uuid.UUID) ([]RunMessageResponse, error) {
	r, err := s.queries.GetOrdinaryRunByID(ctx, runID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, httpx.NotFound("调用记录不存在")
		}
		log.Error().Err(err).Str("run_id", runID.String()).Msg("runtime.ListRunMessages: GetRunByID")
		return nil, httpx.Internal("查询调用记录失败")
	}
	if r.UserID != userID {
		return nil, httpx.NotFound("调用记录不存在")
	}
	messages, err := s.queries.ListRunMessagesByRun(ctx, runID)
	if err != nil {
		log.Error().Err(err).Str("run_id", runID.String()).Msg("runtime.ListRunMessages: ListRunMessagesByRun")
		return nil, httpx.Internal("查询运行消息失败")
	}
	projection, err := s.projectionAfterRead(ctx, userID, r)
	if err != nil {
		return nil, err
	}
	resp := make([]RunMessageResponse, 0, len(messages))
	for _, message := range messages {
		resp = append(resp, projectRunMessage(projection, runMessageToResponse(message)))
	}
	return resp, nil
}

func (s *Service) verifyRuntimeToken(ctx context.Context, plaintext, requiredScope string) (db.AgentRuntimeToken, error) {
	return s.verifyRuntimeTokenAny(ctx, plaintext, requiredScope)
}

func (s *Service) ValidateRuntimeToken(ctx context.Context, plaintext string, acceptedScopes ...string) (db.AgentRuntimeToken, error) {
	return s.verifyRuntimeTokenAny(ctx, plaintext, acceptedScopes...)
}

func (s *Service) verifyRuntimeTokenAny(ctx context.Context, plaintext string, acceptedScopes ...string) (db.AgentRuntimeToken, error) {
	plaintext = strings.TrimSpace(plaintext)
	if !credential.HasAnyPrefix(plaintext, credential.AgentTokenPrefix) ||
		!credential.ValidLengthForPrefix(plaintext, credential.AgentTokenPrefix) {
		return db.AgentRuntimeToken{}, httpx.Unauthorized("Agent Token 无效或已撤销")
	}
	// Issued Agent Tokens contain a hex-encoded random secret. Validate before
	// slicing the SQL lookup prefix, which must never contain a split UTF-8 byte.
	if _, err := hex.DecodeString(strings.TrimPrefix(plaintext, credential.AgentTokenPrefix)); err != nil {
		return db.AgentRuntimeToken{}, httpx.Unauthorized("Agent Token 无效或已撤销")
	}
	tokens, err := s.queries.ListActiveAgentRuntimeTokensByPrefix(ctx, plaintext[:runtimeTokenPrefixLen])
	if err != nil {
		return db.AgentRuntimeToken{}, NewRuntimeAuthenticationUnavailableError(err)
	}
	for _, token := range tokens {
		if credential.VerifyTokenHash(token.TokenHash, plaintext) && hasAnyRuntimeScope(token.Scopes, acceptedScopes...) {
			s.touchRuntimeToken(ctx, token)
			return token, nil
		}
	}
	return db.AgentRuntimeToken{}, httpx.Unauthorized("Agent Token 无效或已撤销")
}

func (s *Service) touchRuntimeToken(ctx context.Context, token db.AgentRuntimeToken) {
	if token.LastUsedAt != nil && time.Since(*token.LastUsedAt) < agentTokenTouchInterval {
		return
	}
	s.RecordRuntimeTokenUse(ctx, token.ID)
}

// RecordRuntimeTokenUse records Agent Token use for the token list. It is
// best-effort: a failed write never rejects a verified token, and a locked
// token row delays the caller by at most agentTokenTouchTimeout.
func (s *Service) RecordRuntimeTokenUse(ctx context.Context, tokenID uuid.UUID) {
	touchCtx, cancel := context.WithTimeout(ctx, agentTokenTouchTimeout)
	defer cancel()
	if err := s.queries.TouchAgentRuntimeToken(touchCtx, tokenID); err != nil && ctx.Err() == nil {
		log.Warn().Err(err).Str("token_id", tokenID.String()).Msg("runtime.RecordRuntimeTokenUse")
	}
}

func hasAnyRuntimeScope(scopes []string, accepted ...string) bool {
	for _, expected := range accepted {
		if hasRuntimeScope(scopes, expected) {
			return true
		}
	}
	return false
}

func hasRuntimeScope(scopes []string, expected string) bool {
	for _, scope := range scopes {
		if scope == expected {
			return true
		}
	}
	return false
}

// callAgentEndpoint 平台代理 HTTP 调用。
//
// 返回四元组：
//   - output: 成功时创作者返回的 output 字段
//   - events: 成功时创作者返回的中间事件
//   - agentErr: 创作者业务错误（HTTP 4xx/5xx 或 body 中 error 非空）
//   - callErr: 网络层错误（超时 / 连接失败 / 读 body 失败）
//
// 任意一个非空都视为本次调用失败。
func (s *Service) callAgentEndpoint(
	ctx context.Context, agent *db.Agent, runID, userID uuid.UUID, req *RunRequest, delegation *Delegation,
) (map[string]interface{}, []AgentEvent, *AgentError, error) {
	conversation := s.conversationContextForRun(ctx, runID)
	metadata, err := s.thirdPartyAgentMetadata(req.Metadata, userID, agent.ID)
	if err != nil {
		return nil, nil, nil, err
	}
	request := AgentRequest{
		Input:        req.Input,
		Metadata:     metadata,
		RunID:        runID.String(),
		A2A:          s.agentA2AContextForRequest(runID, delegation, req),
		Conversation: conversation,
	}
	if delegation != nil {
		request.ParentRunID = delegation.ParentRunID.String()
		request.CallerAgentID = delegation.CallerAgentID.String()
	}
	payload, err := json.Marshal(request)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("marshal request: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, agent.EndpointURL, bytes.NewReader(payload))
	if err != nil {
		return nil, nil, nil, fmt.Errorf("build request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")
	httpReq.Header.Set("User-Agent", "OpenLinker/1.0")
	// Run id stays: the endpoint operator needs it to reconcile and debug.
	// The platform user id does not go out — metadata carries the irreversible
	// principal_scope_id instead.
	httpReq.Header.Set("X-OpenLinker-Run-Id", runID.String())
	httpReq.Header.Set("X-OpenLinker-Timestamp", fmt.Sprintf("%d", time.Now().Unix()))
	if agent.EndpointAuthHeader != nil && *agent.EndpointAuthHeader != "" {
		// 创作者注册时填的预共享 token，平台→endpoint 携带；前端永不返回。
		httpReq.Header.Set("X-OpenLinker-Token", *agent.EndpointAuthHeader)
	}

	resp, err := s.httpClient.Do(httpReq)
	if err != nil {
		return nil, nil, nil, err
	}
	defer resp.Body.Close()

	body, err := readAgentResponseBody(resp.Body)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("read body: %w", err)
	}

	output, events, agentErr, responseShape, uerr := decodeAgentEndpointResponse(body)
	if uerr != nil {
		return nil, nil, &AgentError{
			Code:    "INVALID_RESPONSE",
			Message: "agent endpoint 返回非 JSON: " + truncate(string(body), errMsgMaxLen),
		}, nil
	}

	// HTTP 状态码 >= 400 或 body.error 非空都是失败
	if resp.StatusCode >= 400 || agentErr != nil {
		if agentErr == nil {
			msg := truncate(string(body), errMsgMaxLen)
			agentErr = &AgentError{
				Code:    fmt.Sprintf("HTTP_%d", resp.StatusCode),
				Message: msg,
			}
		}
		return nil, nil, agentErr, nil
	}

	events = prependEndpointResponseEvent(events, agent.ConnectionMode, responseShape, output)
	return output, events, nil, nil
}

func decodeAgentEndpointResponse(body []byte) (map[string]interface{}, []AgentEvent, *AgentError, string, error) {
	var raw interface{}
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, nil, nil, "", err
	}

	var envelope AgentResponse
	if err := json.Unmarshal(body, &envelope); err != nil {
		// Top-level arrays / strings are valid JSON, but not the canonical
		// envelope. Preserve them as output so generic HTTP endpoints are still
		// useful in Playground.
		return map[string]interface{}{"response": raw}, nil, nil, jsonValueShape(raw), nil
	}

	rawMap, ok := raw.(map[string]interface{})
	if !ok {
		return map[string]interface{}{"response": raw}, envelope.Events, envelope.Error, jsonValueShape(raw), nil
	}

	output, shape := normalizeAgentEndpointOutput(rawMap)
	inspectEndpointArtifactWire(body, output, envelope.Events)
	return output, envelope.Events, envelope.Error, shape, nil
}

func normalizeAgentEndpointOutput(raw map[string]interface{}) (map[string]interface{}, string) {
	if raw == nil {
		return map[string]interface{}{}, "empty"
	}
	if value, ok := raw["output"]; ok {
		if value == nil {
			return map[string]interface{}{}, "output_null"
		}
		if output, ok := value.(map[string]interface{}); ok {
			return output, "output_object"
		}
		return map[string]interface{}{"output": value}, "output_value"
	}

	output := make(map[string]interface{}, len(raw))
	for key, value := range raw {
		switch key {
		case "events", "metadata", "cost_usd":
			continue
		case "error":
			if value == nil {
				continue
			}
		}
		output[key] = value
	}
	if len(output) == 0 {
		return map[string]interface{}{}, "empty_object"
	}
	return output, "top_level_object"
}

func jsonValueShape(value interface{}) string {
	switch value.(type) {
	case map[string]interface{}:
		return "top_level_object"
	case []interface{}:
		return "top_level_array"
	case string:
		return "top_level_string"
	case float64:
		return "top_level_number"
	case bool:
		return "top_level_boolean"
	case nil:
		return "top_level_null"
	default:
		return "json_value"
	}
}

func prependEndpointResponseEvent(events []AgentEvent, connectionMode, responseShape string, output map[string]interface{}) []AgentEvent {
	payload := map[string]interface{}{
		"status":          "endpoint_response_received",
		"connection_mode": connectionMode,
		"response_shape":  responseShape,
	}
	if connectionMode == "" {
		payload["connection_mode"] = connectionModeDirectHTTP
	}
	if len(output) > 0 {
		payload["output_keys"] = sortedMapKeys(output, 12)
	}
	return append([]AgentEvent{{
		EventType: "run.status.changed",
		Payload:   payload,
	}}, events...)
}

func sortedMapKeys(value map[string]interface{}, limit int) []string {
	if len(value) == 0 || limit == 0 {
		return nil
	}
	keys := make([]string, 0, len(value))
	for key := range value {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	if limit > 0 && len(keys) > limit {
		keys = keys[:limit]
	}
	return keys
}

type mcpToolCallRequest struct {
	JSONRPC string            `json:"jsonrpc"`
	ID      string            `json:"id"`
	Method  string            `json:"method"`
	Params  mcpToolCallParams `json:"params"`
}

type mcpToolCallParams struct {
	Name      string                 `json:"name"`
	Arguments map[string]interface{} `json:"arguments"`
	Metadata  map[string]interface{} `json:"_meta,omitempty"`
}

type mcpToolCallResponse struct {
	Result map[string]interface{} `json:"result"`
	Error  *mcpToolCallError      `json:"error,omitempty"`
}

type mcpToolCallError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (s *Service) callMCPServer(
	ctx context.Context, agent *db.Agent, runID, userID uuid.UUID, req *RunRequest, delegation *Delegation,
) (map[string]interface{}, []AgentEvent, *AgentError, error) {
	if s.pool != nil {
		var linked bool
		if err := s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM run_mcp_tool_calls WHERE run_id=$1)`, runID).Scan(&linked); err != nil {
			return nil, nil, nil, err
		}
		if linked {
			err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
				if s.interactions != nil {
					if err := s.interactions.ClaimDispatch(ctx, tx, runID, agent.ID, req.Input); err != nil {
						return err
					}
				}
				var parent, parentAgent uuid.UUID
				var ref mcpbinding.Reference
				err := tx.QueryRow(ctx, `SELECT c.parent_run_id,s.agent_id,s.binding_id,s.digest FROM run_mcp_tool_calls c
 JOIN run_mcp_binding_snapshots s ON s.run_id=c.parent_run_id AND s.binding_id=c.binding_id
 JOIN runs p ON p.id=c.parent_run_id AND p.status='running' AND p.active_attempt_id=c.parent_attempt_id
 JOIN run_attempts a ON a.id=c.parent_attempt_id AND a.finished_at IS NULL AND a.accepted_at IS NOT NULL AND a.attempt_deadline_at>clock_timestamp() AND a.lease_expires_at>clock_timestamp()
 WHERE c.run_id=$1 AND NOT EXISTS(SELECT 1 FROM run_cancellations x WHERE x.run_id=p.id) FOR SHARE OF p`, runID).Scan(&parent, &parentAgent, &ref.BindingID, &ref.Digest)
				if err != nil {
					return err
				}
				if err = mcpbinding.Authorize(ctx, tx, parent, parentAgent, agent.ID, ref, s.cfg.EffectiveRuntimeMasterSecret()); err != nil {
					return err
				}
				target, err := s.queries.WithTx(tx).GetAgentRunTargetByID(ctx, agent.ID)
				if err != nil {
					return err
				}
				if _, err = validateRunTargetApplicationInput(target, req.Input); err != nil {
					return err
				}
				agent = &target.Agent
				return nil
			})
			if err != nil {
				return nil, nil, &AgentError{Code: "MCP_TOOL_ACCESS_REVOKED", Message: "Tool access has changed or the parent execution has ended. Ask the Agent owner to review its tools."}, nil
			}
		}
	}

	var toolName string
	if agent.MCPToolName != nil {
		toolName = strings.TrimSpace(*agent.MCPToolName)
	}
	if toolName == "" {
		return nil, nil, &AgentError{Code: "MCP_TOOL_MISSING", Message: "Agent 未配置 MCP tool"}, nil
	}

	metadata, err := s.thirdPartyAgentMetadata(req.Metadata, userID, agent.ID)
	if err != nil {
		return nil, nil, nil, err
	}
	// Set after the caller's metadata so these stay authoritative, and carry no
	// platform user id — principal_scope_id already identifies the caller.
	metadata["run_id"] = runID.String()
	metadata["platform"] = "openlinker"
	if delegation != nil {
		metadata["parent_run_id"] = delegation.ParentRunID.String()
		metadata["caller_agent_id"] = delegation.CallerAgentID.String()
	}
	metadata["a2a"] = agentA2AContextMap(s.agentA2AContextForRequest(runID, delegation, req))
	if conversation := s.conversationContextForRun(ctx, runID); conversation != nil {
		metadata["conversation"] = conversation
	}
	// Arguments and the authoritative _meta above are identical for every
	// transport; only how they reach the server differs.
	if transport := mcpclient.NormalizeTransport(agent.MCPTransport); transport != mcpclient.TransportLegacyJSON {
		return s.callMCPServerSession(ctx, agent, transport, runID, mcpToolCallParams{
			Name:      toolName,
			Arguments: req.Input,
			Metadata:  metadata,
		})
	}
	payload, err := json.Marshal(mcpToolCallRequest{
		JSONRPC: "2.0",
		ID:      runID.String(),
		Method:  "tools/call",
		Params: mcpToolCallParams{
			Name:      toolName,
			Arguments: req.Input,
			Metadata:  metadata,
		},
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("marshal mcp request: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, agent.EndpointURL, bytes.NewReader(payload))
	if err != nil {
		return nil, nil, nil, fmt.Errorf("build mcp request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")
	httpReq.Header.Set("User-Agent", "OpenLinker/1.0")
	httpReq.Header.Set("X-OpenLinker-Run-Id", runID.String())
	httpReq.Header.Set("X-OpenLinker-Timestamp", fmt.Sprintf("%d", time.Now().Unix()))
	customHeaderName := mcpAuthHeaderName(agent)
	if agent.EndpointAuthHeader != nil && *agent.EndpointAuthHeader != "" {
		auth := strings.TrimSpace(*agent.EndpointAuthHeader)
		if customHeaderName != "" {
			httpReq.Header.Set(customHeaderName, auth)
		} else if strings.HasPrefix(strings.ToLower(auth), "bearer ") {
			httpReq.Header.Set("Authorization", auth)
		} else {
			httpReq.Header.Set("X-OpenLinker-Token", auth)
		}
	}

	client := s.httpClient
	if customHeaderName != "" {
		// The fixed cross-origin strip list does not know a custom header,
		// so a redirect to another origin is refused instead.
		client = s.sameOriginEndpointClient()
	}
	resp, err := client.Do(httpReq)
	if err != nil {
		return nil, nil, nil, err
	}
	defer resp.Body.Close()

	body, err := readAgentResponseBody(resp.Body)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("read mcp body: %w", err)
	}

	var mr mcpToolCallResponse
	if uerr := json.Unmarshal(body, &mr); uerr != nil {
		return nil, nil, &AgentError{
			Code:    "INVALID_MCP_RESPONSE",
			Message: "MCP endpoint 返回非 JSON-RPC: " + truncate(string(body), errMsgMaxLen),
		}, nil
	}
	if resp.StatusCode >= 400 || mr.Error != nil {
		if mr.Error == nil {
			return nil, nil, &AgentError{
				Code:    fmt.Sprintf("HTTP_%d", resp.StatusCode),
				Message: truncate(string(body), errMsgMaxLen),
			}, nil
		}
		return nil, nil, &AgentError{
			Code:    fmt.Sprintf("MCP_%d", mr.Error.Code),
			Message: truncate(mr.Error.Message, errMsgMaxLen),
		}, nil
	}
	if mr.Result == nil {
		return nil, nil, &AgentError{Code: "INVALID_MCP_RESPONSE", Message: "MCP endpoint returned no tool result"}, nil
	}
	if failed, _ := mr.Result["isError"].(bool); failed {
		return nil, nil, &AgentError{Code: "MCP_TOOL_FAILED", Message: "MCP tool reported an execution error"}, nil
	}
	return normalizeMCPResult(mr.Result), nil, nil, nil
}

// mcpAuthHeaderName is the owner-chosen credential header of an mcp_server
// Agent, or "" for the default Bearer / X-OpenLinker-Token routing.
func mcpAuthHeaderName(agent *db.Agent) string {
	if agent.EndpointAuthHeaderName == nil {
		return ""
	}
	return strings.TrimSpace(*agent.EndpointAuthHeaderName)
}

func (s *Service) allowLocalHTTPEndpoints() bool {
	return s.cfg != nil && s.cfg.AllowLocalHTTPEndpoints
}

// sameOriginEndpointClient shares the endpoint transport and timeout but
// refuses cross-origin redirects.
func (s *Service) sameOriginEndpointClient() *http.Client {
	return &http.Client{
		Transport:     s.httpClient.Transport,
		Timeout:       s.httpClient.Timeout,
		CheckRedirect: endpointurl.SameOriginRedirectPolicy(s.allowLocalHTTPEndpoints()),
	}
}

// callMCPServerSession calls an mcp_server Agent over Streamable HTTP or
// legacy HTTP+SSE in a session of its own. Results are interpreted exactly as
// for legacy_json; transport and protocol failures map onto the same error
// codes where one exists.
func (s *Service) callMCPServerSession(
	ctx context.Context, agent *db.Agent, transport string, runID uuid.UUID, params mcpToolCallParams,
) (map[string]interface{}, []AgentEvent, *AgentError, error) {
	header := http.Header{}
	header.Set("User-Agent", "OpenLinker/1.0")
	header.Set("X-OpenLinker-Run-Id", runID.String())
	header.Set("X-OpenLinker-Timestamp", fmt.Sprintf("%d", time.Now().Unix()))
	credential := ""
	if agent.EndpointAuthHeader != nil {
		credential = *agent.EndpointAuthHeader
	}
	if name, value, ok := mcpclient.CredentialHeader(credential, agent.EndpointAuthHeaderName); ok {
		header.Set(name, value)
	}
	totalTimeout := s.httpClient.Timeout
	if totalTimeout <= 0 {
		totalTimeout = 60 * time.Second
	}
	result, err := mcpclient.CallTool(ctx, mcpclient.Config{
		Transport:      transport,
		EndpointURL:    agent.EndpointURL,
		Header:         header,
		HTTPClient:     mcpclient.NewHTTPClient(s.httpClient, s.allowLocalHTTPEndpoints()),
		AllowLocalHTTP: s.allowLocalHTTPEndpoints(),
		Limits: mcpclient.Limits{
			TotalTimeout:   totalTimeout,
			MaxEventBytes:  maxAgentResponseBodyBytes,
			MaxStreamBytes: 2 * maxAgentResponseBodyBytes,
		},
	}, runID.String(), params)
	if err != nil {
		if agentErr := mcpSessionAgentError(err, credential); agentErr != nil {
			return nil, nil, agentErr, nil
		}
		return nil, nil, nil, err
	}
	if failed, _ := result["isError"].(bool); failed {
		return nil, nil, &AgentError{Code: "MCP_TOOL_FAILED", Message: "MCP tool reported an execution error"}, nil
	}
	return normalizeMCPResult(result), nil, nil, nil
}

// mcpSessionAgentError maps answers from the MCP endpoint to Agent errors.
// Network failures, refused redirects and cancellation stay call errors, as
// they are for legacy_json. Response bodies are never quoted, and the one
// server-written text kept, a JSON-RPC error message, has the endpoint
// credential redacted: an endpoint can reflect the headers it received, and
// Run errors reach callers who must not learn the owner's credential.
func mcpSessionAgentError(err error, credential string) *AgentError {
	var status *mcpclient.HTTPStatusError
	var rpc *mcpclient.RPCError
	var protocol *mcpclient.ProtocolError
	switch {
	case errors.As(err, &status):
		return &AgentError{
			Code:    fmt.Sprintf("HTTP_%d", status.StatusCode),
			Message: fmt.Sprintf("MCP endpoint returned HTTP %d during %s", status.StatusCode, status.Stage),
		}
	case errors.As(err, &rpc):
		return &AgentError{Code: fmt.Sprintf("MCP_%d", rpc.Code), Message: truncate(redactCredential(rpc.Message, credential), errMsgMaxLen)}
	case errors.As(err, &protocol):
		return &AgentError{Code: "INVALID_MCP_RESPONSE", Message: truncate("MCP endpoint "+protocol.Stage+": "+protocol.Message, errMsgMaxLen)}
	case errors.Is(err, mcpclient.ErrEndpointRejected):
		return &AgentError{Code: "MCP_ENDPOINT_REJECTED", Message: "MCP endpoint event pointed outside the endpoint origin or failed the outbound endpoint policy"}
	default:
		return nil
	}
}

// redactCredential removes the endpoint credential, and its token without an
// authentication scheme such as "Bearer ", from text an endpoint wrote.
func redactCredential(text, credential string) string {
	credential = strings.TrimSpace(credential)
	if credential == "" {
		return text
	}
	secrets := []string{credential}
	if fields := strings.Fields(credential); len(fields) > 1 {
		secrets = append(secrets, fields[len(fields)-1])
	}
	// Every nonempty secret is removed, however short: a short credential
	// is still the owner's credential. Over-redacting an error is harmless.
	for _, secret := range secrets {
		if secret == "" {
			continue
		}
		text = strings.ReplaceAll(text, secret, "[redacted]")
	}
	return text
}

func readAgentResponseBody(r io.Reader) ([]byte, error) {
	body, err := io.ReadAll(io.LimitReader(r, maxAgentResponseBodyBytes+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxAgentResponseBodyBytes {
		return nil, fmt.Errorf("response body exceeds %d bytes", maxAgentResponseBodyBytes)
	}
	return body, nil
}

func normalizeMCPResult(result map[string]interface{}) map[string]interface{} {
	if result == nil {
		return map[string]interface{}{}
	}
	if output, ok := result["output"].(map[string]interface{}); ok {
		return output
	}
	if structured, ok := result["structuredContent"].(map[string]interface{}); ok {
		return structured
	}
	return map[string]interface{}{"mcp_result": result}
}

// DryRun 让创作者侧 endpoint 跑一次「不计费、不写 runs」的探活调用。
//
// 用于 Agent 接入和测评，返回给定输入的输出或错误信息。
// HTTP/MCP 直接命中 endpoint，随机 runID 仅为响应头标识，不写 DB。
// Runtime Worker 则需要创建持久化 Run，通过正常
// 调度通道执行并等待终态；调用者取消或诊断超时时取消该 Run。
//
// 返回 (output, errMsg)：errMsg 为空字符串时表示成功。
func (s *Service) DryRun(
	ctx context.Context,
	agent *db.Agent,
	input map[string]interface{},
) (map[string]interface{}, string) {
	if agent.ConnectionMode == connectionModeRuntime {
		return s.dryRunRuntime(ctx, agent, input)
	}
	runID := uuid.New()
	userID := uuid.New()
	output, _, agentErr, callErr := s.callAgent(ctx, agent, runID, userID, &RunRequest{
		Input: input,
	}, nil)
	if callErr != nil {
		return nil, "endpoint 调用失败: " + truncate(callErr.Error(), errMsgMaxLen)
	}
	if agentErr != nil {
		return nil, agentErr.Code + ": " + agentErr.Message
	}
	return output, ""
}

type runArtifactDraft struct {
	SourceArtifactID string
	ArtifactType     string
	Title            string
	Content          map[string]interface{}
	Visibility       string
	MimeType         string
	FileURI          string
	FileName         string
	FileSHA256       string
	FileSizeBytes    *int64
	Fallback         bool
}

type runArtifactDeltaDraft struct {
	SourceArtifactID string
	ArtifactType     string
	Title            string
	Visibility       string
	MimeType         string
	FileURI          string
	FileName         string
	FileSHA256       string
	FileSizeBytes    *int64
	Append           bool
	LastChunk        bool
	Parts            []interface{}
	Payload          map[string]interface{}
}

func createRunArtifacts(ctx context.Context, q *db.Queries, runID uuid.UUID, output map[string]interface{}) error {
	artifacts := runArtifactsFromOutput(output)
	seenSourceIDs := make(map[string]struct{})
	for _, artifact := range artifacts {
		if artifact.SourceArtifactID == "" {
			continue
		}
		if _, duplicate := seenSourceIDs[artifact.SourceArtifactID]; duplicate {
			return fmt.Errorf("duplicate result artifact_id %q", artifact.SourceArtifactID)
		}
		seenSourceIDs[artifact.SourceArtifactID] = struct{}{}
	}
	for _, artifact := range artifacts {
		if artifact.Fallback {
			// A streamed artifact is already the durable output. Do not add a
			// second generic "Agent output" record merely because the final Result
			// has no explicit artifact list.
			existing, err := q.HasRunArtifactsByRun(ctx, runID)
			if err != nil {
				return err
			}
			if existing {
				continue
			}
		}
		raw, err := json.Marshal(artifact.Content)
		if err != nil {
			return err
		}
		var sourceArtifactID *string
		if artifact.SourceArtifactID != "" {
			// The stable source identity lets a final Result replace the snapshot
			// projected from run.artifact.delta while retaining its chunk history.
			sourceID := artifact.SourceArtifactID
			sourceArtifactID = &sourceID
		}
		if _, err := q.CreateRunArtifact(ctx, db.CreateRunArtifactParams{
			RunID:            runID,
			ArtifactType:     artifact.ArtifactType,
			Title:            artifact.Title,
			Content:          raw,
			Visibility:       artifact.Visibility,
			SourceArtifactID: sourceArtifactID,
			MimeType:         stringPtrOrNil(artifact.MimeType),
			FileUri:          stringPtrOrNil(artifact.FileURI),
			FileName:         stringPtrOrNil(artifact.FileName),
			FileSha256:       stringPtrOrNil(artifact.FileSHA256),
			FileSizeBytes:    artifact.FileSizeBytes,
		}); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) recordArtifactDeltaBestEffort(ctx context.Context, identity RuntimeAttemptIdentity, eventSequence *int32, payload map[string]interface{}) {
	runID := identity.RunID
	if err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, "SELECT 1 FROM runs WHERE id=$1 AND active_attempt_id=$2 AND status='running' FOR UPDATE", runID, identity.AttemptID)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		return s.upsertRunArtifactDelta(ctx, s.queries.WithTx(tx), runID, eventSequence, payload)
	}); err != nil {
		log.Error().Err(err).Str("run_id", runID.String()).Msg("runtime.recordArtifactDeltaBestEffort")
	}
}

func (s *Service) upsertRunArtifactDelta(ctx context.Context, q *db.Queries, runID uuid.UUID, eventSequence *int32, payload map[string]interface{}) error {
	draft := artifactDeltaDraftFromPayload(payload)
	artifact, err := q.GetRunArtifactBySourceID(ctx, db.GetRunArtifactBySourceIDParams{
		RunID:            runID,
		SourceArtifactID: draft.SourceArtifactID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		emptyContent, marshalErr := json.Marshal(map[string]interface{}{
			"artifact_id": draft.SourceArtifactID,
			"streamed":    true,
			"complete":    false,
			"parts":       []interface{}{},
			"chunks":      []interface{}{},
		})
		if marshalErr != nil {
			return marshalErr
		}
		artifact, err = q.CreateRunArtifact(ctx, db.CreateRunArtifactParams{
			RunID:            runID,
			ArtifactType:     draft.ArtifactType,
			Title:            draft.Title,
			Content:          emptyContent,
			Visibility:       draft.Visibility,
			SourceArtifactID: stringPtrOrNil(draft.SourceArtifactID),
			MimeType:         stringPtrOrNil(draft.MimeType),
			FileUri:          stringPtrOrNil(draft.FileURI),
			FileName:         stringPtrOrNil(draft.FileName),
			FileSha256:       stringPtrOrNil(draft.FileSHA256),
			FileSizeBytes:    draft.FileSizeBytes,
		})
	}
	if err != nil {
		return err
	}

	partsJSON, err := json.Marshal(draft.Parts)
	if err != nil {
		return err
	}
	payloadJSON, err := json.Marshal(draft.Payload)
	if err != nil {
		return err
	}
	partsSHA := sha256Hex(partsJSON)
	payloadSHA := sha256Hex(payloadJSON)
	declaredSHA, checksumStatus := artifactChunkChecksum(draft.Payload, partsSHA)
	chunkID := draft.SourceArtifactID
	if chunkID == "" {
		chunkID = artifact.ID.String()
	}
	chunk, err := q.CreateRunArtifactChunk(ctx, db.CreateRunArtifactChunkParams{
		RunID:            runID,
		RunArtifactID:    artifact.ID,
		SourceArtifactID: chunkID,
		EventSequence:    eventSequence,
		Append:           draft.Append,
		LastChunk:        draft.LastChunk,
		Parts:            partsJSON,
		Payload:          payloadJSON,
		PartsSha256:      &partsSHA,
		PayloadSha256:    &payloadSHA,
		DeclaredSha256:   stringPtrOrNil(declaredSHA),
		ChecksumStatus:   checksumStatus,
	})
	if err != nil {
		return err
	}

	content := map[string]interface{}{}
	if len(artifact.Content) > 0 {
		_ = json.Unmarshal(artifact.Content, &content)
	}
	content = mergeArtifactDeltaContent(content, draft, chunk)
	contentJSON, err := json.Marshal(content)
	if err != nil {
		return err
	}
	_, err = q.UpdateRunArtifactContent(ctx, db.UpdateRunArtifactContentParams{
		ID:            artifact.ID,
		RunID:         runID,
		ArtifactType:  draft.ArtifactType,
		Title:         draft.Title,
		Content:       contentJSON,
		Visibility:    draft.Visibility,
		MimeType:      stringPtrOrNil(draft.MimeType),
		FileUri:       stringPtrOrNil(draft.FileURI),
		FileName:      stringPtrOrNil(draft.FileName),
		FileSha256:    stringPtrOrNil(draft.FileSHA256),
		FileSizeBytes: draft.FileSizeBytes,
	})
	return err
}

func runArtifactsFromOutput(output map[string]interface{}) []runArtifactDraft {
	if output == nil {
		output = map[string]interface{}{}
	}
	if raw, ok := output["artifacts"].([]interface{}); ok && len(raw) > 0 {
		items := make([]runArtifactDraft, 0, len(raw))
		for i, item := range raw {
			if m, ok := item.(map[string]interface{}); ok {
				items = append(items, artifactDraftFromMap(m, fmt.Sprintf("Artifact %d", i+1)))
			} else {
				items = append(items, runArtifactDraft{
					ArtifactType: "data",
					Title:        fmt.Sprintf("Artifact %d", i+1),
					Content:      map[string]interface{}{"value": item},
					Visibility:   "private",
				})
			}
		}
		return items
	}
	if raw, ok := output["artifact"].(map[string]interface{}); ok {
		return []runArtifactDraft{artifactDraftFromMap(raw, "Agent 产物")}
	}
	return []runArtifactDraft{{
		ArtifactType: "json",
		Title:        "Agent 输出",
		Content:      output,
		Visibility:   "private",
		Fallback:     true,
	}}
}

func artifactDraftFromMap(raw map[string]interface{}, fallbackTitle string) runArtifactDraft {
	sourceID := coalesceArtifactString(raw, "artifact_id", "")
	if sourceID == "" {
		sourceID = coalesceArtifactString(raw, "source_artifact_id", "")
	}
	if sourceID == "" {
		sourceID = coalesceArtifactString(raw, "id", "")
	}
	if sourceID != "" {
		sourceID = normalizeArtifactSourceID(sourceID)
	}
	title := normalizeArtifactTitle(coalesceArtifactString(raw, "title", fallbackTitle))
	artifactType := coalesceArtifactString(raw, "artifact_type", "")
	if artifactType == "" {
		artifactType = coalesceArtifactString(raw, "type", "json")
	}
	if !validArtifactType(artifactType) {
		artifactType = "json"
	}
	visibility := coalesceArtifactString(raw, "visibility", "private")
	if !validArtifactVisibility(visibility) {
		visibility = "private"
	}
	content := map[string]interface{}{}
	text, shape := artifactBody(raw, false)
	if artifactType == "text" {
		sourceID = artifactStableKey(raw)
	}
	if explicitTextArtifact(raw) && shape == "ok" {
		content["text"] = text
	} else if v, ok := raw["content"].(map[string]interface{}); ok {
		content = v
	} else if v, ok := raw["data"].(map[string]interface{}); ok {
		content = v
	} else {
		for k, v := range raw {
			content[k] = v
		}
	}
	meta := artifactFileMetadataFromMap(raw)
	if meta.FileURI == "" {
		meta = mergeArtifactFileMetadata(meta, artifactFileMetadataFromMap(content))
	}
	if artifactType == "file" {
		if meta.FileURI != "" {
			content["file_uri"] = meta.FileURI
		}
		if meta.FileName != "" {
			content["file_name"] = meta.FileName
		}
		if meta.MimeType != "" {
			content["mime_type"] = meta.MimeType
		}
		if meta.FileSHA256 != "" {
			content["file_sha256"] = meta.FileSHA256
		}
		if meta.FileSizeBytes != nil {
			content["file_size_bytes"] = *meta.FileSizeBytes
		}
	}
	return runArtifactDraft{
		SourceArtifactID: sourceID,
		ArtifactType:     artifactType,
		Title:            title,
		Content:          content,
		Visibility:       visibility,
		MimeType:         meta.MimeType,
		FileURI:          meta.FileURI,
		FileName:         meta.FileName,
		FileSHA256:       meta.FileSHA256,
		FileSizeBytes:    meta.FileSizeBytes,
	}
}

func artifactDeltaDraftFromPayload(payload map[string]interface{}) runArtifactDeltaDraft {
	if payload == nil {
		payload = map[string]interface{}{}
	}
	sourceID := coalesceArtifactString(payload, "artifact_id", "")
	if sourceID == "" {
		sourceID = coalesceArtifactString(payload, "source_artifact_id", "")
	}
	if sourceID == "" {
		sourceID = coalesceArtifactString(payload, "id", "default")
	}
	artifactType := coalesceArtifactString(payload, "artifact_type", "")
	if artifactType == "" {
		artifactType = coalesceArtifactString(payload, "type", "data")
	}
	if !validArtifactType(artifactType) {
		artifactType = "data"
	}
	visibility := coalesceArtifactString(payload, "visibility", "private")
	if !validArtifactVisibility(visibility) {
		visibility = "private"
	}
	appendChunk := true
	if raw, ok := payload["append"].(bool); ok {
		appendChunk = raw
	}
	lastChunk := false
	if raw, ok := payload["last_chunk"].(bool); ok {
		lastChunk = raw
	}
	title := coalesceArtifactString(payload, "title", "")
	if title == "" {
		title = "Artifact " + normalizeArtifactSourceID(sourceID)
	}
	parts := artifactDeltaPartsFromPayload(payload)
	meta := artifactFileMetadataFromMap(payload)
	if meta.FileURI == "" {
		meta = mergeArtifactFileMetadata(meta, artifactFileMetadataFromParts(parts))
	}
	if artifactType == "data" && meta.FileURI != "" {
		artifactType = "file"
	}
	sourceID = normalizeArtifactSourceID(sourceID)
	if artifactType == "text" {
		sourceID = artifactStableKey(payload)
	}
	return runArtifactDeltaDraft{
		SourceArtifactID: sourceID,
		ArtifactType:     artifactType,
		Title:            normalizeArtifactTitle(title),
		Visibility:       visibility,
		MimeType:         meta.MimeType,
		FileURI:          meta.FileURI,
		FileName:         meta.FileName,
		FileSHA256:       meta.FileSHA256,
		FileSizeBytes:    meta.FileSizeBytes,
		Append:           appendChunk,
		LastChunk:        lastChunk,
		Parts:            parts,
		Payload:          payload,
	}
}

func artifactDeltaPartsFromPayload(payload map[string]interface{}) []interface{} {
	if raw, ok := payload["parts"].([]interface{}); ok && len(raw) > 0 {
		return raw
	}
	if explicitTextArtifact(payload) {
		if text, shape := artifactBody(payload, true); shape == "ok" {
			return []interface{}{map[string]interface{}{"type": "text", "text": text}}
		}
	}
	for _, key := range []string{"text", "content", "message"} {
		if raw, ok := payload[key]; ok && raw != nil {
			if s, ok := raw.(string); ok {
				return []interface{}{map[string]interface{}{"type": "text", "text": s}}
			}
			return []interface{}{map[string]interface{}{"type": "data", "data": raw}}
		}
	}
	if raw, ok := payload["data"]; ok && raw != nil {
		return []interface{}{map[string]interface{}{"type": "data", "data": raw}}
	}
	return []interface{}{map[string]interface{}{"type": "data", "data": payload}}
}

func mergeArtifactDeltaContent(content map[string]interface{}, draft runArtifactDeltaDraft, chunk db.RunArtifactChunk) map[string]interface{} {
	if content == nil {
		content = map[string]interface{}{}
	}
	content["artifact_id"] = draft.SourceArtifactID
	content["streamed"] = true
	content["complete"] = draft.LastChunk
	content["last_chunk_index"] = chunk.ChunkIndex

	parts := interfaceSliceFromAny(content["parts"])
	chunks := interfaceSliceFromAny(content["chunks"])
	if !draft.Append {
		parts = []interface{}{}
		chunks = []interface{}{}
	}
	parts = append(parts, draft.Parts...)

	chunkItem := map[string]interface{}{
		"index":           chunk.ChunkIndex,
		"append":          draft.Append,
		"last_chunk":      draft.LastChunk,
		"parts":           draft.Parts,
		"checksum_status": chunk.ChecksumStatus,
	}
	if chunk.PartsSha256 != nil {
		chunkItem["parts_sha256"] = *chunk.PartsSha256
	}
	if chunk.PayloadSha256 != nil {
		chunkItem["payload_sha256"] = *chunk.PayloadSha256
	}
	if chunk.DeclaredSha256 != nil {
		chunkItem["declared_sha256"] = *chunk.DeclaredSha256
	}
	if chunk.EventSequence != nil {
		chunkItem["event_sequence"] = *chunk.EventSequence
	}
	chunks = append(chunks, chunkItem)
	content["parts"] = parts
	content["chunks"] = chunks
	if text := artifactTextFromParts(parts); text != "" || draft.ArtifactType == "text" {
		content["text"] = text
	}
	if draft.MimeType != "" {
		content["mime_type"] = draft.MimeType
	}
	if draft.FileURI != "" {
		content["file_uri"] = draft.FileURI
	}
	if draft.FileName != "" {
		content["file_name"] = draft.FileName
	}
	if draft.FileSHA256 != "" {
		content["file_sha256"] = draft.FileSHA256
	}
	if draft.FileSizeBytes != nil {
		content["file_size_bytes"] = *draft.FileSizeBytes
	}
	if chunk.PartsSha256 != nil {
		content["last_parts_sha256"] = *chunk.PartsSha256
	}
	content["last_checksum_status"] = chunk.ChecksumStatus
	return content
}

func interfaceSliceFromAny(raw interface{}) []interface{} {
	if raw == nil {
		return []interface{}{}
	}
	if items, ok := raw.([]interface{}); ok {
		return items
	}
	return []interface{}{raw}
}

func artifactTextFromParts(parts []interface{}) string {
	var b strings.Builder
	for _, part := range parts {
		switch v := part.(type) {
		case string:
			b.WriteString(v)
		case map[string]interface{}:
			if text, ok := v["text"].(string); ok {
				b.WriteString(text)
			}
		}
	}
	return b.String()
}

func artifactChunkChecksum(payload map[string]interface{}, partsSHA string) (string, string) {
	raw := firstArtifactString(payload, "parts_sha256", "partsSha256", "chunk_sha256", "chunkSha256", "chunk_parts_sha256", "chunkPartsSha256")
	if raw == "" {
		return "", "not_provided"
	}
	declared := normalizeSHA256(raw)
	if declared == "" {
		return "", "invalid"
	}
	if declared == partsSHA {
		return declared, "verified"
	}
	return declared, "mismatch"
}

func sha256Hex(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

type artifactFileMetadata struct {
	MimeType      string
	FileURI       string
	FileName      string
	FileSHA256    string
	FileSizeBytes *int64
}

func artifactFileMetadataFromMap(raw map[string]interface{}) artifactFileMetadata {
	if raw == nil {
		return artifactFileMetadata{}
	}
	meta := artifactFileMetadata{
		MimeType:   normalizeArtifactMetadataString(firstArtifactString(raw, "mime_type", "mimeType", "content_type", "contentType"), maxArtifactMimeTypeLen),
		FileURI:    normalizeArtifactMetadataString(firstArtifactString(raw, "file_uri", "fileUri", "uri", "url"), maxArtifactFileURILen),
		FileName:   normalizeArtifactMetadataString(firstArtifactString(raw, "file_name", "fileName", "name", "filename"), maxArtifactFileNameLen),
		FileSHA256: normalizeSHA256(firstArtifactString(raw, "file_sha256", "fileSha256", "sha256", "checksum")),
	}
	if size, ok := firstArtifactInt64(raw, "file_size_bytes", "fileSizeBytes", "size_bytes", "sizeBytes", "size"); ok {
		meta.FileSizeBytes = &size
	}
	for _, key := range []string{"file", "file_ref", "fileRef", "binary", "bytes"} {
		if nested, ok := raw[key].(map[string]interface{}); ok {
			meta = mergeArtifactFileMetadata(meta, artifactFileMetadataFromMap(nested))
		}
	}
	return meta
}

func artifactFileMetadataFromParts(parts []interface{}) artifactFileMetadata {
	var meta artifactFileMetadata
	for _, part := range parts {
		m, ok := part.(map[string]interface{})
		if !ok {
			continue
		}
		if file, ok := m["file"].(map[string]interface{}); ok {
			meta = mergeArtifactFileMetadata(meta, artifactFileMetadataFromMap(file))
		}
		meta = mergeArtifactFileMetadata(meta, artifactFileMetadataFromMap(m))
	}
	return meta
}

func mergeArtifactFileMetadata(base, next artifactFileMetadata) artifactFileMetadata {
	if base.MimeType == "" {
		base.MimeType = next.MimeType
	}
	if base.FileURI == "" {
		base.FileURI = next.FileURI
	}
	if base.FileName == "" {
		base.FileName = next.FileName
	}
	if base.FileSHA256 == "" {
		base.FileSHA256 = next.FileSHA256
	}
	if base.FileSizeBytes == nil {
		base.FileSizeBytes = next.FileSizeBytes
	}
	return base
}

func firstArtifactString(raw map[string]interface{}, keys ...string) string {
	for _, key := range keys {
		if value, ok := raw[key].(string); ok && strings.TrimSpace(value) != "" {
			return normalizeArtifactMetadataString(value, maxArtifactFileURILen)
		}
	}
	return ""
}

func firstArtifactInt64(raw map[string]interface{}, keys ...string) (int64, bool) {
	for _, key := range keys {
		switch value := raw[key].(type) {
		case int64:
			if value >= 0 {
				return value, true
			}
		case int:
			if value >= 0 {
				return int64(value), true
			}
		case int32:
			if value >= 0 {
				return int64(value), true
			}
		case float64:
			if value >= 0 {
				return int64(value), true
			}
		case float32:
			if value >= 0 {
				return int64(value), true
			}
		}
	}
	return 0, false
}

func normalizeSHA256(value string) string {
	value = strings.TrimSpace(value)
	if len(value) != 64 {
		return ""
	}
	for _, r := range value {
		if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f') || (r >= 'A' && r <= 'F')) {
			return ""
		}
	}
	return strings.ToLower(value)
}

func normalizeArtifactMetadataString(value string, max int) string {
	value = strings.TrimSpace(value)
	runes := []rune(value)
	if len(runes) > max {
		return string(runes[:max])
	}
	return value
}

func normalizeArtifactSourceID(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		value = "default"
	}
	runes := []rune(value)
	if len(runes) > maxArtifactSourceIDLen {
		return string(runes[:maxArtifactSourceIDLen])
	}
	return value
}

func normalizeArtifactTitle(title string) string {
	title = strings.TrimSpace(title)
	if title == "" {
		title = "Agent 产物"
	}
	runes := []rune(title)
	if len(runes) > maxArtifactTitleLen {
		return string(runes[:maxArtifactTitleLen])
	}
	return title
}

func coalesceArtifactString(m map[string]interface{}, key, fallback string) string {
	if v, ok := m[key].(string); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return fallback
}

func validArtifactType(v string) bool {
	switch v {
	case "json", "text", "file", "data":
		return true
	default:
		return false
	}
}

func validArtifactVisibility(v string) bool {
	switch v {
	case "private", "shared", "public_example":
		return true
	default:
		return false
	}
}

func (s *Service) triggerTaskCallbackEvent(event *db.RunEvent) {
	if s.taskCallbackSvc == nil || event == nil {
		return
	}
	go func(e db.RunEvent) {
		bgCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := s.taskCallbackSvc.EnqueueRunEvent(bgCtx, e); err != nil {
			log.Error().Err(err).Str("event_id", e.ID.String()).Str("run_id", e.RunID.String()).
				Msg("runtime.triggerTaskCallbackEvent: EnqueueRunEvent")
		}
	}(*event)
}

// runToResponse 把 db.Run 转成 RunResponse（GetRun 用）。
//
// 失败的 run 也展示原始 cost_cents=0 还是 cost_cents=原值由产品决定；
// 这里取保守做法：失败时 CostCents = 0（已退款），与同步响应一致。
func runToResponse(r *db.Run) *RunResponse {
	resp := &RunResponse{
		RunID:                r.ID.String(),
		AgentID:              r.AgentID.String(),
		Status:               r.Status,
		StartedAt:            r.StartedAt,
		FinishedAt:           r.FinishedAt,
		Source:               r.Source,
		RuntimeContractID:    r.RuntimeContractID,
		DispatchState:        r.DispatchState,
		AttemptCount:         r.AttemptCount,
		MaxAttempts:          r.MaxAttempts,
		NextAttemptAt:        r.NextAttemptAt,
		LatestAttemptID:      uuidPtrString(r.LatestAttemptID),
		ActiveAttemptID:      uuidPtrString(r.ActiveAttemptID),
		CancelState:          stringPtrValue(r.CancelState),
		CancelRequestedAt:    r.CancelRequestedAt,
		CancelAcknowledgedAt: r.CancelAcknowledgedAt,
		CancelReason:         stringPtrValue(r.CancelReason),
		DeadLetteredAt:       r.DeadLetteredAt,
		ReplayOfRunID:        uuidPtrString(r.ReplayOfRunID),
		AgentConnectionMode:  stringPtrValue(r.ConnectionModeSnapshot),
	}
	if len(r.Input) > 0 {
		var in map[string]interface{}
		if err := json.Unmarshal(r.Input, &in); err == nil {
			resp.Input = in
		}
	}
	if r.DurationMs != nil {
		resp.DurationMs = *r.DurationMs
	}
	switch r.Status {
	case "success":
		resp.CostCents = r.CostCents
		if len(r.Output) > 0 {
			var out map[string]interface{}
			if err := json.Unmarshal(r.Output, &out); err == nil {
				resp.Output = out
			}
		}
	case "failed", "timeout", "canceled":
		// 已退款
		resp.CostCents = 0
		if r.ErrorCode != nil {
			resp.ErrorCode = *r.ErrorCode
		}
		if r.ErrorMessage != nil {
			resp.ErrorMsg = *r.ErrorMessage
		}
	default:
		// running（极少看到，因为同步返回；防御性兼容）
		resp.CostCents = r.CostCents
	}
	decorateNextAction(resp)
	return resp
}

func uuidPtrString(value *uuid.UUID) string {
	if value == nil {
		return ""
	}
	return value.String()
}

func runArtifactToResponse(a db.RunArtifact) RunArtifactResponse {
	content := map[string]interface{}{}
	if len(a.Content) > 0 {
		if err := json.Unmarshal(a.Content, &content); err != nil {
			content = map[string]interface{}{"raw": string(a.Content)}
		}
	}
	return RunArtifactResponse{
		ID:               a.ID.String(),
		RunID:            a.RunID.String(),
		ArtifactType:     a.ArtifactType,
		Title:            a.Title,
		Content:          content,
		Visibility:       a.Visibility,
		SourceArtifactID: stringPtrValue(a.SourceArtifactID),
		MimeType:         stringPtrValue(a.MimeType),
		FileURI:          stringPtrValue(a.FileUri),
		FileName:         stringPtrValue(a.FileName),
		FileSHA256:       stringPtrValue(a.FileSha256),
		FileSizeBytes:    a.FileSizeBytes,
		CreatedAt:        a.CreatedAt,
	}
}

func runMessageToResponse(m db.RunMessage) RunMessageResponse {
	payload := map[string]interface{}{}
	if len(m.Payload) > 0 {
		if err := json.Unmarshal(m.Payload, &payload); err != nil {
			payload = map[string]interface{}{"raw": string(m.Payload)}
		}
	}
	return RunMessageResponse{
		ID:            m.ID.String(),
		RunID:         m.RunID.String(),
		EventSequence: m.EventSequence,
		Role:          m.Role,
		Content:       m.Content,
		Payload:       payload,
		CreatedAt:     m.CreatedAt,
	}
}

func decorateNextAction(resp *RunResponse) {
	if resp == nil {
		return
	}
	switch resp.Status {
	case "success":
		resp.NextAction = nextActionForSuccess(resp.Output, resp.ParentRunID, resp.BillingMode)
	case "failed", "timeout":
		resp.NextAction = nextActionForFailure(resp.Status, resp.ErrorCode, resp.ErrorMsg)
	case "running":
		resp.NextAction = &RunNextAction{
			Type:          "wait",
			Label:         "等待运行完成",
			Hint:          "运行仍在进行中。可以保持页面打开接收事件流，或稍后回到运行详情查看终态。",
			Href:          "/run/" + resp.RunID,
			ResourceType:  "run",
			ResourceID:    resp.RunID,
			Source:        "platform",
			RequiresHuman: false,
		}
	default:
		resp.NextAction = nil
	}
}

func queuedRuntimeWaitingNextAction(runID string, agentID uuid.UUID) *RunNextAction {
	return &RunNextAction{
		Type:          "start_runtime_worker",
		Label:         "启动 Agent runtime",
		Hint:          "运行已进入 Runtime 队列，但当前没有在线 Runtime Worker。请启动 Runtime Worker；它会从 OpenLinker 地址自动发现连接入口，优先使用 WebSocket，网络受限时切换到长轮询，并沿用同一 Session、lease、ACK、resume 与本地 spool。",
		Href:          "/hub/agents/" + agentID.String() + "/onboarding",
		ResourceType:  "run",
		ResourceID:    runID,
		Source:        "agent_runtime",
		RequiresHuman: true,
		AdditionalProps: map[string]interface{}{
			"agent_id": agentID.String(),
		},
	}
}

func nextActionForSuccess(output map[string]interface{}, parentRunID, billingMode string) *RunNextAction {
	if billingMode == "free_delegation" && parentRunID != "" {
		return &RunNextAction{
			Type:          "return_to_parent",
			Label:         "返回父运行",
			Hint:          "这个子运行的结果已经回写到父运行链路，不会单独外部投递。",
			Href:          "/run/" + parentRunID,
			ResourceType:  "run",
			ResourceID:    parentRunID,
			Source:        "platform",
			RequiresHuman: false,
		}
	}
	if action, ok := nextActionFromOutput(output); ok {
		return action
	}
	return &RunNextAction{
		Type:          "review_output",
		Label:         "查看输出并投递",
		Hint:          "运行已完成。可以在本页确认结果，必要时配置投递目标或把结果写回任务详情。",
		Href:          "#delivery",
		ResourceType:  "run",
		Source:        "platform",
		RequiresHuman: true,
	}
}

func nextActionForFailure(status, code, message string) *RunNextAction {
	label := "重试或检查 Agent"
	hint := "运行失败。请检查输入、Agent endpoint 或认证配置，然后重新运行。"
	if status == "timeout" {
		label = "检查超时并重试"
		hint = "Agent 没有在超时时间内返回。请检查 endpoint 响应时间和网络连通性；长任务请使用 Runtime Worker 的可靠运行队列。"
	}
	props := map[string]interface{}{}
	if code != "" {
		props["error_code"] = code
	}
	if message != "" {
		props["error_message"] = message
	}
	return &RunNextAction{
		Type:            "retry",
		Label:           label,
		Hint:            hint,
		Href:            "/market",
		ResourceType:    "agent",
		Source:          "platform",
		RequiresHuman:   true,
		AdditionalProps: props,
	}
}

func nextActionFromOutput(output map[string]interface{}) (*RunNextAction, bool) {
	if output == nil {
		return nil, false
	}
	raw, ok := output["next_action"]
	if !ok {
		return nil, false
	}
	switch v := raw.(type) {
	case string:
		hint := strings.TrimSpace(v)
		if hint == "" {
			return nil, false
		}
		return &RunNextAction{
			Type:          "agent_suggested",
			Label:         "执行 Agent 建议",
			Hint:          hint,
			Source:        nextActionSourceAgent,
			RequiresHuman: true,
		}, true
	case map[string]interface{}:
		label := stringFromMap(v, "label")
		hint := stringFromMap(v, "hint")
		if hint == "" {
			hint = stringFromMap(v, "description")
		}
		if label == "" && hint == "" {
			return nil, false
		}
		if label == "" {
			label = "执行 Agent 建议"
		}
		if hint == "" {
			hint = label
		}
		return &RunNextAction{
			Type:            coalesceString(stringFromMap(v, "type"), "agent_suggested"),
			Label:           label,
			Hint:            hint,
			Href:            stringFromMap(v, "href"),
			Method:          stringFromMap(v, "method"),
			RequiresHuman:   true,
			ResourceType:    stringFromMap(v, "resource_type"),
			ResourceID:      stringFromMap(v, "resource_id"),
			Source:          nextActionSourceAgent,
			AdditionalProps: v,
		}, true
	default:
		return nil, false
	}
}

func stringFromMap(values map[string]interface{}, key string) string {
	raw, ok := values[key]
	if !ok || raw == nil {
		return ""
	}
	switch v := raw.(type) {
	case string:
		return strings.TrimSpace(v)
	default:
		return strings.TrimSpace(fmt.Sprint(v))
	}
}

func coalesceString(value, fallback string) string {
	if strings.TrimSpace(value) == "" {
		return fallback
	}
	return strings.TrimSpace(value)
}

func stringPtrValue(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func stringPtrOrNil(value string) *string {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil
	}
	return &value
}

func createRunEvent(ctx context.Context, q *db.Queries, runID uuid.UUID, parentRunID *uuid.UUID, eventType string, payload map[string]interface{}) error {
	_, err := createRunEventRecord(ctx, q, runID, parentRunID, eventType, payload)
	return err
}

func createRunEventRecord(ctx context.Context, q *db.Queries, runID uuid.UUID, parentRunID *uuid.UUID, eventType string, payload map[string]interface{}) (db.RunEvent, error) {
	payloadJSON, err := json.Marshal(payload)
	if err != nil {
		return db.RunEvent{}, err
	}
	return q.CreateRunEvent(ctx, db.CreateRunEventParams{
		RunID:       runID,
		ParentRunID: parentRunID,
		EventType:   eventType,
		Payload:     payloadJSON,
	})
}

func createRunMessage(ctx context.Context, q *db.Queries, runID uuid.UUID, eventSequence *int32, role, content string, payload map[string]interface{}) error {
	if payload == nil {
		payload = map[string]interface{}{}
	}
	payloadJSON, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	content = truncateRunMessageContent(strings.TrimSpace(content))
	if role == "" {
		role = "agent"
	}
	_, err = q.CreateRunMessage(ctx, db.CreateRunMessageParams{
		RunID:         runID,
		EventSequence: eventSequence,
		Role:          role,
		Content:       content,
		Payload:       payloadJSON,
	})
	return err
}

func (s *Service) recordRunMessageBestEffort(ctx context.Context, runID uuid.UUID, eventSequence *int32, role, content string, payload map[string]interface{}) {
	if err := createRunMessage(ctx, s.queries, runID, eventSequence, role, content, payload); err != nil {
		log.Error().Err(err).Str("run_id", runID.String()).Msg("runtime.recordRunMessageBestEffort")
	}
}

func messageContentFromMap(payload map[string]interface{}) string {
	if payload == nil {
		return ""
	}
	if key := messageContentKey(payload); key != "" {
		return truncateRunMessageContent(strings.TrimSpace(payload[key].(string)))
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return ""
	}
	return truncateRunMessageContent(string(raw))
}

func messageContentKey(payload map[string]interface{}) string {
	for _, key := range []string{"text", "content", "message", "summary", "query", "prompt"} {
		if text, ok := payload[key].(string); ok && strings.TrimSpace(text) != "" {
			return key
		}
	}
	return ""
}

func truncateRunMessageContent(s string) string {
	runes := []rune(s)
	if len(runes) <= maxRunMessageContentLen {
		return s
	}
	return string(runes[:maxRunMessageContentLen])
}

func constantTimeEqual(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

func runEventToResponse(event db.RunEvent) RunEventResponse {
	payload := map[string]interface{}{}
	if len(event.Payload) > 0 {
		_ = json.Unmarshal(event.Payload, &payload)
	}
	resp := RunEventResponse{
		EventID:   event.ID.String(),
		RunID:     event.RunID.String(),
		Sequence:  event.Sequence,
		EventType: event.EventType,
		Payload:   payload,
		CreatedAt: event.CreatedAt,
	}
	if event.ParentRunID != nil {
		resp.ParentRunID = event.ParentRunID.String()
	}
	return resp
}

// truncate 截断超长字符串（错误消息防爆）。
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// isTimeoutErr 判断 net 层 timeout（http.Client.Timeout 触发的不一定是 context.DeadlineExceeded）。
func isTimeoutErr(err error) bool {
	type timeoutI interface{ Timeout() bool }
	var t timeoutI
	if errors.As(err, &t) {
		return t.Timeout()
	}
	return false
}

func isContextErr(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}
