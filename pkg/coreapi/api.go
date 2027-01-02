package coreapi

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/sessions"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/markbates/goth"
	"github.com/markbates/goth/gothic"
	gothgithub "github.com/markbates/goth/providers/github"
	gothgoogle "github.com/markbates/goth/providers/google"
	"github.com/rs/zerolog/log"

	"github.com/OpenLinker-ai/openlinker-core/pkg/a2a"
	coreadmin "github.com/OpenLinker-ai/openlinker-core/pkg/admin"
	"github.com/OpenLinker-ai/openlinker-core/pkg/agent"
	"github.com/OpenLinker-ai/openlinker-core/pkg/agentgrant"
	"github.com/OpenLinker-ai/openlinker-core/pkg/alertmirror"
	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/catalogregistry"
	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/cutover"
	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/delivery"
	"github.com/OpenLinker-ai/openlinker-core/pkg/discovery"
	"github.com/OpenLinker-ai/openlinker-core/pkg/eventwake"
	"github.com/OpenLinker-ai/openlinker-core/pkg/externalexecution"
	corellm "github.com/OpenLinker-ai/openlinker-core/pkg/llm"
	"github.com/OpenLinker-ai/openlinker-core/pkg/mcp"
	"github.com/OpenLinker-ai/openlinker-core/pkg/mcpbinding"
	"github.com/OpenLinker-ai/openlinker-core/pkg/notification"
	"github.com/OpenLinker-ai/openlinker-core/pkg/registry"
	"github.com/OpenLinker-ai/openlinker-core/pkg/registryprojection"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtimepki"
	"github.com/OpenLinker-ai/openlinker-core/pkg/skill"
	"github.com/OpenLinker-ai/openlinker-core/pkg/skillpackage"
	"github.com/OpenLinker-ai/openlinker-core/pkg/task"
	"github.com/OpenLinker-ai/openlinker-core/pkg/userdash"
	"github.com/OpenLinker-ai/openlinker-core/pkg/usertoken"
	"github.com/OpenLinker-ai/openlinker-core/pkg/webhook"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workflow"
)

type Options struct {
	ManagedCollaboration        bool
	WorkPrepared                bool
	LLMClient                   corellm.Client
	AdminMiddleware             echo.MiddlewareFunc
	UserProvisioner             auth.UserProvisioner
	CoreInstanceID              uuid.UUID
	RuntimeSignalBus            runtime.RuntimeSignalBus
	AgentMetricDirtyStore       agent.AgentMetricDirtyStore
	ExternalExecutionAuthorizer *externalexecution.Authorizer
	RuntimePKI                  *runtimepki.Manager
}

type Services struct {
	Collaboration *collaboration.Handler
	recovery      *workauthority.Fence
	Auth          *auth.Service
	Admin         *coreadmin.Service
	AgentMarket   *agent.MarketService
	Agent         *agent.Service
	Skill         *skill.Service
	Runtime       *runtime.Service
	// RuntimeSessions is set only for the narrow attach-only lifecycle so the
	// process can durably detach its Sessions during the Core handoff.
	RuntimeSessions *runtime.RuntimeSessionService
	// RuntimeController owns hijacked Runtime WebSocket lifecycles. The API
	// process drains it before shutting down either HTTP listener.
	RuntimeController *runtime.RuntimeHTTPController
	Webhook           *webhook.Service
	A2A               *a2a.Service
	Workflow          *workflow.Service
	ExternalExecution *externalexecution.Service
	Registry          *registry.Service
	Benchmark         *skill.BenchmarkService
	Task              *task.Service
	MCP               *mcp.Service
	Delivery          *delivery.Service
	UserToken         *usertoken.Service
	UserStatus        auth.UserStatusChecker
	// EventWake is advisory infrastructure. PostgreSQL remains authoritative;
	// selected wait paths use it only to decide when to re-read database facts.
	EventWake  *eventwake.Infrastructure
	RunUpdates *runtime.RunUpdateHub
}

// RegisterRuntimeAttachOnly mounts the deliberately narrow Core surface used
// before a release crosses its producer boundary. This function does not start
// any application, delivery, workflow, registry, metric, cancellation,
// Runtime-maintenance, signal, or outbox worker.
func RegisterRuntimeAttachOnly(
	rootCtx context.Context,
	e *echo.Echo,
	pool *pgxpool.Pool,
	cfg *config.Config,
	opts Options,
) *Services {
	_ = rootCtx // Kept in the signature to make the lifecycle boundary explicit.
	cfg = runtimeAttachOnlyConfig(cfg)
	registerRecoveryGate(e, workauthority.NewFence(pool))
	e.GET(
		"/.well-known/openlinker.json",
		discovery.ServeOpenLinkerManifestWithRuntimeTransportPolicy(
			cfg,
			runtime.RuntimeAttachOnlyTransportPolicy(),
		),
	)
	api := e.Group("/api/v1")

	authSvc := newAuthService(pool, cfg)
	authHandler := auth.NewHandler(authSvc, cfg)
	authHandler.RegisterRuntimeAttachOnly(api)
	userStatusChecker := auth.NewDBUserStatusChecker(pool)
	jwtMiddleware := auth.JWTMiddlewareWithUserStatus(cfg.JWTSecret, userStatusChecker)

	agentSvc := agent.NewRuntimeAttachReadOnlyService(pool, cfg)
	agent.NewHandler(agentSvc, cfg).RegisterRuntimeAttachReadOnly(api, jwtMiddleware)
	registrationSvc := agent.NewRegistrationService(pool, cfg)
	agent.NewRegistrationHandler(registrationSvc).RegisterRuntimeAttachReadOnly(api, jwtMiddleware)

	runtimeSvc := runtime.NewService(pool, cfg)
	if cfg.RuntimeMTLSListenerEnabled() && opts.RuntimePKI != nil {
		runtimeCredentials := runtimepki.NewCredentialService(pool, opts.RuntimePKI, runtimeSvc, opts.CoreInstanceID)
		runtimeCredentials.Register(api)
		runtimeCredentials.RegisterSecurityPolicy(api, cfg)
		runtimeCredentials.RegisterTrustBundle(e)
	}
	runtimeHandler := runtime.NewHandler(runtimeSvc, cfg)
	runtimeSessions := configureRuntimeAttachOnly(runtimeHandler, runtimeSvc, pool, cfg, opts.CoreInstanceID)
	runtimeHandler.RegisterAgentRuntimeAttachOnly(api)

	return &Services{
		Auth:              authSvc,
		Agent:             agentSvc,
		Runtime:           runtimeSvc,
		RuntimeSessions:   runtimeSessions,
		RuntimeController: runtimeHandler.RuntimeController(),
		UserStatus:        userStatusChecker,
	}
}

const alertNotificationMirrorStartupTimeout = 2 * time.Minute

func completeAlertNotificationMirror(pool *pgxpool.Pool, required bool) {
	if pool == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), alertNotificationMirrorStartupTimeout)
	defer cancel()
	result, err := alertmirror.Backfill(ctx, pool, alertmirror.Options{})
	if err != nil {
		if required {
			panic(fmt.Errorf("complete the alert notification mirror before serving notifications: %w", err))
		}
		log.Warn().Err(err).Int64("inserted", result.Inserted).
			Msg("alert notification mirror is incomplete; api migrate up or the next start completes it")
		return
	}
	if result.Inserted > 0 {
		log.Info().Int64("inserted", result.Inserted).Int("batches", result.Batches).
			Msg("alert notification mirror completed")
	}
}

func runtimeAttachOnlyConfig(cfg *config.Config) *config.Config {
	if cfg == nil {
		return nil
	}
	restricted := *cfg
	restricted.AgentPresenceEnabled = false
	restricted.AgentSharingMode = "off"
	restricted.WorkItemsMode = "off"
	restricted.WorkExtensions = ""
	restricted.WorkNoticesEnabled = false
	restricted.WorkSourcesEnabled = false
	restricted.WorkP1SourcesEnabled = false
	return &restricted
}

// Register mounts all core-owned HTTP routes and starts core-owned workers.
func Register(rootCtx context.Context, e *echo.Echo, pool *pgxpool.Pool, cfg *config.Config, opts Options) *Services {
	recovery := newRecoveryFence(rootCtx, pool, cfg)
	registerRecoveryGate(e, recovery)
	api := e.Group("/api/v1")

	ConfigureGoth(cfg)
	authSvc := newAuthService(pool, cfg)
	authSvc.SetUserProvisioner(opts.UserProvisioner)
	authHandler := auth.NewHandler(authSvc, cfg)
	userStatusChecker := auth.NewDBUserStatusChecker(pool)
	jwtMiddleware := auth.JWTMiddlewareWithUserStatus(cfg.JWTSecret, userStatusChecker)
	authHandler.Register(api)
	authHandler.RegisterProtected(api, jwtMiddleware)
	userTokenSvc := usertoken.NewService(pool)
	userTokenSvc.SetAgentSharingMode(cfg.AgentSharingMode)
	usertoken.NewHandler(userTokenSvc).Register(api, jwtMiddleware)
	cliProxyRanges, err := cfg.CLIAuthProxyRanges()
	if err != nil {
		panic(err) // Config.Load rejects invalid ranges before server startup.
	}
	usertoken.NewCLILoginHandler(userTokenSvc, cfg.FrontendURL, cliProxyRanges...).Register(api, jwtMiddleware)
	usertoken.NewIntrospectionHandler(userTokenSvc, cfg.InternalToken).Register(e)
	// ol_user_* is always issued, verified, and revoked by this Core.
	hybridMw := auth.HybridAuthMiddlewareWithUserStatus(cfg.JWTSecret, userTokenSvc, userStatusChecker)
	var adminSvc *coreadmin.Service
	if opts.AdminMiddleware != nil {
		adminSvc = coreadmin.NewService(pool)
		coreadmin.NewHandler(adminSvc).Register(api, jwtMiddleware, opts.AdminMiddleware)
	}
	userDashHandler := userdash.NewHandler(userdash.NewService(pool))
	userDashHandler.RegisterCoreAPI(api, hybridMw)
	eventWake := configureEventWake(rootCtx, pool)
	runUpdates := runtime.NewRunUpdateHub(eventWake)

	agentMarketSvc := agent.NewMarketService(pool)
	agentMarketSvc.SetAgentPresenceEnabled(cfg.AgentPresenceOn())
	agentMarketHandler := agent.NewMarketHandler(agentMarketSvc)
	agentMarketHandler.Register(api)
	agentMarketHandler.RegisterProtected(api, jwtMiddleware)

	agentSvc := agent.NewService(pool, cfg)
	agentHandler := agent.NewHandler(agentSvc, cfg)
	agentHandler.Register(api)
	agentHandler.RegisterProtected(api, jwtMiddleware)
	if opts.AdminMiddleware != nil {
		agentHandler.RegisterAdmin(api, jwtMiddleware, opts.AdminMiddleware)
	}
	completeAlertNotificationMirror(pool, cfg.SharedPhaseEndpointsEnabled())
	if cfg.SharedPhaseEndpointsEnabled() {
		ownerAuth := jwtMiddleware
		if cfg.AgentSharingOn() {
			ownerAuth = hybridMw
		}
		agentHandler.RegisterOwnerSettings(api, ownerAuth)
		notification.NewHandler(notification.NewService(pool)).Register(api, jwtMiddleware)
	}

	registrationSvc := agent.NewRegistrationService(pool, cfg)
	registrationHandler := agent.NewRegistrationHandler(registrationSvc)
	registrationHandler.RegisterProtected(api, hybridMw)
	registrationHandler.RegisterPublic(api)

	approvalSvc := agent.NewApprovalService(pool, cfg)
	approvalHandler := agent.NewApprovalHandler(approvalSvc)
	approvalHandler.RegisterProtected(api, jwtMiddleware)

	metricSvc := agent.NewMetricService(pool)
	metricHandler := agent.NewMetricHandler(metricSvc)
	metricHandler.Register(api)
	agent.StartMetricWorkerWithDirty(
		rootCtx, metricSvc, approvalSvc, opts.AgentMetricDirtyStore, eventWake,
	)

	e.GET("/skill/publish-agent", agent.ServePublishAgentSkill)
	e.GET("/skill/consume-agent", agent.ServeConsumeAgentSkill)

	skillSvc := skill.NewService(pool)
	skillHandler := skill.NewHandler(skillSvc, pool)
	skillHandler.Register(api)
	skillHandler.RegisterProtected(api, jwtMiddleware)
	skillPackages := skillpackage.NewHandler(pool)
	skillPackages.Register(api, jwtMiddleware, hybridMw)
	skillPackages.RegisterPublic(api)
	mcpBindings := mcpbinding.NewHandler(pool, cfg.EffectiveRuntimeMasterSecret())
	mcpBindings.Register(api, jwtMiddleware)
	catalogRegistries, err := catalogregistry.Parse(cfg.CatalogRegistries)
	if err != nil {
		panic(err)
	}
	catalogClient := catalogregistry.NewClient(catalogRegistries, catalogregistry.Options{})
	catalogHandler := catalogregistry.NewHandler(catalogClient, pool, skillPackages, agentSvc, mcpBindings)
	catalogHandler.SetPlatformMCP(cfg.CatalogProjectionRegistry, cfg.CatalogProjectionPublicURL)
	catalogHandler.Register(api, jwtMiddleware)
	if cfg.CatalogProjectionRegistry != "" {
		projector, err := registryprojection.New(pool, catalogClient, cfg.CatalogProjectionRegistry, cfg.CatalogProjectionPublicURL)
		if err != nil {
			panic(err)
		}
		e.Use(projector.CompatMiddleware())
		projector.RegisterLegacy(api)
		projector.Start(rootCtx)
	}

	runtimeSvc := runtime.NewService(pool, cfg)
	runtimeSvc.SetRecoveryFence(recovery)
	if cfg.RuntimeMTLSListenerEnabled() && opts.RuntimePKI != nil {
		runtimeCredentials := runtimepki.NewCredentialService(pool, opts.RuntimePKI, runtimeSvc, opts.CoreInstanceID)
		runtimeCredentials.Register(api)
		runtimeCredentials.RegisterSecurityPolicy(api, cfg)
		runtimeCredentials.RegisterTrustBundle(e)
	}
	runtimeHandler := runtime.NewHandler(runtimeSvc, cfg)
	runtimeHandler.SetRunUpdateSource(runUpdates)
	runtimePresence := configureRuntime(
		rootCtx, runtimeHandler, runtimeSvc, pool, cfg, opts.CoreInstanceID,
		opts.RuntimeSignalBus, eventWake,
	)
	runtimeHandler.RegisterProtected(api, hybridMw, hybridMw)
	runtimeHandler.RegisterInteractions(rootCtx, api, jwtMiddleware, cfg.WorkExtension("interactions"))
	runtimeHandler.RegisterDelegationBatches(rootCtx, api, jwtMiddleware)
	work := collaboration.NewHandler(pool, cfg, runtimeSvc).WithNextInstance(opts.CoreInstanceID.String())
	authorityNeeded := cfg.WorkItemsOn() || cfg.AgentSharingOn() || cfg.WorkExtension("interactions") != "disabled"
	if authorityNeeded {
		e.GET("/.well-known/openlinker.json", func(c echo.Context) error {
			c.Response().Header().Set(echo.HeaderCacheControl, "no-store")
			ctx, cancel := context.WithTimeout(c.Request().Context(), 2*time.Second)
			defer cancel()
			return c.JSON(http.StatusOK, work.Manifest(ctx))
		})
	} else {
		e.GET("/.well-known/openlinker.json", discovery.ServeOpenLinkerManifest(cfg))
	}
	if pool != nil && rootCtx.Err() == nil && !opts.WorkPrepared && authorityNeeded {
		if err := work.Prepare(rootCtx); err != nil {
			panic(fmt.Errorf("initialize collaboration authority: %w", err))
		}
	}
	work.Register(api, jwtMiddleware)
	if opts.ManagedCollaboration {
		work.StartManaged(rootCtx)
	} else {
		work.Start(rootCtx)
	}
	if cfg.AgentSharingOn() {
		agentgrant.NewHandler(pool, cfg, runtimeSvc).Register(api, hybridMw)
	}
	configureAttachments(rootCtx, api, pool, cfg, hybridMw, runtimeSvc)
	// Observation mounts on JWT only, not the hybrid group: watching a live
	// screen is a person at a session, not a scriptable long-lived token.
	runtimeHandler.RegisterObservation(api, jwtMiddleware)
	runtimeHandler.RegisterAgentRuntime(api)
	if opts.AdminMiddleware != nil {
		runtimeHandler.RegisterAdmin(api, jwtMiddleware, opts.AdminMiddleware)
		signalMode := cutover.SignalModeLocal
		if cfg.RuntimeHAMode {
			signalMode = cutover.SignalModeRedis
		}
		cutover.NewHandler(cutover.NewService(pool, cutover.ServiceConfig{
			Identity: cutover.Identity{
				ReleaseID: cfg.ReleaseVersion, GitSHA: cfg.ReleaseCommit,
				SchemaVersion: runtime.RuntimeSchemaVersion, SchemaChecksum: runtime.RuntimeSchemaChecksum,
				MigrationName:     runtime.RuntimeSchemaMigrationName,
				RuntimeContractID: runtime.RuntimeContractID, RuntimeContractDigest: runtime.RuntimeContractDigest,
			},
			SignalMode: signalMode, SignalHealth: opts.RuntimeSignalBus,
			LiveWindow: runtime.RuntimeClusterMemberLiveWindow,
		})).Register(api, jwtMiddleware, opts.AdminMiddleware)
	}
	agentSvc.SetDryRunner(runtimeSvc)
	if cfg.AvailabilityMonitorEnabled {
		agent.StartAvailabilityMonitor(rootCtx, agentSvc, agent.AvailabilityMonitorConfig{
			Interval:     time.Duration(cfg.AvailabilityMonitorIntervalSeconds) * time.Second,
			InitialDelay: time.Duration(cfg.AvailabilityMonitorInitialDelaySeconds) * time.Second,
			StaleAfter:   time.Duration(cfg.AvailabilityMonitorStaleSeconds) * time.Second,
			BatchSize:    clampConfigIntToInt32(cfg.AvailabilityMonitorBatchSize),
		})
	}

	webhookSvc := webhook.NewService(pool, cfg)
	webhookHandler := webhook.NewHandler(webhookSvc, cfg)
	webhookHandler.RegisterProtected(api, jwtMiddleware)
	runtimeSvc.SetTaskCallbackEnqueuer(webhookSvc)
	go webhook.StartWorker(rootCtx, webhookSvc)

	a2aSvc := a2a.NewService(pool, runtimeSvc)
	a2aSvc.SetRunUpdateSource(runUpdates)
	a2aSvc.SetRuntimePresenceStore(runtimePresence)
	a2aSvc.SetTaskCallbackManager(webhookSvc)
	a2aHandler := a2a.NewHandler(a2aSvc)
	a2aHandler.SetAgentCardProvider(agentMarketSvc)
	a2aHandler.SetRunUpdateSource(runUpdates)
	a2aHandler.Register(api, jwtMiddleware, hybridMw)
	a2aHandler.RegisterAgentRuntimeProxy(
		api,
		a2a.AgentRuntimeProxyMiddleware(runtimeHandler.RuntimeController(), a2a.NewSQLAgentRuntimeIdentityResolver(pool)),
	)
	configureA2AGRPCAgentCard(cfg, &Services{AgentMarket: agentMarketSvc})

	workflowSvc := workflow.NewService(pool, runtimeSvc)
	workflowSvc.SetRunUpdateSource(runUpdates)
	workflowSvc.SetWorkflowNodeTimeout(time.Duration(cfg.WorkflowNodeTimeoutSeconds) * time.Second)
	workflowSvc.SetWorkflowParallelism(cfg.WorkflowRunParallelism)
	workflowSvc.SetWorkflowLimits(cfg.WorkflowMaxNodes, cfg.WorkflowMaxEdges)
	workflowSvc.StartWorkflowRunEventListener(rootCtx)
	workflowHandler := workflow.NewHandler(workflowSvc)
	workflowHandler.RegisterProtected(api, hybridMw)
	if opts.AdminMiddleware != nil {
		workflow.NewAdminHandler(workflowSvc).Register(api, jwtMiddleware, opts.AdminMiddleware)
	}
	externalExecutionSvc := externalexecution.NewService(
		agentSvc,
		runtimeSvc,
		externalWorkflowService{inner: workflowSvc},
		externalexecution.NewSQLStore(pool),
	)
	if opts.ExternalExecutionAuthorizer != nil {
		externalexecution.NewHandler(externalExecutionSvc, opts.ExternalExecutionAuthorizer).Register(e)
		go externalexecution.StartCancellationMaintenanceWorkerWithWake(
			rootCtx, externalExecutionSvc, time.Second, 100, eventWake,
		)
	}
	if cfg.WorkflowRunWorkerEnabled {
		go workflow.StartRunWorker(rootCtx, workflowSvc, workflow.RunWorkerConfig{
			Interval:   time.Duration(cfg.WorkflowRunWorkerIntervalSeconds) * time.Second,
			StaleAfter: time.Duration(cfg.WorkflowRunStaleSeconds) * time.Second,
			ClaimBurst: cfg.WorkflowRunClaimBurst,

			MaxConcurrentRuns: cfg.WorkflowRunMaxConcurrent,
		})
	}

	registrySvc := registry.NewService(pool, cfg)
	registryHandler := registry.NewHandler(registrySvc)
	registryHandler.RegisterProtected(api, jwtMiddleware)
	if cfg.RegistryProxyRunWorkerEnabled {
		go registry.StartProxyRunWorker(rootCtx, registrySvc, registry.ProxyRunWorkerConfig{
			Interval: time.Duration(cfg.RegistryProxyRunWorkerIntervalSeconds) * time.Second,
			Timeout:  time.Duration(cfg.RegistryProxyRunTimeoutSeconds) * time.Second,
		})
	}

	benchmarkSvc := skill.NewBenchmarkService(skillSvc, runtimeSvc, opts.LLMClient)
	benchmarkHandler := skill.NewBenchmarkHandler(benchmarkSvc)
	benchmarkHandler.Register(api)
	benchmarkHandler.RegisterProtected(api, jwtMiddleware)

	taskSvc := task.NewService(pool, opts.LLMClient, skillAdapter{inner: skillSvc})
	taskSvc.SetRunStarter(runtimeSvc)
	taskHandler := task.NewHandler(taskSvc)
	taskHandler.RegisterProtected(api, hybridMw)

	mcpSvc := mcp.NewService(agentMarketSvc, runtimeSvc, taskSvc)
	mcpHandler := mcp.NewHandler(mcpSvc)
	mcpDirectory := mcp.NewDirectory(pool)
	mcpDirectory.SetAgentSharingMode(cfg.AgentSharingMode)
	mcpHandler.SetAgentScopeResolver(mcpDirectory)
	mcpHandler.Register(api, hybridMw)
	mcpCatalog := mcp.NewCatalogHandler(mcpDirectory)
	mcpCatalog.Register(api)
	mcpCatalog.RegisterProtected(api, jwtMiddleware)

	deliverySvc := delivery.NewService(pool, cfg)
	deliveryHandler := delivery.NewHandler(deliverySvc)
	deliveryHandler.RegisterProtected(api, jwtMiddleware)
	runtimeSvc.SetRunEffectHandlers(webhookSvc, deliverySvc)
	if pool != nil {
		go delivery.StartWorker(rootCtx, deliverySvc)
		go runtime.StartRunEffectWorkerWithWake(
			rootCtx, runtimeSvc, runtime.RunEffectWorkerConfig{}, eventWake,
		)
	}

	return &Services{
		Collaboration:     work,
		recovery:          recovery,
		Auth:              authSvc,
		AgentMarket:       agentMarketSvc,
		Admin:             adminSvc,
		Agent:             agentSvc,
		Skill:             skillSvc,
		Runtime:           runtimeSvc,
		RuntimeController: runtimeHandler.RuntimeController(),
		Webhook:           webhookSvc,
		A2A:               a2aSvc,
		Workflow:          workflowSvc,
		ExternalExecution: externalExecutionSvc,
		Registry:          registrySvc,
		Benchmark:         benchmarkSvc,
		Task:              taskSvc,
		MCP:               mcpSvc,
		Delivery:          deliverySvc,
		UserToken:         userTokenSvc,
		UserStatus:        userStatusChecker,
		EventWake:         eventWake,
		RunUpdates:        runUpdates,
	}
}

func configureEventWake(rootCtx context.Context, pool *pgxpool.Pool) *eventwake.Infrastructure {
	if pool == nil {
		return nil
	}
	infrastructure, err := eventwake.NewPostgresInfrastructure(
		pool,
		[]string{
			"openlinker_run_v1",
			"openlinker_work_v1",
			"openlinker_external_v1",
			"openlinker_runtime_v1",
		},
		[]string{
			"run.changed",
			"external_execution.changed",
			"work.runtime_signal.available",
			"work.run_effect.available",
			runtime.RuntimeCredentialRevocationWakeTopic,
		},
	)
	if err != nil {
		log.Error().Str("reason", "event_wake_configuration_invalid").Msg("event wake shadow listener is disabled")
		return nil
	}
	go func() {
		if err := infrastructure.Run(rootCtx); err != nil {
			log.Error().Str("reason", "event_wake_listener_stopped").Msg("event wake shadow listener stopped")
		}
	}()
	return infrastructure
}

func newAuthService(pool *pgxpool.Pool, cfg *config.Config) *auth.Service {
	svc := auth.NewService(pool, cfg.JWTSecret, time.Duration(cfg.JWTExpireHours)*time.Hour)
	mode, err := auth.ParseOAuthCodeStorageMode(cfg.OAuthCodeStorageMode)
	if err != nil {
		panic("invalid OAuth code storage mode configuration")
	}
	if err := svc.SetOAuthCodeStorageMode(mode); err != nil {
		panic("invalid OAuth code storage mode configuration")
	}
	return svc
}

type externalWorkflowService struct {
	inner *workflow.Service
}

func externalWorkflowTarget(result *workflow.ExternalExecutionTargetValidation) *externalexecution.WorkflowTargetValidation {
	return &externalexecution.WorkflowTargetValidation{
		TargetName: result.TargetName, Executable: result.Executable,
		UnavailableReason: result.UnavailableReason, ContractHash: result.ContractHash,
		TargetVersionID: result.TargetVersionID, SessionIsolation: result.SessionIsolation,
	}
}

func (s externalWorkflowService) ValidateExternalExecutionTarget(
	ctx context.Context,
	targetOwnerID uuid.UUID,
	workflowID uuid.UUID,
) (*externalexecution.WorkflowTargetValidation, error) {
	result, err := s.inner.ValidateExternalExecutionTarget(ctx, targetOwnerID, workflowID)
	if err != nil {
		return nil, err
	}
	return externalWorkflowTarget(result), nil
}

func (s externalWorkflowService) ValidateExternalExecutionTargetVersion(
	ctx context.Context,
	targetOwnerID uuid.UUID,
	workflowID uuid.UUID,
	versionID *uuid.UUID,
) (*externalexecution.WorkflowTargetValidation, error) {
	result, err := s.inner.ValidateExternalExecutionTargetVersion(ctx, targetOwnerID, workflowID, versionID)
	if err != nil {
		return nil, err
	}
	return externalWorkflowTarget(result), nil
}

func (s externalWorkflowService) StartExternalWorkflowRun(
	ctx context.Context,
	callerServiceID string,
	targetOwnerID, actorUserID, workflowID, externalRequestID uuid.UUID,
	input map[string]interface{},
) (*workflow.WorkflowRunResponse, error) {
	return s.inner.StartExternalExecutionWorkflowRun(ctx, callerServiceID, targetOwnerID, actorUserID, workflowID, externalRequestID, input)
}

func (s externalWorkflowService) LookupExternalExecutionWorkflowRun(
	ctx context.Context,
	callerServiceID string,
	actorUserID, workflowID, externalRequestID uuid.UUID,
	input map[string]interface{},
) (*workflow.WorkflowRunResponse, bool, error) {
	return s.inner.LookupExternalExecutionWorkflowRun(ctx, callerServiceID, actorUserID, workflowID, externalRequestID, input)
}

func (s externalWorkflowService) LookupExternalExecutionWorkflowRunByIdentity(
	ctx context.Context,
	callerServiceID string,
	actorUserID, workflowID, externalRequestID uuid.UUID,
) (*workflow.WorkflowRunResponse, bool, error) {
	return s.inner.LookupExternalExecutionWorkflowRunByIdentity(
		ctx, callerServiceID, actorUserID, workflowID, externalRequestID,
	)
}

func (s externalWorkflowService) StartExternalExecutionWorkflowRunWithFence(
	ctx context.Context,
	targetOwnerID, actorUserID, workflowID uuid.UUID,
	input map[string]interface{},
	fence workflow.ExternalExecutionLaunchFence,
) (*workflow.WorkflowRunResponse, error) {
	return s.inner.StartExternalExecutionWorkflowRunWithFence(
		ctx, targetOwnerID, actorUserID, workflowID, input, fence,
	)
}

func (s externalWorkflowService) CancelExternalWorkflowRun(
	ctx context.Context,
	actorUserID, workflowRunID uuid.UUID,
	reasonCode string,
) (*workflow.WorkflowRunResponse, workflow.CancellationEvidence, error) {
	return s.inner.CancelExternalWorkflowRun(ctx, actorUserID, workflowRunID, reasonCode)
}

func (s externalWorkflowService) GetWorkflowCancellationEvidence(
	ctx context.Context,
	actorUserID, workflowRunID uuid.UUID,
) (workflow.CancellationEvidence, error) {
	return s.inner.GetWorkflowCancellationEvidence(ctx, actorUserID, workflowRunID)
}

func (s externalWorkflowService) GetWorkflowRun(
	ctx context.Context,
	actorUserID, workflowRunID uuid.UUID,
) (*workflow.WorkflowRunResponse, error) {
	return s.inner.GetWorkflowRunUnprojected(ctx, actorUserID, workflowRunID)
}

func configureRuntime(
	rootCtx context.Context,
	handler *runtime.Handler,
	runtimeService *runtime.Service,
	pool *pgxpool.Pool,
	cfg *config.Config,
	coreInstanceID uuid.UUID,
	signalBus runtime.RuntimeSignalBus,
	eventWake eventwake.TopicSource,
) runtime.RuntimePresenceStore {
	if handler == nil || runtimeService == nil || pool == nil || cfg == nil {
		return nil
	}
	if coreInstanceID == uuid.Nil {
		log.Error().Msg("agent runtime disabled: Core instance identity is missing")
		return nil
	}
	runtimeService.ConfigureCoreRuntime(coreInstanceID)
	runtimeService.StartCoreAttemptCancellationCoordinator(rootCtx)
	sessions := runtime.NewRuntimeSessionService(pool, coreInstanceID)
	verifier := runtime.NewDBRuntimeNodeCredentialVerifier(pool)
	cancellations := runtime.NewRuntimeCancellationCoordinator(pool)

	var leases runtime.RuntimeLeaseAPI
	var delegation runtime.RuntimeDelegationAPI
	signer, err := runtime.NewRuntimeInvocationSignerWithPrevious(
		cfg.RuntimeInvocationSigningKeyID,
		cfg.RuntimeInvocationSigningSecret,
		cfg.RuntimeInvocationPreviousSigningKeyID,
		cfg.RuntimeInvocationPreviousSigningSecret,
	)
	if err != nil {
		log.Warn().Err(err).Msg("agent runtime assignment capabilities are disabled")
	} else {
		leases = runtime.NewRuntimeLeaseService(pool, coreInstanceID, signer, runtime.DefaultRuntimeLeaseConfig())
		delegation = runtime.NewRuntimeDelegationService(pool, runtimeService, signer)
	}

	wakeHub := runtime.NewRuntimeWakeHub()
	var presence runtime.RuntimePresenceStore
	var sessionLeases *runtime.RuntimeSessionLeaseManager
	var credentialProjection runtime.RuntimeCredentialProjectionStore
	if provider, ok := signalBus.(runtime.RuntimePresenceStoreProvider); ok {
		presence, err = provider.RuntimePresenceStore()
		if err != nil {
			log.Warn().Err(err).Msg("agent runtime Redis presence is unavailable")
		}
	}
	if provider, ok := signalBus.(runtime.RuntimeSessionLeaseStoreProvider); ok {
		leaseStore, leaseErr := provider.RuntimeSessionLeaseStore()
		if leaseErr != nil {
			log.Warn().Err(leaseErr).Msg("agent runtime Redis Session leases are unavailable; using database heartbeat")
		} else {
			sessionLeases, leaseErr = runtime.NewRuntimeSessionLeaseManager(
				leaseStore,
				runtime.RuntimeSessionLeaseManagerConfig{},
			)
			if leaseErr != nil {
				log.Warn().Err(leaseErr).Msg("agent runtime Session lease manager is unavailable; using database heartbeat")
				sessionLeases = nil
			}
		}
	}
	if provider, ok := signalBus.(runtime.RuntimeCredentialProjectionStoreProvider); ok {
		credentialProjection, err = provider.RuntimeCredentialProjectionStore()
		if err != nil {
			log.Warn().Err(err).Msg("agent runtime credential projection is unavailable; using database reconciliation")
			credentialProjection = nil
		}
	}
	if sessionLeases != nil {
		go func() {
			if leaseErr := sessionLeases.Run(rootCtx); leaseErr != nil && rootCtx.Err() == nil {
				log.Error().Err(leaseErr).Msg("agent runtime Session lease manager stopped")
			}
		}()
	}
	handler.SetRuntimeDependencies(runtime.RuntimeHTTPDependencies{
		TokenValidator:      runtimeService,
		TokenUsage:          runtimeService,
		DeviceAuthenticator: runtime.NewMTLSRuntimeDeviceAuthenticator(verifier),
		PrincipalBinder:     runtimepki.NewBindingVerifier(pool),
		TokenOnlyTransport:  !cfg.RuntimeMTLSEnabled,
		MTLSTransition:      cfg.RuntimeMTLSTransitionEnabled,
		Sessions:            sessions,
		Leases:              leases,
		EventProjector:      runtimeService,
		Finalizer:           runtime.NewResultFinalizer(pool, nil, nil),
		Resume:              runtime.NewRuntimeResumeService(pool, coreInstanceID, 0),
		Delegation:          delegation,
		Cancellations:       cancellations,
		WakeHub:             wakeHub,
		Presence:            presence,
		SessionLeases:       sessionLeases,
		AdmissionLimiter:    runtime.NewRuntimeAdmissionLimiter(runtime.RuntimeAdmissionLimitConfig{}),
		BrowserControl:      runtimeService.BrowserHumanControl(),
		BrowserObservation:  runtimeService.BrowserObservation(),
		CoreInstanceID:      coreInstanceID,
		WebSocketConcurrency: runtime.RuntimeWebSocketConcurrencyConfig{
			ConnectionMaxInflight: cfg.RuntimeWSConnectionMaxInflight,
			ProcessMaxInflight:    cfg.RuntimeWSProcessMaxInflight,
			LaneQueueDepth:        cfg.RuntimeWSLaneQueueDepth,
		},
	})
	go runtimeService.BrowserHumanControl().RunGC(rootCtx)
	// Reconciles observations whose lease expired while still marked active. A
	// Core that exits mid-observation cannot run its own teardown, so without
	// this the audit stays active and its unique index blocks the Run from ever
	// being observed again.
	go runtimeService.BrowserObservation().RunGC(rootCtx)
	go runtime.StartRuntimeMaintenanceWorkerWithWake(
		rootCtx,
		runtime.NewRuntimeDeadlineReconciler(pool, nil),
		cancellations,
		runtime.NewRuntimeSessionReaperWithLeases(
			pool,
			runtime.DefaultRuntimeLeaseConfig().HeartbeatTTL,
			sessionLeases,
		),
		runtime.RuntimeMaintenanceWorkerConfig{},
		eventWake,
	)
	go runtime.StartRuntimeDispatchWakeReconciler(
		rootCtx,
		runtime.NewRuntimeDispatchWakeReconciler(pool, wakeHub),
		runtime.RuntimeDispatchWakeReconcilerConfig{},
	)
	go func() {
		reconciler := runtime.NewRuntimeCredentialReconciler(
			wakeHub,
			credentialProjection,
			runtime.NewPostgresRuntimeCredentialConnectionValidator(pool, coreInstanceID),
			runtime.RuntimeCredentialReconcilerConfig{},
		)
		if reconcileErr := reconciler.Run(rootCtx); reconcileErr != nil && rootCtx.Err() == nil {
			log.Error().Err(reconcileErr).Msg("agent runtime credential reconciler stopped")
		}
	}()
	if eventWake != nil {
		go runtime.StartRuntimeCredentialRevocationWake(rootCtx, eventWake, wakeHub)
	}
	if signalBus != nil {
		go runtime.StartRuntimeSignalSubscriber(rootCtx, signalBus, coreInstanceID, wakeHub, runtimeService)
		go runtime.StartRuntimeSignalOutboxWorkerWithWake(
			rootCtx,
			runtime.NewRuntimeSignalOutboxWorker(db.New(pool), signalBus),
			runtime.RuntimeSignalOutboxWorkerConfig{},
			eventWake,
		)
	}
	// Retention deletes only published rows past the window and needs no bus.
	go runtime.StartRuntimeSignalOutboxRetentionWorker(
		rootCtx,
		db.New(pool),
		runtime.RuntimeSignalOutboxRetentionConfig{},
	)
	return presence
}

func configureRuntimeAttachOnly(
	handler *runtime.Handler,
	runtimeService *runtime.Service,
	pool *pgxpool.Pool,
	cfg *config.Config,
	coreInstanceID uuid.UUID,
) *runtime.RuntimeSessionService {
	if handler == nil || runtimeService == nil {
		return nil
	}
	dependencies := runtime.RuntimeHTTPDependencies{
		TokenValidator:   runtimeService,
		TransportPolicy:  runtime.RuntimeAttachOnlyTransportPolicy,
		AdmissionLimiter: runtime.NewRuntimeAdmissionLimiter(runtime.RuntimeAdmissionLimitConfig{}),
		CoreInstanceID:   coreInstanceID,
		AttachOnly:       true,
	}
	if cfg != nil {
		dependencies.TokenOnlyTransport = !cfg.RuntimeMTLSEnabled
		dependencies.MTLSTransition = cfg.RuntimeMTLSTransitionEnabled
		dependencies.WebSocketConcurrency = runtime.RuntimeWebSocketConcurrencyConfig{
			ConnectionMaxInflight: cfg.RuntimeWSConnectionMaxInflight,
			ProcessMaxInflight:    cfg.RuntimeWSProcessMaxInflight,
			LaneQueueDepth:        cfg.RuntimeWSLaneQueueDepth,
		}
	}
	if pool == nil || coreInstanceID == uuid.Nil {
		handler.SetRuntimeDependencies(dependencies)
		return nil
	}
	runtimeService.ConfigureCoreRuntime(coreInstanceID)
	dependencies.DeviceAuthenticator = runtime.NewMTLSRuntimeDeviceAuthenticator(
		runtime.NewDBRuntimeNodeCredentialVerifier(pool),
	)
	dependencies.PrincipalBinder = runtimepki.NewBindingVerifier(pool)
	// Cutover WebSockets can stay attached past the token-use interval; the
	// bookkeeping write is not execution, so it stays inside this boundary.
	dependencies.TokenUsage = runtimeService
	runtimeSessions := runtime.NewRuntimeSessionService(pool, coreInstanceID)
	dependencies.Sessions = runtimeSessions
	handler.SetRuntimeDependencies(dependencies)
	return runtimeSessions
}

// ConfigureGoth initializes OAuth providers and the cookie session store.
func ConfigureGoth(cfg *config.Config) {
	store := sessions.NewCookieStore([]byte(oauthSessionSecret(cfg)))
	store.Options.HttpOnly = true
	store.Options.Secure = cfg.IsProduction()
	store.Options.SameSite = http.SameSiteLaxMode
	store.Options.Path = "/"
	store.MaxAge(600)
	gothic.Store = store

	if cfg.GoogleClientID != "" && cfg.GoogleClientSecret != "" {
		callback := oauthCallbackBaseURL(cfg) + "/api/v1/auth/google/callback"
		provider := gothgoogle.New(cfg.GoogleClientID, cfg.GoogleClientSecret, callback, "email", "profile")
		// Always let the user choose an account, including on repeat sign-ins.
		provider.SetPrompt("select_account")
		goth.UseProviders(provider)
		log.Info().Str("callback", callback).Msg("google oauth configured")
	}
	if cfg.GithubClientID != "" && cfg.GithubClientSecret != "" {
		callback := oauthCallbackBaseURL(cfg) + "/api/v1/auth/github/callback"
		goth.UseProviders(gothgithub.New(cfg.GithubClientID, cfg.GithubClientSecret, callback, "user:email"))
		log.Info().Str("callback", callback).Msg("github oauth configured")
	}
}

func oauthSessionSecret(cfg *config.Config) string {
	if cfg == nil {
		return ""
	}
	if value := strings.TrimSpace(cfg.OAuthSessionSecret); value != "" {
		return value
	}
	return cfg.JWTSecret
}

func oauthCallbackBaseURL(cfg *config.Config) string {
	if cfg == nil {
		return "http://localhost:8080"
	}
	if value := strings.TrimRight(strings.TrimSpace(cfg.OAuthCallbackBaseURL), "/"); value != "" {
		return value
	}
	if value := strings.TrimRight(strings.TrimSpace(cfg.APIURL), "/"); value != "" {
		return value
	}
	return "http://localhost:8080"
}

type skillAdapter struct {
	inner *skill.Service
}

func (a skillAdapter) ListAll(ctx context.Context) ([]db.Skill, error) {
	return a.inner.ListAll(ctx)
}

func (a skillAdapter) RecommendAgentsBySkills(ctx context.Context, skillIDs []string, limit int) ([]task.AgentMatch, error) {
	matches, err := a.inner.RecommendAgentsBySkills(ctx, skillIDs, limit)
	if err != nil {
		return nil, err
	}
	out := make([]task.AgentMatch, len(matches))
	for i := range matches {
		out[i] = task.AgentMatch{AgentID: matches[i].AgentID, MatchCount: matches[i].MatchCount}
	}
	return out, nil
}
