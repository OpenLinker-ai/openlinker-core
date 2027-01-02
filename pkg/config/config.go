package config

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"strings"

	"github.com/OpenLinker-ai/openlinker-core/pkg/catalogconfig"
	"github.com/kelseyhightower/envconfig"
)

// Config 集中所有运行时配置。
// 通过 envconfig 从环境变量加载，required 字段缺失时启动失败。
type Config struct {
	// 服务
	Env            string `envconfig:"ENV" default:"development"`
	Port           int    `envconfig:"PORT" default:"8080"`
	ReleaseVersion string `envconfig:"OPENLINKER_RELEASE_ID" default:"local"`
	ReleaseCommit  string `envconfig:"OPENLINKER_GIT_SHA" default:"unknown"`

	// 日志
	LogLevel string `envconfig:"LOG_LEVEL" default:"info"`

	// 数据库 / 缓存
	DatabaseURL                string `envconfig:"DATABASE_URL" required:"true"`
	RedisURL                   string `envconfig:"REDIS_URL" default:"redis://localhost:6379/0"`
	DBMaxConns                 int32  `envconfig:"DB_MAX_CONNS" default:"20"`
	DBMinConns                 int32  `envconfig:"DB_MIN_CONNS" default:"2"`
	DBMaxConnLifetimeMinutes   int    `envconfig:"DB_MAX_CONN_LIFETIME_MINUTES" default:"30"`
	DBMaxConnIdleTimeMinutes   int    `envconfig:"DB_MAX_CONN_IDLE_TIME_MINUTES" default:"5"`
	DBHealthCheckPeriodSeconds int    `envconfig:"DB_HEALTH_CHECK_PERIOD_SECONDS" default:"60"`

	// 鉴权
	JWTSecret          string `envconfig:"JWT_SECRET" required:"true"`
	JWTExpireHours     int    `envconfig:"JWT_EXPIRE_HOURS" default:"24"`
	OAuthSessionSecret string `envconfig:"OAUTH_SESSION_SECRET"`
	// OAuthCodeStorageMode controls only the temporary OAuth handoff row format.
	// subject-only is the post-activation application default. legacy-jwt stays
	// available as an explicit rollback mode for compatibility windows.
	OAuthCodeStorageMode string `envconfig:"OAUTH_CODE_STORAGE_MODE" default:"subject-only"`

	// Google OAuth
	GoogleClientID     string `envconfig:"GOOGLE_OAUTH_CLIENT_ID"`
	GoogleClientSecret string `envconfig:"GOOGLE_OAUTH_CLIENT_SECRET"`

	// GitHub OAuth
	GithubClientID     string `envconfig:"GITHUB_OAUTH_CLIENT_ID"`
	GithubClientSecret string `envconfig:"GITHUB_OAUTH_CLIENT_SECRET"`

	// 前端 URL
	FrontendURL string `envconfig:"FRONTEND_URL"`
	// Run attachments (trial console and service order uploads) live only in
	// this dedicated local directory; unset disables uploads. Multi-instance
	// Core must mount one shared volume and set AttachmentsShared.
	AttachmentsDir               string `envconfig:"OPENLINKER_ATTACHMENTS_DIR"`
	AttachmentsShared            bool   `envconfig:"OPENLINKER_ATTACHMENTS_SHARED" default:"false"`
	AttachmentsPublicOrigin      string `envconfig:"OPENLINKER_ATTACHMENTS_PUBLIC_ORIGIN"`
	AttachmentsOwnerMaxCount     int    `envconfig:"OPENLINKER_ATTACHMENTS_OWNER_MAX_COUNT" default:"40"`
	AttachmentsOwnerMaxBytes     int64  `envconfig:"OPENLINKER_ATTACHMENTS_OWNER_MAX_BYTES" default:"1000000000"`
	AttachmentsInstanceMaxBytes  int64  `envconfig:"OPENLINKER_ATTACHMENTS_INSTANCE_MAX_BYTES" default:"10000000000"`
	AttachmentsUnboundTTLSeconds int    `envconfig:"OPENLINKER_ATTACHMENTS_UNBOUND_TTL_SECONDS" default:"86400"`
	// Only these proxy networks may supply client IPs for CLI login rate limits.
	// Empty means the direct peer; no private or loopback ranges are implicit.
	CLIAuthTrustedProxyCIDRs    []string `envconfig:"CLI_AUTH_TRUSTED_PROXY_CIDRS"`
	APIURL                      string   `envconfig:"API_URL" default:"http://localhost:8080"`
	OAuthCallbackBaseURL        string   `envconfig:"OAUTH_CALLBACK_BASE_URL"`
	OAuthAllowedFrontendOrigins string   `envconfig:"OAUTH_ALLOWED_FRONTEND_ORIGINS"`
	// InternalToken 保护 /internal/user-tokens/introspect，并可复用于 Core
	// 与受信任私有服务（如 LLM 代理）的内部鉴权。不使用内部接口可留空。
	InternalToken string `envconfig:"OPENLINKER_INTERNAL_TOKEN"`

	// External Execution uses a dedicated asymmetric service identity. It is
	// intentionally independent from JWT_SECRET and OPENLINKER_INTERNAL_TOKEN.
	// When the public key is empty the optional internal API is not mounted.
	ExternalExecutionJWTCurrentKeyID     string `envconfig:"EXTERNAL_EXECUTION_JWT_CURRENT_KEY_ID" default:"current"`
	ExternalExecutionJWTCurrentPublicKey string `envconfig:"EXTERNAL_EXECUTION_JWT_CURRENT_PUBLIC_KEY"`
	ExternalExecutionJWTNextKeyID        string `envconfig:"EXTERNAL_EXECUTION_JWT_NEXT_KEY_ID"`
	ExternalExecutionJWTNextPublicKey    string `envconfig:"EXTERNAL_EXECUTION_JWT_NEXT_PUBLIC_KEY"`
	ExternalExecutionJWTIssuer           string `envconfig:"EXTERNAL_EXECUTION_JWT_ISSUER" default:"openlinker-cloud"`
	ExternalExecutionJWTAudience         string `envconfig:"EXTERNAL_EXECUTION_JWT_AUDIENCE" default:"openlinker-core.external-execution"`
	// Fixed to the migration-074 legacy namespace until an explicit rekey migration exists.
	ExternalExecutionCallerServiceID        string `envconfig:"EXTERNAL_EXECUTION_CALLER_SERVICE_ID" default:"openlinker-cloud"`
	ExternalExecutionRequestBindingRequired bool   `envconfig:"EXTERNAL_EXECUTION_REQUEST_BINDING_REQUIRED" default:"false"`

	// A2A gRPC binding. Disabled by default so existing HTTP deployments do not
	// need to expose an additional HTTP/2 port.
	A2AGRPCEnabled   bool   `envconfig:"A2A_GRPC_ENABLED" default:"false"`
	A2AGRPCPort      int    `envconfig:"A2A_GRPC_PORT" default:"9090"`
	A2AGRPCPublicURL string `envconfig:"A2A_GRPC_PUBLIC_URL"`

	// LLMCompleteURL 指向内部 LLM 代理服务（openlinker.ai 云端部署使用）。
	// 自托管用户应配置 LLMOpenAIURL + LLMOpenAIAPIKey 直连 OpenAI 兼容接口；
	// 两者均未配置时，task 路由自动降级到关键词规则匹配。
	LLMCompleteURL string `envconfig:"LLM_COMPLETE_URL"`
	// LLMOpenAIURL 是 OpenAI 兼容 API 的 base URL，例如 https://api.openai.com/v1 或任意 OpenAI 兼容代理。
	// 当 LLMCompleteURL 为空时生效，供自托管用户直连 LLM。
	LLMOpenAIURL string `envconfig:"LLM_OPENAI_URL"`
	// LLMOpenAIAPIKey 是 LLMOpenAIURL 对应的 API Key。
	LLMOpenAIAPIKey string `envconfig:"LLM_OPENAI_API_KEY"`
	// LLMOpenAIModel 指定调用的模型名称，默认 gpt-4o-mini。
	LLMOpenAIModel string `envconfig:"LLM_OPENAI_MODEL" default:"gpt-4o-mini"`

	// 监控
	SentryDSN string `envconfig:"SENTRY_DSN"`

	// Runtime parameters.
	RunTimeoutSeconds int `envconfig:"RUN_TIMEOUT_SECONDS" default:"60"`
	// Concurrent read-only Browser observations one Core instance will hold.
	// Each one pins an in-process frame buffer and a Runtime lease, so the
	// ceiling is a deployment decision rather than whatever the database allows.
	BrowserObservationQuota int  `envconfig:"BROWSER_OBSERVATION_QUOTA" default:"32"`
	AllowLocalHTTPEndpoints bool `envconfig:"ALLOW_LOCAL_HTTP_ENDPOINTS" default:"false"`
	// Agent Runtime device traffic uses Agent Token-only HTTPS by default.
	// Core-terminated mTLS is an explicit high-security mode. In auto mode Core
	// owns the CA and server certificate; the legacy file fields remain an
	// explicit external-PKI compatibility mode.
	RuntimeMTLSTransitionEnabled bool   `envconfig:"RUNTIME_MTLS_TRANSITION_ENABLED" default:"false"`
	RuntimeMTLSEnabled           bool   `envconfig:"RUNTIME_MTLS_ENABLED" default:"false"`
	RuntimeMTLSPort              int    `envconfig:"RUNTIME_MTLS_PORT" default:"9443"`
	RuntimeMTLSMaxConnections    int    `envconfig:"RUNTIME_MTLS_MAX_CONNECTIONS" default:"4096"`
	RuntimeMTLSAPIURL            string `envconfig:"RUNTIME_MTLS_API_URL"`
	RuntimePKIMode               string `envconfig:"RUNTIME_PKI_MODE" default:"auto"`
	RuntimePKIMasterSecret       string `envconfig:"RUNTIME_PKI_MASTER_SECRET"`
	RuntimeMTLSCertFile          string `envconfig:"RUNTIME_MTLS_CERT_FILE"`
	RuntimeMTLSKeyFile           string `envconfig:"RUNTIME_MTLS_KEY_FILE"`
	RuntimeMTLSClientCAFile      string `envconfig:"RUNTIME_MTLS_CLIENT_CA_FILE"`
	// Runtime WebSocket data messages retain per-Attempt FIFO ordering while
	// independent Attempts may execute within these bounded limits.
	RuntimeWSConnectionMaxInflight int `envconfig:"RUNTIME_WS_CONNECTION_MAX_INFLIGHT" default:"8"`
	RuntimeWSProcessMaxInflight    int `envconfig:"RUNTIME_WS_PROCESS_MAX_INFLIGHT" default:"16"`
	RuntimeWSLaneQueueDepth        int `envconfig:"RUNTIME_WS_LANE_QUEUE_DEPTH" default:"16"`
	// RuntimeHAMode selects the Redis-backed cross-instance signal dependency.
	// PostgreSQL remains the fact source and its workers continue if Redis is
	// unavailable; production HA readiness fails closed until Redis recovers.
	RuntimeHAMode bool `envconfig:"RUNTIME_HA_MODE" default:"false"`
	// Domain-separated from JWT_SECRET by default so Runtime needs no extra
	// bootstrap secret. An explicit value remains available for independent
	// rotation without invalidating user sessions.
	RuntimeInvocationSigningKeyID          string `envconfig:"RUNTIME_INVOCATION_SIGNING_KEY_ID" default:"current"`
	RuntimeInvocationSigningSecret         string `envconfig:"RUNTIME_INVOCATION_SIGNING_SECRET"`
	RuntimeInvocationPreviousSigningKeyID  string `envconfig:"RUNTIME_INVOCATION_PREVIOUS_SIGNING_KEY_ID"`
	RuntimeInvocationPreviousSigningSecret string `envconfig:"RUNTIME_INVOCATION_PREVIOUS_SIGNING_SECRET"`
	HTTPRateLimitRate                      int    `envconfig:"HTTP_RATE_LIMIT_RATE" default:"50"`
	HTTPRateLimitBurst                     int    `envconfig:"HTTP_RATE_LIMIT_BURST" default:"200"`
	HTTPRateLimitPeriodSec                 int    `envconfig:"HTTP_RATE_LIMIT_PERIOD_SECONDS" default:"1"`

	// Agent availability monitor.
	AvailabilityMonitorEnabled             bool `envconfig:"AVAILABILITY_MONITOR_ENABLED" default:"true"`
	AvailabilityMonitorIntervalSeconds     int  `envconfig:"AVAILABILITY_MONITOR_INTERVAL_SECONDS" default:"300"`
	AvailabilityMonitorInitialDelaySeconds int  `envconfig:"AVAILABILITY_MONITOR_INITIAL_DELAY_SECONDS" default:"60"`
	AvailabilityMonitorStaleSeconds        int  `envconfig:"AVAILABILITY_MONITOR_STALE_SECONDS" default:"900"`
	AvailabilityMonitorBatchSize           int  `envconfig:"AVAILABILITY_MONITOR_BATCH_SIZE" default:"20"`

	// Registry / Bridge proxy run timeout worker.
	RegistryProxyRunWorkerEnabled         bool `envconfig:"REGISTRY_PROXY_RUN_WORKER_ENABLED" default:"true"`
	RegistryProxyRunWorkerIntervalSeconds int  `envconfig:"REGISTRY_PROXY_RUN_WORKER_INTERVAL_SECONDS" default:"30"`
	RegistryProxyRunTimeoutSeconds        int  `envconfig:"REGISTRY_PROXY_RUN_TIMEOUT_SECONDS" default:"900"`

	// Workflow async run worker.
	WorkflowRunWorkerEnabled         bool `envconfig:"WORKFLOW_RUN_WORKER_ENABLED" default:"true"`
	WorkflowRunWorkerIntervalSeconds int  `envconfig:"WORKFLOW_RUN_WORKER_INTERVAL_SECONDS" default:"10"`
	WorkflowRunStaleSeconds          int  `envconfig:"WORKFLOW_RUN_STALE_SECONDS" default:"1800"`
	WorkflowRunClaimBurst            int  `envconfig:"WORKFLOW_RUN_CLAIM_BURST" default:"5"`
	WorkflowRunMaxConcurrent         int  `envconfig:"WORKFLOW_RUN_MAX_CONCURRENT" default:"8"`
	WorkflowRunParallelism           int  `envconfig:"WORKFLOW_RUN_PARALLELISM" default:"4"`
	WorkflowNodeTimeoutSeconds       int  `envconfig:"WORKFLOW_NODE_TIMEOUT_SECONDS" default:"1800"`
	WorkflowMaxNodes                 int  `envconfig:"WORKFLOW_MAX_NODES" default:"30"`
	WorkflowMaxEdges                 int  `envconfig:"WORKFLOW_MAX_EDGES" default:"60"`

	CatalogRegistries          string `envconfig:"CATALOG_REGISTRIES"`
	CatalogProjectionRegistry  string `envconfig:"CATALOG_PROJECTION_REGISTRY"`
	CatalogProjectionPublicURL string `envconfig:"CATALOG_PROJECTION_PUBLIC_URL"`

	AgentPresenceEnabled    bool   `envconfig:"AGENT_PRESENCE_ENABLED" default:"false"`
	AgentSharingMode        string `envconfig:"AGENT_SHARING_MODE" default:"off"`
	WorkItemsMode           string `envconfig:"WORK_ITEMS_MODE" default:"off"`
	WorkSourcesEnabled      bool   `envconfig:"WORK_SOURCES_ENABLED" default:"false"`
	WorkP1SourcesEnabled    bool   `envconfig:"WORK_P1_SOURCES_ENABLED" default:"false"`
	WorkNoticesEnabled      bool   `envconfig:"WORK_NOTICES_ENABLED" default:"false"`
	WorkExtensions          string `envconfig:"WORK_EXTENSIONS"`
	WorkPilotUsers          string `envconfig:"WORK_PILOT_USERS"`
	WorkBindingSecret       string `envconfig:"WORK_BINDING_SECRET"`
	WorkDeploymentID        string `envconfig:"WORK_DEPLOYMENT_ID"`
	WorkNextFeatures        string `envconfig:"WORK_NEXT_FEATURES"`
	WorkNextPilotUsers      string `envconfig:"WORK_NEXT_PILOT_USERS"`
	WorkPushVAPIDPrivateKey string `envconfig:"WORK_PUSH_VAPID_PRIVATE_KEY"`
	WorkPushSubject         string `envconfig:"WORK_PUSH_SUBJECT"`
	WorkPushServices        string `envconfig:"WORK_PUSH_SERVICES"`
	WorkPushGeneration      int64  `envconfig:"WORK_PUSH_GENERATION"`
	WorkLoginAllowedOrigins string `envconfig:"WORK_LOGIN_ALLOWED_ORIGINS"`
	PublicCoreWebURL        string `envconfig:"PUBLIC_CORE_WEB_URL"`
	WorkCheckRegistry       string `envconfig:"WORK_CHECK_REGISTRY"`
}

func (cfg *Config) AgentPresenceOn() bool {
	return cfg != nil && cfg.AgentPresenceEnabled
}

func (cfg *Config) SharedPhaseEndpointsEnabled() bool {
	return cfg.AgentPresenceOn() || cfg.AgentSharingOn()
}

// Load 从环境变量加载配置。
func Load() (*Config, error) {
	var cfg Config
	if err := envconfig.Process("", &cfg); err != nil {
		return nil, fmt.Errorf("load config: %w", err)
	}
	mode, err := normalizeOAuthCodeStorageMode(cfg.OAuthCodeStorageMode)
	if err != nil {
		return nil, fmt.Errorf("load config: %w", err)
	}
	cfg.OAuthCodeStorageMode = mode
	if cfg.WorkLoginAllowedOrigins == "" {
		cfg.WorkLoginAllowedOrigins = cfg.PublicCoreWebURL
	}
	if err := cfg.ValidateCollaboration(); err != nil {
		return nil, fmt.Errorf("load config: %w", err)
	}
	if err := normalizeRuntimePKIConfig(&cfg); err != nil {
		return nil, fmt.Errorf("load config: %w", err)
	}
	if err := validateRuntimeWebSocketConfig(&cfg); err != nil {
		return nil, fmt.Errorf("load config: %w", err)
	}
	if _, err := cfg.CLIAuthProxyRanges(); err != nil {
		return nil, fmt.Errorf("load config: %w", err)
	}
	registries, err := catalogconfig.Parse(cfg.CatalogRegistries)
	if err != nil {
		return nil, fmt.Errorf("load config: %w", err)
	}
	if _, err := catalogconfig.Projection(registries, cfg.CatalogProjectionRegistry, cfg.CatalogProjectionPublicURL); err != nil {
		return nil, fmt.Errorf("load config: %w", err)
	}
	return &cfg, nil
}

func (cfg *Config) CLIAuthProxyRanges() ([]*net.IPNet, error) {
	var ranges []*net.IPNet
	for _, raw := range cfg.CLIAuthTrustedProxyCIDRs {
		_, network, err := net.ParseCIDR(strings.TrimSpace(raw))
		if err != nil {
			return nil, fmt.Errorf("CLI_AUTH_TRUSTED_PROXY_CIDRS must contain only CIDRs")
		}
		ranges = append(ranges, network)
	}
	return ranges, nil
}

func validateRuntimeWebSocketConfig(cfg *Config) error {
	if cfg == nil {
		return nil
	}
	checks := []struct {
		name       string
		value, max int
	}{
		{name: "RUNTIME_WS_CONNECTION_MAX_INFLIGHT", value: cfg.RuntimeWSConnectionMaxInflight, max: 256},
		{name: "RUNTIME_WS_PROCESS_MAX_INFLIGHT", value: cfg.RuntimeWSProcessMaxInflight, max: 1024},
		{name: "RUNTIME_WS_LANE_QUEUE_DEPTH", value: cfg.RuntimeWSLaneQueueDepth, max: 1024},
	}
	for _, check := range checks {
		if check.value < 1 || check.value > check.max {
			return fmt.Errorf("%s must be between 1 and %d", check.name, check.max)
		}
	}
	return nil
}

func normalizeRuntimePKIConfig(cfg *Config) error {
	if cfg == nil {
		return nil
	}
	cfg.RuntimePKIMode = strings.ToLower(strings.TrimSpace(cfg.RuntimePKIMode))
	if cfg.RuntimePKIMode == "" {
		cfg.RuntimePKIMode = "auto"
	}
	if cfg.RuntimePKIMode != "auto" && cfg.RuntimePKIMode != "files" {
		return fmt.Errorf("RUNTIME_PKI_MODE must be auto or files")
	}
	if cfg.RuntimeMTLSTransitionEnabled && cfg.RuntimePKIMode != "auto" {
		return fmt.Errorf("RUNTIME_MTLS_TRANSITION_ENABLED requires RUNTIME_PKI_MODE=auto")
	}
	if strings.TrimSpace(cfg.RuntimeInvocationSigningSecret) == "" {
		if strings.TrimSpace(cfg.JWTSecret) == "" {
			return fmt.Errorf("RUNTIME_INVOCATION_SIGNING_SECRET cannot be derived without JWT_SECRET")
		}
		digest := sha256.Sum256([]byte("openlinker/runtime-invocation/signing/v1\x00" + cfg.JWTSecret))
		cfg.RuntimeInvocationSigningSecret = hex.EncodeToString(digest[:])
	}
	if !cfg.RuntimeMTLSListenerEnabled() || strings.TrimSpace(cfg.RuntimeMTLSAPIURL) != "" {
		return nil
	}
	origin, err := DeriveRuntimePublicOrigin(cfg.APIURL, cfg.RuntimeMTLSPort)
	if err != nil {
		return err
	}
	cfg.RuntimeMTLSAPIURL = origin
	return nil
}

func normalizeOAuthCodeStorageMode(value string) (string, error) {
	switch value {
	case "":
		return "subject-only", nil
	case "legacy-jwt":
		return "legacy-jwt", nil
	case "subject-only":
		return "subject-only", nil
	default:
		return "", fmt.Errorf("OAUTH_CODE_STORAGE_MODE is invalid")
	}
}

// EffectiveRuntimeMasterSecret returns the stable root secret shared by
// domain-separated Runtime derivations. RUNTIME_PKI_MASTER_SECRET is preferred
// when configured; JWT_SECRET remains the zero-touch development/self-hosted
// fallback used by the existing automatic Runtime PKI.
//
// Changing the effective value invalidates persistent Runtime material derived
// from it, including automatic PKI authorities and Browser principal scopes.
func (c *Config) EffectiveRuntimeMasterSecret() string {
	if c == nil {
		return ""
	}
	if secret := strings.TrimSpace(c.RuntimePKIMasterSecret); secret != "" {
		return secret
	}
	return strings.TrimSpace(c.JWTSecret)
}

// IsProduction 是否生产环境。
func (c *Config) IsProduction() bool {
	return c.Env == "production"
}

func (c *Config) ExternalExecutionEnabled() bool {
	return c != nil && strings.TrimSpace(c.ExternalExecutionJWTCurrentPublicKey) != ""
}

// RuntimeMTLSListenerEnabled preserves global enforcement while allowing an
// explicit, per-identity transition on the same strictly authenticated listener.
func (c *Config) RuntimeMTLSListenerEnabled() bool {
	return c != nil && (c.RuntimeMTLSEnabled || c.RuntimeMTLSTransitionEnabled)
}

// RuntimeAuthenticationPolicyID is public, non-secret process evidence. Every
// Core authorizing an authentication operation must advertise the same policy.
func (c *Config) RuntimeAuthenticationPolicyID() string {
	if c == nil {
		return ""
	}
	origin := strings.TrimSpace(c.RuntimeMTLSAPIURL)
	mode := "token_only"
	if c.RuntimeMTLSEnabled {
		mode = "mtls"
	} else if c.RuntimeMTLSTransitionEnabled {
		mode = "transition"
	}
	if mode == "token_only" {
		origin = ""
	}
	digest := sha256.Sum256([]byte("openlinker/runtime-authentication-policy/v1\x00" + mode + "\x00" + origin + "\x00" + c.RuntimePKIMode))
	return hex.EncodeToString(digest[:])
}
