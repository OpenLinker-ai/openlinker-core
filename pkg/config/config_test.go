package config

import (
	"os"
	"strings"
	"testing"
)

func TestCLIAuthTrustedProxyConfiguration(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://test@localhost/test")
	t.Setenv("JWT_SECRET", "test-only")
	for _, value := range []string{"", "127.0.0.1/32,10.2.3.0/24,::1/128"} {
		t.Setenv("CLI_AUTH_TRUSTED_PROXY_CIDRS", value)
		cfg, err := Load()
		if err != nil {
			t.Fatal(err)
		}
		ranges, err := cfg.CLIAuthProxyRanges()
		if err != nil || (value == "" && len(ranges) != 0) || (value != "" && len(ranges) != 3) {
			t.Fatal("wrong proxy ranges", err)
		}
	}
	t.Setenv("CLI_AUTH_TRUSTED_PROXY_CIDRS", "127.0.0.1/32,untrusted-hostname")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "CLI_AUTH_TRUSTED_PROXY_CIDRS") {
		t.Fatal("invalid proxy configuration accepted")
	}
}

func unsetEnv(t *testing.T, key string) {
	t.Helper()
	original, ok := os.LookupEnv(key)
	if err := os.Unsetenv(key); err != nil {
		t.Fatalf("unset %s: %v", key, err)
	}
	t.Cleanup(func() {
		if ok {
			_ = os.Setenv(key, original)
		} else {
			_ = os.Unsetenv(key)
		}
	})
}

func TestEffectiveRuntimeMasterSecret(t *testing.T) {
	tests := []struct {
		name string
		cfg  *Config
		want string
	}{
		{
			name: "prefers explicit runtime master",
			cfg: &Config{
				RuntimePKIMasterSecret: "  runtime-master  ",
				JWTSecret:              "jwt-fallback",
			},
			want: "runtime-master",
		},
		{
			name: "falls back to jwt",
			cfg:  &Config{JWTSecret: "  jwt-fallback  "},
			want: "jwt-fallback",
		},
		{
			name: "nil config",
			cfg:  nil,
			want: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.cfg.EffectiveRuntimeMasterSecret(); got != tt.want {
				t.Fatalf("EffectiveRuntimeMasterSecret() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestLoadAppliesRequiredEnvAndDefaults(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://dev:dev@localhost/openlinker_test")
	t.Setenv("JWT_SECRET", "test-secret")
	t.Setenv("OAUTH_SESSION_SECRET", "oauth-secret")
	t.Setenv("OPENLINKER_INTERNAL_TOKEN", "internal-secret")
	t.Setenv("EXTERNAL_EXECUTION_JWT_CURRENT_PUBLIC_KEY", "base64-public-key")
	t.Setenv("EXTERNAL_EXECUTION_JWT_CURRENT_KEY_ID", "cloud-key-2026-07")
	t.Setenv("EXTERNAL_EXECUTION_JWT_NEXT_PUBLIC_KEY", "base64-next-public-key")
	t.Setenv("EXTERNAL_EXECUTION_JWT_NEXT_KEY_ID", "cloud-key-2026-08")
	t.Setenv("EXTERNAL_EXECUTION_REQUEST_BINDING_REQUIRED", "true")
	t.Setenv("ENV", "production")
	t.Setenv("PORT", "9090")
	t.Setenv("ALLOW_LOCAL_HTTP_ENDPOINTS", "true")
	t.Setenv("OAUTH_CALLBACK_BASE_URL", "https://openlinker.test")
	t.Setenv("OAUTH_ALLOWED_FRONTEND_ORIGINS", "https://*.openlinker.test")
	t.Setenv("LLM_COMPLETE_URL", "https://cloud.internal/llm")
	t.Setenv("OPENLINKER_RELEASE_ID", "20260712-test")
	t.Setenv("OPENLINKER_GIT_SHA", "0123456789abcdef")
	t.Setenv("RUNTIME_HA_MODE", "true")
	unsetEnv(t, "OAUTH_CODE_STORAGE_MODE")
	unsetEnv(t, "RUNTIME_INVOCATION_SIGNING_SECRET")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if !cfg.IsProduction() {
		t.Fatalf("expected production env")
	}
	if cfg.Port != 9090 {
		t.Fatalf("Port = %d", cfg.Port)
	}
	if cfg.ReleaseVersion != "20260712-test" || cfg.ReleaseCommit != "0123456789abcdef" || !cfg.RuntimeHAMode {
		t.Fatalf("unexpected release/HA config: %#v", cfg)
	}
	if cfg.RedisURL != "redis://localhost:6379/0" {
		t.Fatalf("unexpected default RedisURL: %q", cfg.RedisURL)
	}
	if cfg.OAuthCallbackBaseURL != "https://openlinker.test" {
		t.Fatalf("OAuthCallbackBaseURL = %q", cfg.OAuthCallbackBaseURL)
	}
	if cfg.OAuthAllowedFrontendOrigins != "https://*.openlinker.test" {
		t.Fatalf("OAuthAllowedFrontendOrigins = %q", cfg.OAuthAllowedFrontendOrigins)
	}
	if cfg.OAuthSessionSecret != "oauth-secret" {
		t.Fatalf("OAuthSessionSecret = %q", cfg.OAuthSessionSecret)
	}
	if cfg.OAuthCodeStorageMode != "subject-only" {
		t.Fatalf("OAuthCodeStorageMode = %q, want subject-only", cfg.OAuthCodeStorageMode)
	}
	if cfg.InternalToken != "internal-secret" {
		t.Fatalf("InternalToken = %q", cfg.InternalToken)
	}
	if !cfg.ExternalExecutionEnabled() || cfg.ExternalExecutionJWTCurrentPublicKey != "base64-public-key" ||
		cfg.ExternalExecutionJWTCurrentKeyID != "cloud-key-2026-07" || cfg.ExternalExecutionJWTIssuer != "openlinker-cloud" ||
		cfg.ExternalExecutionJWTAudience != "openlinker-core.external-execution" ||
		cfg.ExternalExecutionCallerServiceID != "openlinker-cloud" ||
		!cfg.ExternalExecutionRequestBindingRequired ||
		cfg.ExternalExecutionJWTNextPublicKey != "base64-next-public-key" || cfg.ExternalExecutionJWTNextKeyID != "cloud-key-2026-08" {
		t.Fatalf("external execution config = %#v", cfg)
	}
	if cfg.LLMCompleteURL != "https://cloud.internal/llm" {
		t.Fatalf("LLMCompleteURL = %q", cfg.LLMCompleteURL)
	}
	if cfg.DBMaxConns != 20 || cfg.DBMinConns != 2 || cfg.DBMaxConnLifetimeMinutes != 30 ||
		cfg.DBMaxConnIdleTimeMinutes != 5 || cfg.DBHealthCheckPeriodSeconds != 60 {
		t.Fatalf("unexpected db pool defaults: %#v", cfg)
	}
	if !cfg.AllowLocalHTTPEndpoints {
		t.Fatalf("expected AllowLocalHTTPEndpoints from env")
	}
	if cfg.RuntimeMTLSEnabled || cfg.RuntimeMTLSTransitionEnabled || cfg.RuntimeMTLSPort != 9443 || cfg.RuntimeMTLSMaxConnections != 4096 ||
		cfg.RuntimeMTLSAPIURL != "" || cfg.RuntimePKIMode != "auto" ||
		cfg.RuntimeInvocationSigningKeyID != "current" || len(cfg.RuntimeInvocationSigningSecret) != 64 ||
		cfg.RuntimeWSConnectionMaxInflight != 8 || cfg.RuntimeWSProcessMaxInflight != 16 ||
		cfg.RuntimeWSLaneQueueDepth != 16 {
		t.Fatalf("unexpected runtime mTLS defaults: %#v", cfg)
	}
	if cfg.HTTPRateLimitRate != 50 || cfg.HTTPRateLimitBurst != 200 || cfg.HTTPRateLimitPeriodSec != 1 {
		t.Fatalf("unexpected http rate limit defaults: %#v", cfg)
	}
}

func TestLoadAppliesSafeDevelopmentReleaseDefaults(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://dev:dev@localhost/openlinker_test")
	t.Setenv("JWT_SECRET", "test-secret")
	unsetEnv(t, "OPENLINKER_RELEASE_ID")
	unsetEnv(t, "OPENLINKER_GIT_SHA")
	unsetEnv(t, "RUNTIME_HA_MODE")
	unsetEnv(t, "OAUTH_CODE_STORAGE_MODE")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}
	if cfg.ReleaseVersion != "local" || cfg.ReleaseCommit != "unknown" || cfg.RuntimeHAMode {
		t.Fatalf("release defaults = %q/%q HA=%v", cfg.ReleaseVersion, cfg.ReleaseCommit, cfg.RuntimeHAMode)
	}
}

func TestLoadOAuthCodeStorageMode(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://dev:dev@localhost/openlinker_test")
	t.Setenv("JWT_SECRET", "test-secret")

	for _, mode := range []string{"legacy-jwt", "subject-only"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("OAUTH_CODE_STORAGE_MODE", mode)
			cfg, err := Load()
			if err != nil {
				t.Fatalf("Load(%s) returned error: %v", mode, err)
			}
			if cfg.OAuthCodeStorageMode != mode {
				t.Fatalf("OAuthCodeStorageMode = %q, want %q", cfg.OAuthCodeStorageMode, mode)
			}
		})
	}

	for _, invalid := range []string{
		"subject-only-secret-looking-invalid-value",
		" subject-only ",
		" legacy-jwt ",
	} {
		t.Run("invalid mode fails without echoing value", func(t *testing.T) {
			t.Setenv("OAUTH_CODE_STORAGE_MODE", invalid)
			_, err := Load()
			if err == nil {
				t.Fatalf("Load should reject OAuth code storage mode %q", invalid)
			}
			if !strings.Contains(err.Error(), "OAUTH_CODE_STORAGE_MODE") {
				t.Fatalf("error does not identify OAUTH_CODE_STORAGE_MODE: %v", err)
			}
			if strings.Contains(err.Error(), invalid) {
				t.Fatalf("error echoed the rejected value: %v", err)
			}
		})
	}
}

func TestLoadRequiresDatabaseURLAndJWTSecret(t *testing.T) {
	unsetEnv(t, "DATABASE_URL")
	unsetEnv(t, "JWT_SECRET")

	if _, err := Load(); err == nil {
		t.Fatalf("Load should fail when required env is missing")
	}
}

func TestLoadRejectsInvalidRuntimeWebSocketBounds(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://dev:dev@localhost/openlinker_test")
	t.Setenv("JWT_SECRET", "test-secret")

	for _, test := range []struct {
		name, env, value string
	}{
		{name: "connection zero", env: "RUNTIME_WS_CONNECTION_MAX_INFLIGHT", value: "0"},
		{name: "connection above maximum", env: "RUNTIME_WS_CONNECTION_MAX_INFLIGHT", value: "257"},
		{name: "process zero", env: "RUNTIME_WS_PROCESS_MAX_INFLIGHT", value: "0"},
		{name: "process above maximum", env: "RUNTIME_WS_PROCESS_MAX_INFLIGHT", value: "1025"},
		{name: "queue zero", env: "RUNTIME_WS_LANE_QUEUE_DEPTH", value: "0"},
		{name: "queue above maximum", env: "RUNTIME_WS_LANE_QUEUE_DEPTH", value: "1025"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv(test.env, test.value)
			_, err := Load()
			if err == nil || !strings.Contains(err.Error(), test.env) {
				t.Fatalf("Load error = %v, want %s validation", err, test.env)
			}
		})
	}
}

func TestLoadValidatesCatalogProjection(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://dev:dev@localhost/openlinker_test")
	t.Setenv("JWT_SECRET", "test-secret")
	seed := strings.Repeat("A", 43) + "="
	token := "olr_" + strings.Repeat("t", 40)
	signed := `[{"name":"pub","url":"https://registry.example/registry","consumer":"core","token":"` + token + `","audience":"public","assertion_audience":"https://registry.example/registry","signing_key_id":"k1","signing_key":"` + seed + `"}]`
	unsigned := `[{"name":"pub","url":"https://registry.example/registry","consumer":"core","token":"` + token + `","audience":"public"}]`

	cfg, err := Load()
	if err != nil || cfg.CatalogProjectionRegistry != "" {
		t.Fatalf("projection must stay off by default: %v", err)
	}
	for _, test := range []struct {
		name, registries, registry, public string
		ok                                 bool
	}{
		{"configured", signed, "pub", "https://openlinker.example", true},
		{"public url without registry", signed, "", "https://openlinker.example", false},
		{"unknown registry", signed, "other", "https://openlinker.example", false},
		{"registry without signing", unsigned, "pub", "https://openlinker.example", false},
		{"missing public url", signed, "pub", "", false},
		{"plain http public url", signed, "pub", "http://openlinker.example", false},
		{"public url with query", signed, "pub", "https://openlinker.example/?a=1", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("CATALOG_REGISTRIES", test.registries)
			t.Setenv("CATALOG_PROJECTION_REGISTRY", test.registry)
			t.Setenv("CATALOG_PROJECTION_PUBLIC_URL", test.public)
			_, err := Load()
			if test.ok != (err == nil) {
				t.Fatalf("Load() error = %v, want ok=%v", err, test.ok)
			}
			if err != nil && strings.Contains(err.Error(), seed) {
				t.Fatalf("error echoed the signing key: %v", err)
			}
		})
	}
}

func TestAgentPresenceSwitchAndSharedPhaseEndpoints(t *testing.T) {
	var absent *Config
	if absent.AgentPresenceOn() || absent.SharedPhaseEndpointsEnabled() {
		t.Fatal("a missing configuration must read as switched off")
	}
	off := &Config{}
	if off.AgentPresenceOn() || off.SharedPhaseEndpointsEnabled() {
		t.Fatal("the zero configuration must keep every phase switched off")
	}
	on := &Config{AgentPresenceEnabled: true}
	if !on.AgentPresenceOn() || !on.SharedPhaseEndpointsEnabled() {
		t.Fatal("the Agent presence switch must enable the shared endpoints")
	}

	t.Setenv("DATABASE_URL", "postgres://unused.invalid/openlinker")
	t.Setenv("JWT_SECRET", "agent-presence-config-test-secret")
	loaded, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if loaded.AgentPresenceEnabled {
		t.Fatal("AGENT_PRESENCE_ENABLED must default to false")
	}
	t.Setenv("AGENT_PRESENCE_ENABLED", "true")
	loaded, err = Load()
	if err != nil || !loaded.AgentPresenceEnabled {
		t.Fatalf("AGENT_PRESENCE_ENABLED=true was not applied: %v", err)
	}
}
