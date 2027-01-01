package migrationinit

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCoreMigrationDirectoryContainsCurrentInitializerAndSupportedForwardMigration(t *testing.T) {
	paths, err := filepath.Glob("../../migrations/*.sql")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{
		"104_workflow_execution_attempts.up.sql":       true,
		"104_workflow_execution_attempts.down.sql":     true,
		"103_workflow_admission_drain.up.sql":          true,
		"103_workflow_admission_drain.down.sql":        true,
		"102_agent_mcp_transport.up.sql":               true,
		"102_agent_mcp_transport.down.sql":             true,
		"101_runtime_signal_outbox_retention.up.sql":   true,
		"101_runtime_signal_outbox_retention.down.sql": true,
		"100_runtime_mtls_transition.up.sql":           true,
		"109_agent_presence_notifications.up.sql":      true,
		"109_agent_presence_notifications.down.sql":    true,
		"108_registry_projection.up.sql":               true,
		"108_registry_projection.down.sql":             true,
		"107_registry_catalog_sources.up.sql":          true,
		"107_registry_catalog_sources.down.sql":        true,
		"106_workflow_run_revision.up.sql":             true,
		"106_workflow_run_revision.down.sql":           true,
		"105_workflow_versions.up.sql":                 true,
		"105_workflow_versions.down.sql":               true,
		"100_runtime_mtls_transition.down.sql":         true,
		"099_runtime_node_upgrade_features.up.sql":     true,
		"099_runtime_node_upgrade_features.down.sql":   true,
		"098_agent_mcp_bindings.up.sql":                true,
		"098_agent_mcp_bindings.down.sql":              true,
		"097_resource_metadata.up.sql":                 true,
		"097_resource_metadata.down.sql":               true,
		"096_skill_package_publication.up.sql":         true,
		"096_skill_package_publication.down.sql":       true,
		"095_runtime_node_upgrade.up.sql":              true,
		"095_runtime_node_upgrade.down.sql":            true,
		"086_current_schema_init.up.sql":               true,
		"086_current_schema_init_verify.sql":           true,
		"087_browser_agent_execution_profile.up.sql":   true,
		"088_browser_human_control.up.sql":             true,
		"089_user_jwt_token_version.up.sql":            true,
		"090_task_callback_owner_index.up.sql":         true,
		"091_browser_interaction_policy.up.sql":        true,
		"092_browser_observation_audit.up.sql":         true,
		"093_skill_packages.up.sql":                    true,
		"094_cli_login.up.sql":                         true,
		"094_cli_login.down.sql":                       true,
	}
	for version := int64(110); version <= CoreVersion; version++ {
		source, ok := coreMigrationSources[version]
		if !ok {
			t.Fatalf("migration %d is missing from the manifest", version)
		}
		for _, direction := range []string{"up", "down"} {
			want[fmt.Sprintf("%03d_%s.%s.sql", version, source.Name, direction)] = true
		}
	}
	if len(paths) != len(want) {
		t.Fatalf("migration SQL files = %v, want only current initializer and verifier", paths)
	}
	for _, path := range paths {
		if !want[filepath.Base(path)] {
			t.Fatalf("unexpected executable migration file %s", path)
		}
	}
}

func TestBrowserInteractionPolicyForwardMigrationIsBoundedAndAuditable(t *testing.T) {
	up := readInitializer(t, "../../migrations/091_browser_interaction_policy.up.sql")
	for _, fragment := range []string{
		"SET LOCAL lock_timeout = '5s'",
		"ADD COLUMN interaction_policy text DEFAULT 'restricted'::text NOT NULL",
		"ADD COLUMN browser_mutation_origins text[] DEFAULT ARRAY[]::text[] NOT NULL",
		"ADD COLUMN interaction_policy_generation bigint DEFAULT 1 NOT NULL",
		"interaction_policy_changed_by_user_id = agent.creator_id",
		"runtime_agent_execution_profiles_mutation_origins_consistent",
		"runtime_agent_execution_profiles_policy_changed_by_user_id_fkey",
		"CREATE TABLE public.runtime_agent_browser_policy_intents",
		"runtime_agent_browser_policy_intents_origins_consistent",
		"agents_browser_execution_profile_runtime",
	} {
		if !strings.Contains(up, fragment) {
			t.Fatalf("Browser interaction-policy migration missing %q", fragment)
		}
	}
	for _, forbidden := range []string{"IF NOT EXISTS", "DO $$", "EXECUTE "} {
		if strings.Contains(up, forbidden) {
			t.Fatalf("Browser interaction-policy migration hides its transition with %q", forbidden)
		}
	}
}

func TestJWTTokenVersionForwardMigrationIsBoundedAndAuditable(t *testing.T) {
	up := readInitializer(t, "../../migrations/089_user_jwt_token_version.up.sql")
	for _, fragment := range []string{
		"SET LOCAL lock_timeout = '5s'",
		"SET LOCAL statement_timeout = '30s'",
		"ADD COLUMN token_version bigint DEFAULT 0 NOT NULL",
		"CONSTRAINT users_token_version_nonnegative",
		"CHECK (token_version >= 0) NOT VALID",
		"VALIDATE CONSTRAINT users_token_version_nonnegative",
	} {
		if !strings.Contains(up, fragment) {
			t.Fatalf("JWT token-version migration missing %q", fragment)
		}
	}
	for _, forbidden := range []string{"IF NOT EXISTS", "DO $$", "UPDATE public.users"} {
		if strings.Contains(up, forbidden) {
			t.Fatalf("JWT token-version migration hides or duplicates its transition with %q", forbidden)
		}
	}
}

func TestTaskCallbackOwnerIndexForwardMigrationIsConcurrentAndExact(t *testing.T) {
	up := readInitializer(t, "../../migrations/090_task_callback_owner_index.up.sql")
	for _, fragment := range []string{
		"CREATE INDEX CONCURRENTLY idx_task_callback_subscriptions_owner",
		"(owner_user_id, updated_at DESC, created_at DESC)",
		"WHERE status <> 'deleted'",
	} {
		if !strings.Contains(up, fragment) {
			t.Fatalf("task callback owner-index migration missing %q", fragment)
		}
	}
	for _, forbidden := range []string{"IF NOT EXISTS", "DO $$", "BEGIN;", "SET "} {
		if strings.Contains(up, forbidden) {
			t.Fatalf("concurrent callback index migration contains forbidden %q", forbidden)
		}
	}
}

func TestRuntimeSignalOutboxRetentionIndexMigrationIsConcurrentAndExact(t *testing.T) {
	up := readInitializer(t, "../../migrations/101_runtime_signal_outbox_retention.up.sql")
	for _, fragment := range []string{
		"CREATE INDEX CONCURRENTLY idx_runtime_signal_outbox_published_retention",
		"ON public.runtime_signal_outbox",
		"(published_at, id)",
		"WHERE status = 'published'",
	} {
		if !strings.Contains(up, fragment) {
			t.Fatalf("signal outbox retention index migration missing %q", fragment)
		}
	}
	// CREATE INDEX CONCURRENTLY cannot run in a transaction block, and a
	// second statement would make golang-migrate send one.
	for _, forbidden := range []string{"IF NOT EXISTS", "DO $$", "BEGIN;", "SET ", "DELETE ", "runtime_schema_contracts"} {
		if strings.Contains(up, forbidden) {
			t.Fatalf("concurrent retention index migration contains forbidden %q", forbidden)
		}
	}
	if strings.Count(up, ";") != 1 {
		t.Fatalf("retention index migration must be a single statement:\n%s", up)
	}
	down := readInitializer(t, "../../migrations/101_runtime_signal_outbox_retention.down.sql")
	if strings.TrimSpace(down) != "DROP INDEX CONCURRENTLY public.idx_runtime_signal_outbox_published_retention;" {
		t.Fatalf("retention index rollback must drop exactly the 101 index:\n%s", down)
	}
}

func TestBrowserHumanControlForwardMigrationIsSingleAuditableTransition(t *testing.T) {
	up := readInitializer(
		t,
		"../../migrations/088_browser_human_control.up.sql",
	)
	for _, fragment := range []string{
		"CREATE TABLE public.browser_run_controls",
		"browser_run_controls_human_consistent",
		"browser_run_controls_expiry_idx",
		"CREATE TABLE public.browser_human_control_audits",
		"browser_human_control_audits_counts_nonnegative",
		"browser_human_control_audits_run_created_idx",
	} {
		if !strings.Contains(up, fragment) {
			t.Fatalf("Browser human-control migration missing %q", fragment)
		}
	}
	for _, forbidden := range []string{
		"IF NOT EXISTS",
		"DO $$",
		"EXECUTE ",
	} {
		if strings.Contains(up, forbidden) {
			t.Fatalf(
				"Browser human-control migration hides or duplicates its transition with %q",
				forbidden,
			)
		}
	}
}

func TestBrowserAgentExecutionProfileForwardMigrationIsSingleAuditableTransition(t *testing.T) {
	up := readInitializer(
		t,
		"../../migrations/087_browser_agent_execution_profile.up.sql",
	)
	for _, fragment := range []string{
		"ADD COLUMN browser_execution_profile",
		"agents_browser_execution_profile_private",
		"CREATE TABLE public.runtime_agent_execution_profiles",
		"runtime_agent_execution_profiles_reset_consistent",
		"runtime_agent_execution_profiles_credential_id_fkey",
		"runtime_agent_execution_profiles_reset_by_user_id_fkey",
		"CREATE INDEX runtime_agent_execution_profiles_browser_idx",
	} {
		if !strings.Contains(up, fragment) {
			t.Fatalf("Browser Agent profile migration missing %q", fragment)
		}
	}
	for _, forbidden := range []string{
		"IF NOT EXISTS",
		"DO $$",
		"EXECUTE ",
	} {
		if strings.Contains(up, forbidden) {
			t.Fatalf(
				"Browser Agent profile migration hides or duplicates its transition with %q",
				forbidden,
			)
		}
	}
}

func TestCoreFoundationalInitializerContainsPredecessorContracts(t *testing.T) {
	up := readInitializer(t, "../../migrations/086_current_schema_init.up.sql")
	for _, fragment := range []string{
		"CREATE TABLE public.runtime_node_bindings",
		"binding_mode text DEFAULT 'mtls'::text NOT NULL",
		"CREATE TABLE public.runtime_node_certificates",
		"certificate_chain_pem text",
		"CREATE INDEX idx_runtime_node_certificates_retention",
		"CREATE INDEX idx_run_events_metric_cursor",
		"CREATE INDEX idx_runtime_sessions_credential_lifecycle",
		"CREATE FUNCTION public.emit_event_wake_notification()",
		"CREATE FUNCTION public.emit_external_execution_wake_notification()",
		"CREATE FUNCTION public.enforce_run_attempt_runtime_attachment_evidence()",
		"CREATE TABLE public.external_execution_keys",
		"CREATE TABLE public.external_execution_cancellations",
		"CREATE TABLE public.workflow_run_cancellations",
		"CREATE TABLE public.workflow_step_launches",
		"expected_contract_hash text",
		"input_schema_fingerprint bytea",
		"CREATE TABLE public.oauth_login_codes",
		"jwt text,",
		"scopes text[] DEFAULT ARRAY['agents:run'::text] NOT NULL",
		"ADD CONSTRAINT api_keys_pkey PRIMARY KEY (id)",
		"ADD CONSTRAINT api_keys_user_id_fkey FOREIGN KEY (user_id)",
		"INSERT INTO public.runtime_wire_contracts",
		"INSERT INTO public.runtime_schema_contracts",
		"(79, '079_runtime_attempt_transport_evidence'",
	} {
		if !strings.Contains(up, fragment) {
			t.Fatalf("Core initializer missing %q", fragment)
		}
	}
	for _, forbidden := range []string{
		"\nLOCK TABLE ",
		"\nSELECT pg_advisory_xact_lock",
		"CREATE INDEX CONCURRENTLY",
		"ALTER COLUMN jwt SET NOT NULL",
	} {
		if strings.Contains(up, forbidden) {
			t.Fatalf("Core initializer contains transition-only statement %q", forbidden)
		}
	}
	for _, futureCatalog := range []string{
		"runtime_agent_execution_profiles",
		"browser_execution_profile",
		"browser_run_controls",
		"browser_human_control_audits",
	} {
		if strings.Contains(up, futureCatalog) {
			t.Fatalf(
				"Core version 086 predecessor contains later Browser catalog %q",
				futureCatalog,
			)
		}
	}
}

func TestCoreInitializerVerifierCoversCatalogAndSeedState(t *testing.T) {
	verify := readInitializer(t, "../../migrations/086_current_schema_init_verify.sql")
	for _, fragment := range []string{
		fmt.Sprintf("public_tables <> %d", CurrentCoreShape().Tables),
		fmt.Sprintf("public_columns <> %d", CurrentCoreShape().Columns),
		fmt.Sprintf("public_constraints <> %d", CurrentCoreShape().Constraints),
		fmt.Sprintf("public_indexes <> %d", CurrentCoreShape().Indexes),
		fmt.Sprintf("public_triggers <> %d", CurrentCoreShape().Triggers),
		fmt.Sprintf("public_functions <> %d", CurrentCoreShape().GuardFunctions),
		"NOT IN ('schema_migrations', 'schema_migrations_cloud')",
		"Core initializer built-in skills are incomplete",
		"Core Runtime schema contract initialization is inconsistent",
		"count(*) FROM runtime_schema_contracts) <> 15",
		"112_interaction_requests",
		"110_agent_collaboration",
		"public.work_mode",
		"public.work_accounts",
		"public.work_sessions",
		"public.work_flows",
		"work_private_effect",
		"work_private_webhook",
		"work_private_delivery",
		"public.work_parts",
		"public.work_file_limits",
		"public.work_file_chunks",
		"public.work_plans",
		"public.work_inbox_state",
		"public.work_metric_publications",
		"public.work_metric_waits",
		"pilot_generation",
		"work_metric_pilot_list",
		"work_metric_pilot_exception",
		"work_metric_clear",
		"tgenabled",
		"Core Runtime wire contract initialization is inconsistent",
		"idx_runtime_node_certificates_retention",
		"idx_runtime_sessions_credential_lifecycle",
		"runtime_agent_execution_profiles_browser_idx",
		"browser_run_controls_expiry_idx",
		"browser_human_control_audits_run_created_idx",
		"idx_task_callback_subscriptions_owner",
		"index_metadata.indisvalid",
		"idx_task_callback_subscriptions_owner is missing or invalid",
		"idx_runtime_signal_outbox_published_retention",
		"idx_runtime_signal_outbox_published_retention is missing or invalid",
		"NOT (index_metadata.indisvalid AND index_metadata.indisready)",
		"agents_browser_execution_profile_private",
		"agents_browser_execution_profile_runtime",
		"runtime_agent_execution_profiles_interaction_policy_valid",
		"runtime_agent_profiles_policy_generation_positive",
		"runtime_agent_execution_profiles_mutation_origins_consistent",
		"runtime_agent_execution_profiles_policy_changed_by_user_id_fkey",
		"runtime_agent_browser_policy_intents_pkey",
		"runtime_agent_browser_policy_intents_origins_consistent",
		"users_token_version_nonnegative",
		"column_name = 'token_version'",
		"skill_packages_visibility_valid",
		"skill_packages_public_listing",
		"skill_package_versions_published",
		"skill_packages_owner_source",
	} {
		if !strings.Contains(verify, fragment) {
			t.Fatalf("Core initializer verifier missing %q", fragment)
		}
	}
}

func TestSkillPackagePublicationMigrationIsBoundedAndForwardOnly(t *testing.T) {
	up := readInitializer(t, "../../migrations/096_skill_package_publication.up.sql")
	for _, fragment := range []string{
		"SET LOCAL lock_timeout = '5s'",
		"SET LOCAL statement_timeout = '30s'",
		"ADD COLUMN visibility text DEFAULT 'private'::text NOT NULL",
		"ADD COLUMN source_package_id uuid,",
		"CHECK (visibility IN ('private', 'unlisted', 'public'))",
		"ADD COLUMN published_at timestamptz,",
		"ADD COLUMN source_version_id uuid;",
	} {
		if !strings.Contains(up, fragment) {
			t.Fatalf("publication migration missing %q", fragment)
		}
	}
	// Provenance must not block withdrawal or deletion of a source package.
	for _, forbidden := range []string{"REFERENCES", "IF NOT EXISTS", "DO $$", "UPDATE public."} {
		if strings.Contains(up, forbidden) {
			t.Fatalf("publication migration contains forbidden %q", forbidden)
		}
	}
	down := readInitializer(t, "../../migrations/096_skill_package_publication.down.sql")
	if !strings.Contains(down, "RAISE EXCEPTION") || strings.Contains(down, "DROP ") {
		t.Fatal("publication rollback must fail closed instead of dropping publication state")
	}
}

func readInitializer(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(raw)
}

// The schema digest and object counts are read from a live PostgreSQL catalog,
// so a new migration cannot refresh them offline. Without this check the repo
// reaches a state where every test passes and the deployment postflight rejects
// the schema, which is the most expensive place to learn about it.
func TestCoreSchemaShapeWasMeasuredForTheCurrentMigrationVersion(t *testing.T) {
	if CoreUpgradeShapeVersion != CoreUpgradeVersion {
		t.Fatalf(
			"upgrade shape was measured for predecessor %d but the supported "+
				"predecessor is %d: remeasure CoreUpgradeSchemaDigest and the "+
				"upgrade counts against a clean version %d schema, then update "+
				"CoreUpgradeShapeVersion with them",
			CoreUpgradeShapeVersion, CoreUpgradeVersion, CoreUpgradeVersion,
		)
	}
	if CoreShapeVersion != CoreVersion {
		t.Fatalf(
			"schema shape was measured for version %d but migrations are at %d: "+
				"apply migrations 086..%03d to a clean PostgreSQL 16, read the shape "+
				"with inspectShape, then update CoreSchemaDigest, the object counts "+
				"and CoreShapeVersion together",
			CoreShapeVersion, CoreVersion, CoreVersion,
		)
	}
}

func TestAgentMCPTransportMigrationIsBoundedAndGuarded(t *testing.T) {
	up := readInitializer(t, "../../migrations/102_agent_mcp_transport.up.sql")
	for _, fragment := range []string{
		"SET LOCAL lock_timeout = '5s'",
		"SET LOCAL statement_timeout = '30s'",
		"ADD COLUMN mcp_transport text DEFAULT 'legacy_json'::text NOT NULL",
		"ADD COLUMN endpoint_auth_header_name text",
		"VALIDATE CONSTRAINT agents_mcp_transport_valid",
		"VALIDATE CONSTRAINT agents_endpoint_auth_header_name_token",
	} {
		if !strings.Contains(up, fragment) {
			t.Fatalf("102 up migration missing %q", fragment)
		}
	}
	down := readInitializer(t, "../../migrations/102_agent_mcp_transport.down.sql")
	lock := strings.Index(down, "LOCK TABLE public.agents IN ACCESS EXCLUSIVE MODE;")
	guard := strings.Index(down, "DO $$")
	drop := strings.Index(down, "DROP COLUMN mcp_transport")
	if lock < 0 || guard < 0 || drop < 0 || !(lock < guard && guard < drop) {
		t.Fatalf("102 rollback must lock agents, then check, then drop:\n%s", down)
	}
	if !strings.Contains(down, "SET LOCAL lock_timeout = '5s'") {
		t.Fatalf("102 rollback must bound its lock wait:\n%s", down)
	}
}

func TestAgentPresenceMigrationIsSchemaOnly(t *testing.T) {
	up := readInitializer(t, "../../migrations/109_agent_presence_notifications.up.sql")
	for _, fragment := range []string{
		"SET LOCAL lock_timeout = '5s'",
		"CREATE TABLE public.agent_owner_settings",
		"CREATE TABLE public.notifications",
		"CREATE FUNCTION public.notifications_mirror_availability_alert()",
		"CREATE TRIGGER agent_availability_alerts_mirror_notification",
	} {
		if !strings.Contains(up, fragment) {
			t.Fatalf("109 up migration missing %q", fragment)
		}
	}
	for _, forbidden := range []string{
		"FROM public.agent_availability_alerts",
		"ON CONFLICT (source_alert_id) DO NOTHING",
	} {
		if strings.Contains(up, forbidden) {
			t.Fatalf("109 up migration must not backfill inside its transaction; found %q", forbidden)
		}
	}
	verify := readInitializer(t, "../../migrations/086_current_schema_init_verify.sql")
	if strings.Contains(verify, "FROM public.agent_availability_alerts") {
		t.Fatal("the catalog verifier must not depend on the backfill having finished")
	}
}
