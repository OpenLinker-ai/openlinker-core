// Package migrationinit protects the current-schema initialization boundary.
// It supports a fresh database, the exact current schema, and one explicitly
// fingerprinted predecessors. Every other historical or drifted state fails
// before the migration driver can mutate it.
package migrationinit

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
)

const (
	CoreVersion int64 = 109
	// CoreShapeVersion is the migration version the shape constants below were
	// measured against. The digest and the object counts come from a live
	// catalog, so adding a migration cannot update them offline; leaving them
	// stale would pass every test and then fail the postflight shape check at
	// deploy time. A test requires these two to match, turning that into a
	// local failure with an explicit instruction.
	CoreShapeVersion                         int64 = 109
	CoreAgentPresencePredecessorVersion      int64 = 108
	CoreAgentPresencePredecessorDigest             = "ec366f14eb5007a3b94e0ffffb6623c7e85a88ffce225b5a043583d8e6c91ca7"
	CoreRegistryProjectionPredecessorVersion int64 = 107
	CoreRegistryProjectionPredecessorDigest        = "e766a409d2fffee1d65ee11582a110889e5552996c07eb4f3c3c6dabd782ddee"
	CoreCatalogSourcesPredecessorVersion     int64 = 106
	CoreCatalogSourcesPredecessorDigest            = "6e042db058efb79f5058c97a50dc11c1429cbc3f4cc2ca384894d894f671db99"
	CoreWorkflowRevisionPredecessorVersion   int64 = 105
	CoreWorkflowRevisionPredecessorDigest          = "10c810c51b90d5a9c72d23b37e8e1156e28b7c1ff9a201b0ef1c8f3587eb4f40"
	CoreWorkflowVersionsPredecessorVersion   int64 = 104
	CoreWorkflowVersionsPredecessorDigest          = "075688903f447bdad2d2d1f7de2388d55321b11c6cff20905677407e2cc33d38"
	CoreWorkflowAttemptsPredecessorVersion   int64 = 103
	CoreWorkflowAttemptsPredecessorDigest          = "15631bcf706a5d7c0b4e3996822d045e377e7bfd39b9679a414ce2fe7a8522f2"
	CoreWorkflowAdmissionPredecessorVersion  int64 = 102
	CoreWorkflowAdmissionPredecessorDigest         = "27fd7dff35713e59ecea9b3d9da03a36f701be1051661af98725032e91398adb"
	CoreMCPTransportPredecessorVersion       int64 = 101
	CoreMCPTransportPredecessorDigest              = "d85f44ea4e5381bf8708bc6d3f1a0f14c10dc42206270e6da2da8858a70ceb7a"
	CoreSignalRetentionPredecessorVersion    int64 = 100
	CoreSignalRetentionPredecessorDigest           = "64a634ba38a93340806555751838772e0534341d4306920eb1ccbb7b0ab4910a"
	CoreAuthenticationPredecessorVersion     int64 = 99
	CoreAuthenticationPredecessorDigest            = "d7ec84e9ffe0aa26261b73a98cd03e4006ecedd7e40005299649d330ea0281c2"
	CoreFeatureUpgradePredecessorVersion     int64 = 98
	CoreFeatureUpgradePredecessorDigest            = "5c4521286adb6b335916aaaa0e6386fb3a7109bdbf9e74099fe326bb5f5c2e70"
	CoreMCPBindingPredecessorVersion         int64 = 97
	CoreMCPBindingPredecessorDigest                = "29615da16e86f5b0ab50dbc798ef008862184300431a339b620e40476d30d033"
	CoreResourceMetadataPredecessorVersion   int64 = 96
	CoreResourceMetadataPredecessorDigest          = "2b590df0df297136ce8a8f9949dd23fb86cc9e2f8e87d41c2f15148b48a39720"
	CorePackagePublicationPredecessorVersion int64 = 95
	CorePackagePublicationPredecessorDigest        = "f9f50c587f496bcc49be97b8cc76a3efa637563c7b2ca08705cb9e6fff5195ae"
	CoreNodeUpgradePredecessorVersion        int64 = 94
	CoreNodeUpgradePredecessorDigest               = "8f0c9af06f21b01ce80e36b817faa83dea4cd416d37037f5d366714e65332438"
	CoreCLILoginPredecessorVersion           int64 = 93
	CoreCLILoginPredecessorDigest                  = "d2a27f128b926d7e06f1a25baa5b4f1d2c0d166764a3de074f2e11c0bd632842"
	CoreSkillPackagePredecessorVersion       int64 = 92
	CoreSkillPackagePredecessorDigest              = "e084600f77368364f2ce4e5682606aafc2200a34f4d41583f75cc7ad06209fdc"
	// CoreUpgradeShapeVersion is the predecessor version CoreUpgradeSchemaDigest
	// and the upgrade counts were measured against. Raising CoreUpgradeVersion
	// without remeasuring would make the upgrade path validate a predecessor
	// against another version's fingerprint.
	CoreUpgradeShapeVersion        int64 = 91
	CoreUpgradeVersion             int64 = 91
	CoreReviewedBridgeVersion      int64 = 88
	CoreLegacyBridgeVersion        int64 = 86
	CloudVersion                   int64 = 55
	CoreSchemaDigest                     = "7c3480b9bb47b269d2f9281e27df1596746be6de8919b9f5194c0017ca654ca7"
	CoreUpgradeSchemaDigest              = "1b2591b579018b4edd6465e19f36823fca28af01068742358293d1367c1c1ed8"
	CoreReviewedBridgeSchemaDigest       = "fb26f772c0a32842f968a7b6f3b6afcf0b0cdf89f20df556a7df6d67e0aa1e3e"
	CoreLegacyBridgeSchemaDigest         = "6c22808a8cd658cf827a5828a92d3343f040d7d6ff3302f9fdab691fe90aec5b"
	CloudSchemaDigest                    = "0cf21f9a518d9875e62e66e1b490148e45b67eaaeddf9cab118efd778575abd5"
)

var coreTables = []string{
	"runtime_node_credential_operations", "runtime_node_credential_authorizations", "runtime_cluster_authentication_policies",
	"agent_mcp_bindings", "run_mcp_binding_snapshots", "run_mcp_tool_calls",
	"mcp_service_metadata",
	"runtime_node_upgrade_state", "runtime_node_upgrade_operations", "runtime_node_upgrade_admissions",
	"cli_login_requests", "cli_login_rate_limits",
	"skill_packages", "skill_package_versions", "agent_skill_package_bindings", "run_skill_package_snapshots",
	"a2a_context_mappings",
	"agent_action_approval_requests",
	"agent_availability_alerts",
	"agent_availability_snapshots",
	"agent_call_policies",
	"agent_capabilities",
	"agent_examples",
	"agent_metric_snapshots",
	"agent_onboarding_status",
	"agent_skill_benchmark_runs",
	"agent_skill_scores",
	"agent_skills",
	"agent_tokens",
	"agents",
	"browser_human_control_audits",
	"browser_observable_attempts",
	"browser_observation_audits",
	"browser_run_controls",
	"core_instance_identity",
	"delivery_targets",
	"external_execution_cancellations",
	"external_execution_keys",
	"external_executions",
	"oauth_login_codes",
	"proxy_run_artifacts",
	"proxy_runs",
	"registry_federation_invites",
	"registry_listing_links",
	"registry_nodes",
	"registry_peers",
	"run_accounting_ledger",
	"run_artifact_chunks",
	"run_artifacts",
	"run_attempts",
	"run_cancellations",
	"run_dead_letters",
	"run_delegations",
	"run_deliveries",
	"run_effect_outbox",
	"run_effect_replays",
	"run_event_retention_watermarks",
	"run_events",
	"run_messages",
	"run_requirement_evidence",
	"runs",
	"runtime_cluster_control",
	"runtime_cluster_members",
	"runtime_node_bindings",
	"runtime_node_certificates",
	"runtime_nodes",
	"runtime_pki_authorities",
	"runtime_agent_browser_policy_intents",
	"runtime_agent_execution_profiles",
	"runtime_resume_grants",
	"runtime_schema_contracts",
	"runtime_session_attachments",
	"runtime_sessions",
	"runtime_signal_outbox",
	"runtime_wire_contracts",
	"skill_proposals",
	"skill_test_cases",
	"skills",
	"task_callback_deliveries",
	"task_callback_subscriptions",
	"task_queries",
	"user_token_core_grants",
	"user_tokens",
	"users",
	"webhook_deliveries",
	"workflow_admission",
	"workflow_nodes",
	"workflow_run_cancellations",
	"workflow_run_nodes",
	"workflow_run_steps",
	"workflow_runs",
	"workflow_step_launches",
	"workflow_step_stops",
	"workflow_version_nodes",
	"workflow_versions",
	"agent_catalog_sources",
	"registry_projection_settings",
	"registry_projection_revisions",
	"registry_projection_dirty",
	"registry_projection_links",
	"skill_package_registry_links",
	"registry_projection_version_errors",
	"registry_projection_exclusions",
	"agent_owner_settings",
	"notifications",
	"workflows",
}

var cloudTables = []string{
	"auth_verification_codes",
	"charges",
	"service_listings",
	"service_orders",
	"user_token_cloud_grants",
	"wallets",
	"withdrawals",
}

var obsoleteCloudTables = []string{
	"user_token_credentials",
}

var builtInSkillIDs = []string{
	"content/translation", "content/summarization", "content/copywriting",
	"content/proofreading", "content/structured-data", "dev/code-review",
	"dev/code-generation", "dev/code-explanation", "dev/test-generation",
	"dev/devops-ci", "data/sql-query", "data/data-cleaning", "data/analysis",
	"data/visualization", "data/forecasting", "media/image-generate",
	"media/image-edit", "media/audio-transcribe", "media/audio-generate",
	"media/video-process", "ops/document-generate", "ops/email-process",
	"ops/scheduling", "ops/web-scraping", "ops/notification", "ai/rag",
	"ai/agent-orchestration", "ai/finetune", "ai/prompt-engineering",
	"ai/safety-eval",
}

// MigrationTableState is the complete state of one golang-migrate version
// table. Rows must be exactly one whenever the table exists.
type MigrationTableState struct {
	Exists  bool
	Rows    int64
	Version int64
	Dirty   bool
}

// SchemaShape is a closed current-schema fingerprint for one owner. The
// object counts are scoped to the owner's canonical tables.
type SchemaShape struct {
	Digest            string
	Tables            int64
	Constraints       int64
	Indexes           int64
	Triggers          int64
	GuardFunctions    int64
	CoreIdentities    int64
	RuntimeControls   int64
	RuntimeSchemas    int64
	CurrentRuntime    int64
	RuntimeWires      int64
	CurrentWire       int64
	PreviousWire      int64
	BuiltInSkills     int64
	BuiltInSkillCases int64
}

// Snapshot contains migration bookkeeping plus immutable catalog evidence.
type Snapshot struct {
	Core                      MigrationTableState
	Cloud                     MigrationTableState
	NonBookkeepingObjects     int64
	CoreShape                 SchemaShape
	CloudShape                SchemaShape
	ObsoleteCloudObjects      int64
	UnclassifiedBrowserAgents int64
	CallbackOwnerIndexValid   bool
	// InvalidCoreIndexes counts indexes on Core tables that PostgreSQL left
	// invalid or not ready, which an interrupted CREATE INDEX CONCURRENTLY
	// does. The catalog digest cannot see validity, so the current version
	// requires zero. The zero value is the healthy state.
	InvalidCoreIndexes int64
}

// Inspect reads initialization evidence without creating migration tables.
func Inspect(ctx context.Context, databaseURL string) (Snapshot, error) {
	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		return Snapshot{}, fmt.Errorf("connect migration inspection database: %w", err)
	}
	defer func() { _ = conn.Close(context.Background()) }()

	coreState, err := readMigrationTable(ctx, conn, "schema_migrations")
	if err != nil {
		return Snapshot{}, err
	}
	cloudState, err := readMigrationTable(ctx, conn, "schema_migrations_cloud")
	if err != nil {
		return Snapshot{}, err
	}

	var snapshot Snapshot
	snapshot.Core = coreState
	snapshot.Cloud = cloudState
	if err := conn.QueryRow(ctx, `
		SELECT count(*)
		FROM pg_catalog.pg_class c
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'public'
		  AND c.relkind IN ('r', 'p', 'v', 'm', 'S', 'f')
		  AND c.relname NOT IN ('schema_migrations', 'schema_migrations_cloud')
	`).Scan(&snapshot.NonBookkeepingObjects); err != nil {
		return Snapshot{}, fmt.Errorf("inspect public relations: %w", err)
	}

	snapshot.CoreShape, err = inspectShape(ctx, conn, coreTables, false)
	if err != nil {
		return Snapshot{}, fmt.Errorf("inspect Core schema: %w", err)
	}
	snapshot.CloudShape, err = inspectShape(ctx, conn, cloudTables, true)
	if err != nil {
		return Snapshot{}, fmt.Errorf("inspect Cloud schema: %w", err)
	}
	if err := conn.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1
			FROM pg_catalog.pg_index index_metadata
			JOIN pg_catalog.pg_class index_relation
			  ON index_relation.oid = index_metadata.indexrelid
			JOIN pg_catalog.pg_namespace index_namespace
			  ON index_namespace.oid = index_relation.relnamespace
			JOIN pg_catalog.pg_class table_relation
			  ON table_relation.oid = index_metadata.indrelid
			JOIN pg_catalog.pg_namespace table_namespace
			  ON table_namespace.oid = table_relation.relnamespace
			WHERE index_namespace.nspname = 'public'
			  AND index_relation.relname = 'idx_task_callback_subscriptions_owner'
			  AND table_namespace.nspname = 'public'
			  AND table_relation.relname = 'task_callback_subscriptions'
			  AND index_metadata.indisvalid
		)
	`).Scan(&snapshot.CallbackOwnerIndexValid); err != nil {
		return Snapshot{}, fmt.Errorf("inspect callback owner index validity: %w", err)
	}
	if err := conn.QueryRow(ctx, `
		SELECT count(*)
		FROM pg_catalog.pg_index index_metadata
		JOIN pg_catalog.pg_class table_relation
		  ON table_relation.oid = index_metadata.indrelid
		JOIN pg_catalog.pg_namespace table_namespace
		  ON table_namespace.oid = table_relation.relnamespace
		WHERE table_namespace.nspname = 'public'
		  AND table_relation.relname = ANY($1::text[])
		  AND NOT (index_metadata.indisvalid AND index_metadata.indisready)
	`, coreTables).Scan(&snapshot.InvalidCoreIndexes); err != nil {
		return Snapshot{}, fmt.Errorf("inspect Core index validity: %w", err)
	}
	if err := conn.QueryRow(ctx, `
		SELECT count(*)
		FROM pg_catalog.pg_class c
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'public'
		  AND c.relkind IN ('r', 'p', 'v', 'm', 'S', 'f')
		  AND c.relname = ANY($1::text[])
	`, obsoleteCloudTables).Scan(&snapshot.ObsoleteCloudObjects); err != nil {
		return Snapshot{}, fmt.Errorf("inspect obsolete Cloud relations: %w", err)
	}

	// Each supported predecessor is short by exactly the tables added after it,
	// so the deltas are per version rather than shared. Adding a migration
	// without widening them here makes every predecessor fail to read its seed
	// shape, which reads as a corrupt install rather than a stale constant.
	// 097 adds one table. Both 096 and 095 are one table short; older
	// predecessors retain their measured absolute counts and fingerprints.
	// 101 adds only an index, so the exact 100 predecessor has every table.
	// 102 adds only Agent columns and checks, so the exact 101 predecessor
	// also has every table of 102.
	// 103 adds workflow_admission, so 102, 101 and 100 are one table short.
	// 104 adds workflow_run_nodes and workflow_step_stops, so 103 is two
	// tables short, 102..100 three, and every older delta grows by two.
	// 105 adds workflow_versions and workflow_version_nodes: 104 is two
	// tables short and every older delta grows by two again.
	// 106 adds only the run revision column, so 105 has every table.
	if snapshot.CoreShape.Tables == int64(len(coreTables)) ||
		(snapshot.Core.Version == CoreAgentPresencePredecessorVersion && snapshot.CoreShape.Tables == int64(len(coreTables)-2)) ||
		(snapshot.Core.Version == CoreRegistryProjectionPredecessorVersion && snapshot.CoreShape.Tables == int64(len(coreTables)-9)) ||
		((snapshot.Core.Version == CoreCatalogSourcesPredecessorVersion || snapshot.Core.Version == CoreWorkflowRevisionPredecessorVersion) && snapshot.CoreShape.Tables == int64(len(coreTables)-10)) ||
		(snapshot.Core.Version == CoreWorkflowVersionsPredecessorVersion && snapshot.CoreShape.Tables == int64(len(coreTables)-12)) ||
		(snapshot.Core.Version == CoreWorkflowAttemptsPredecessorVersion && snapshot.CoreShape.Tables == int64(len(coreTables)-14)) ||
		((snapshot.Core.Version == CoreWorkflowAdmissionPredecessorVersion || snapshot.Core.Version == CoreMCPTransportPredecessorVersion || snapshot.Core.Version == CoreSignalRetentionPredecessorVersion) && snapshot.CoreShape.Tables == int64(len(coreTables)-15)) ||
		((snapshot.Core.Version == CoreAuthenticationPredecessorVersion || snapshot.Core.Version == CoreFeatureUpgradePredecessorVersion) && snapshot.CoreShape.Tables == 88) ||
		(snapshot.Core.Version == CoreMCPBindingPredecessorVersion && snapshot.CoreShape.Tables == 85) ||
		((snapshot.Core.Version == CoreResourceMetadataPredecessorVersion || snapshot.Core.Version == CorePackagePublicationPredecessorVersion) && snapshot.CoreShape.Tables == int64(len(coreTables)-22)) ||
		(snapshot.Core.Version == CoreNodeUpgradePredecessorVersion && snapshot.CoreShape.Tables == int64(len(coreTables)-25)) ||
		(snapshot.Core.Version == CoreCLILoginPredecessorVersion && snapshot.CoreShape.Tables == int64(len(coreTables)-27)) ||
		(snapshot.Core.Version == CoreSkillPackagePredecessorVersion && snapshot.CoreShape.Tables == int64(len(coreTables)-31)) ||
		(snapshot.Core.Version == CoreUpgradeVersion &&
			snapshot.CoreShape.Tables == int64(len(coreTables)-33)) ||
		(snapshot.Core.Version == CoreReviewedBridgeVersion &&
			snapshot.CoreShape.Tables == int64(len(coreTables)-34)) ||
		(snapshot.Core.Version == CoreLegacyBridgeVersion &&
			snapshot.CoreShape.Tables == int64(len(coreTables)-37)) {
		if err := inspectCoreSeeds(ctx, conn, &snapshot.CoreShape, snapshot.Core.Version); err != nil {
			return Snapshot{}, err
		}
	}
	snapshot.UnclassifiedBrowserAgents, err =
		inspectUnclassifiedBrowserAgents(ctx, conn)
	if err != nil {
		return Snapshot{}, err
	}
	return snapshot, nil
}

func inspectUnclassifiedBrowserAgents(
	ctx context.Context,
	conn *pgx.Conn,
) (int64, error) {
	var profileTable *string
	if err := conn.QueryRow(
		ctx,
		`SELECT to_regclass('public.runtime_agent_execution_profiles')::text`,
	).Scan(&profileTable); err != nil {
		return 0, fmt.Errorf("inspect Browser Agent profile table: %w", err)
	}
	if profileTable == nil {
		return 0, nil
	}
	var count int64
	if err := conn.QueryRow(ctx, `
SELECT count(*)::bigint
FROM (
    SELECT DISTINCT session.agent_id
    FROM public.runtime_sessions session
    WHERE session.features
          @> ARRAY['browser_execution_profile.v1']::text[]
      AND NOT EXISTS (
          SELECT 1
          FROM public.runtime_agent_execution_profiles profile
          WHERE profile.agent_id = session.agent_id
      )
) unclassified`).Scan(&count); err != nil {
		return 0, fmt.Errorf("inspect unclassified Browser Agents: %w", err)
	}
	return count, nil
}

func readMigrationTable(ctx context.Context, conn *pgx.Conn, table string) (MigrationTableState, error) {
	qualified := "public." + pgx.Identifier{table}.Sanitize()
	var exists bool
	if err := conn.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, qualified).Scan(&exists); err != nil {
		return MigrationTableState{}, fmt.Errorf("inspect %s existence: %w", table, err)
	}
	state := MigrationTableState{Exists: exists}
	if !exists {
		return state, nil
	}

	rows, err := conn.Query(ctx, `SELECT version::bigint, dirty FROM `+qualified)
	if err != nil {
		return MigrationTableState{}, fmt.Errorf("inspect %s rows: %w", table, err)
	}
	defer rows.Close()
	for rows.Next() {
		state.Rows++
		if state.Rows == 1 {
			if err := rows.Scan(&state.Version, &state.Dirty); err != nil {
				return MigrationTableState{}, fmt.Errorf("scan %s row: %w", table, err)
			}
		}
	}
	if err := rows.Err(); err != nil {
		return MigrationTableState{}, fmt.Errorf("read %s rows: %w", table, err)
	}
	return state, nil
}

func inspectShape(ctx context.Context, conn *pgx.Conn, tables []string, cloud bool) (SchemaShape, error) {
	var shape SchemaShape
	if err := conn.QueryRow(ctx, `
		SELECT count(*)
		FROM pg_catalog.pg_class c
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'public'
		  AND c.relkind IN ('r', 'p')
		  AND c.relname = ANY($1::text[])
	`, tables).Scan(&shape.Tables); err != nil {
		return SchemaShape{}, err
	}
	if shape.Tables == 0 {
		return shape, nil
	}
	if err := conn.QueryRow(ctx, `
		SELECT count(*)
		FROM pg_catalog.pg_constraint con
		JOIN pg_catalog.pg_class c ON c.oid = con.conrelid
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'public' AND c.relname = ANY($1::text[])
	`, tables).Scan(&shape.Constraints); err != nil {
		return SchemaShape{}, err
	}
	if err := conn.QueryRow(ctx, `
		SELECT count(*)
		FROM pg_catalog.pg_indexes
		WHERE schemaname = 'public' AND tablename = ANY($1::text[])
	`, tables).Scan(&shape.Indexes); err != nil {
		return SchemaShape{}, err
	}
	if err := conn.QueryRow(ctx, `
		SELECT count(*)
		FROM pg_catalog.pg_trigger t
		JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'public'
		  AND c.relname = ANY($1::text[])
		  AND NOT t.tgisinternal
	`, tables).Scan(&shape.Triggers); err != nil {
		return SchemaShape{}, err
	}
	if cloud {
		if err := conn.QueryRow(ctx, `
			SELECT count(*)
			FROM pg_catalog.pg_proc p
			JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
			WHERE n.nspname = 'public' AND p.proname = 'service_listings_guard_slug'
		`).Scan(&shape.GuardFunctions); err != nil {
			return SchemaShape{}, err
		}
	}
	digest, err := inspectSchemaDigest(ctx, conn, tables, cloud)
	if err != nil {
		return SchemaShape{}, err
	}
	shape.Digest = digest
	return shape, nil
}

func inspectSchemaDigest(ctx context.Context, conn *pgx.Conn, tables []string, cloud bool) (string, error) {
	rows, err := conn.Query(ctx, `
		WITH scoped_tables AS (
			SELECT c.oid, c.relname, c.relkind, c.relpersistence
			FROM pg_catalog.pg_class c
			JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p') AND c.relname = ANY($1::text[])
		), objects AS (
			SELECT 'table'::text AS kind, t.relname AS identity,
			       concat_ws('|', t.relkind::text, t.relpersistence::text) AS definition
			FROM scoped_tables t
			UNION ALL
			SELECT 'column', t.relname || '/' || lpad(a.attnum::text, 5, '0'),
			       concat_ws('|', a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod),
			         a.attnotnull::text, a.attidentity::text, a.attgenerated::text,
			         coalesce(pg_catalog.pg_get_expr(d.adbin, d.adrelid, true), ''))
			FROM scoped_tables t
			JOIN pg_catalog.pg_attribute a ON a.attrelid = t.oid
			LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
			WHERE a.attnum > 0 AND NOT a.attisdropped
			UNION ALL
			SELECT 'constraint', t.relname || '/' || c.conname,
			       concat_ws('|', c.contype::text, c.convalidated::text, c.condeferrable::text,
			         c.condeferred::text, pg_catalog.pg_get_constraintdef(c.oid, true))
			FROM scoped_tables t
			JOIN pg_catalog.pg_constraint c ON c.conrelid = t.oid
			UNION ALL
			SELECT 'index', t.relname || '/' || i.relname, pg_catalog.pg_get_indexdef(i.oid, 0, true)
			FROM scoped_tables t
			JOIN pg_catalog.pg_index x ON x.indrelid = t.oid
			JOIN pg_catalog.pg_class i ON i.oid = x.indexrelid
			UNION ALL
			SELECT 'trigger', t.relname || '/' || g.tgname, pg_catalog.pg_get_triggerdef(g.oid, true)
			FROM scoped_tables t
			JOIN pg_catalog.pg_trigger g ON g.tgrelid = t.oid
			WHERE NOT g.tgisinternal
			UNION ALL
			SELECT 'function', p.proname || '(' || pg_catalog.pg_get_function_identity_arguments(p.oid) || ')',
			       pg_catalog.pg_get_functiondef(p.oid)
			FROM pg_catalog.pg_proc p
			JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
			WHERE n.nspname = 'public'
			  AND (($2::boolean AND p.proname = 'service_listings_guard_slug')
			       OR (NOT $2::boolean AND p.proname <> 'service_listings_guard_slug'))
		)
		SELECT kind, identity, definition
		FROM objects
		ORDER BY kind, identity, definition
	`, tables, cloud)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	hash := sha256.New()
	for rows.Next() {
		var kind, identity, definition string
		if err := rows.Scan(&kind, &identity, &definition); err != nil {
			return "", err
		}
		for _, value := range []string{kind, identity, definition} {
			_, _ = fmt.Fprintf(hash, "%d:", len(value))
			_, _ = hash.Write([]byte(value))
		}
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func inspectCoreSeeds(ctx context.Context, conn *pgx.Conn, shape *SchemaShape, version int64) error {
	schemaVersion, migrationName := 100, "100_runtime_mtls_transition"
	if version > 0 && version < 100 {
		schemaVersion, migrationName = 99, "099_runtime_node_upgrade_features"
	}
	if version > 0 && version < 99 {
		schemaVersion, migrationName = 95, "095_runtime_node_upgrade"
	}
	if version > 0 && version < 95 {
		schemaVersion, migrationName = 80, "080_runtime_attempt_transport_evidence"
	}
	queries := []struct {
		label string
		query string
		args  []any
		dest  *int64
	}{
		{"Core instance identity", `SELECT count(*) FROM public.core_instance_identity WHERE singleton`, nil, &shape.CoreIdentities},
		{"Runtime cluster control", `SELECT count(*) FROM public.runtime_cluster_control WHERE singleton_id = 1`, nil, &shape.RuntimeControls},
		{"Runtime schema contracts", `SELECT count(*) FROM public.runtime_schema_contracts`, nil, &shape.RuntimeSchemas},
		{"current Runtime schema", `SELECT count(*) FROM public.runtime_schema_contracts WHERE schema_version = $1 AND migration_name = $2 AND runtime_contract_id = 'openlinker.runtime.v2' AND runtime_contract_digest = '4be9b2fe09eeedf0e37119075134064be88f93b301c502cdfa21a6cb978c6481' AND is_current`, []any{schemaVersion, migrationName}, &shape.CurrentRuntime},
		{"Runtime wire contracts", `SELECT count(*) FROM public.runtime_wire_contracts`, nil, &shape.RuntimeWires},
		{"current Runtime wire", `SELECT count(*) FROM public.runtime_wire_contracts WHERE runtime_contract_id = 'openlinker.runtime.v2' AND runtime_contract_digest = '4be9b2fe09eeedf0e37119075134064be88f93b301c502cdfa21a6cb978c6481' AND support_tier = 'current'`, nil, &shape.CurrentWire},
		{"previous Runtime wire", `SELECT count(*) FROM public.runtime_wire_contracts WHERE runtime_contract_id = 'openlinker.runtime.v2' AND runtime_contract_digest = '3f84df167bbe211efdc6362ad5ec876aeedf881cbfb9677606982af63c7423e9' AND support_tier = 'previous'`, nil, &shape.PreviousWire},
		{"built-in skills", `SELECT count(*) FROM public.skills WHERE id = ANY($1::text[])`, []any{builtInSkillIDs}, &shape.BuiltInSkills},
		{"built-in skill cases", `SELECT count(*) FROM public.skill_test_cases WHERE skill_id = ANY($1::text[])`, []any{[]string{"content/translation", "content/summarization", "dev/code-review", "data/sql-query", "ops/email-process"}}, &shape.BuiltInSkillCases},
	}
	for _, item := range queries {
		if err := conn.QueryRow(ctx, item.query, item.args...).Scan(item.dest); err != nil {
			return fmt.Errorf("inspect %s: %w", item.label, err)
		}
	}
	return nil
}

// ValidateCoreUp returns true when the current schema is already installed.
func (s Snapshot) ValidateCoreUp() (bool, error) {
	if !s.Core.Exists {
		if s.NonBookkeepingObjects != 0 {
			return false, fmt.Errorf("Core initialization requires an empty database; found %d public relations", s.NonBookkeepingObjects)
		}
		if s.Cloud.Exists {
			return false, errors.New("Core initialization found Cloud migration bookkeeping without Core")
		}
		return false, nil
	}
	if err := validateMigrationTableState("Core", s.Core); err != nil {
		return false, err
	}
	switch s.Core.Version {
	case CoreVersion:
		if !s.CallbackOwnerIndexValid {
			return false, errors.New("idx_task_callback_subscriptions_owner is missing or invalid")
		}
		if s.InvalidCoreIndexes != 0 {
			return false, fmt.Errorf("Core has %d invalid indexes; an interrupted concurrent index build must be dropped and rebuilt", s.InvalidCoreIndexes)
		}
		if err := validateCoreShape(s.CoreShape); err != nil {
			return false, err
		}
		if s.UnclassifiedBrowserAgents != 0 {
			return false, fmt.Errorf(
				"Core Browser Agent profile backfill is incomplete: %d historical Browser Agents are unclassified",
				s.UnclassifiedBrowserAgents,
			)
		}
		if err := s.validateKnownRelations(); err != nil {
			return false, err
		}
		return true, nil
	case CoreUpgradeVersion, CoreSkillPackagePredecessorVersion, CoreCLILoginPredecessorVersion, CoreNodeUpgradePredecessorVersion, CorePackagePublicationPredecessorVersion, CoreResourceMetadataPredecessorVersion, CoreMCPBindingPredecessorVersion, CoreFeatureUpgradePredecessorVersion, CoreAuthenticationPredecessorVersion, CoreSignalRetentionPredecessorVersion, CoreMCPTransportPredecessorVersion, CoreWorkflowAdmissionPredecessorVersion, CoreWorkflowAttemptsPredecessorVersion, CoreWorkflowVersionsPredecessorVersion, CoreWorkflowRevisionPredecessorVersion, CoreCatalogSourcesPredecessorVersion, CoreRegistryProjectionPredecessorVersion, CoreAgentPresencePredecessorVersion:
		if s.Core.Version >= CoreCLILoginPredecessorVersion && (!s.CallbackOwnerIndexValid || s.UnclassifiedBrowserAgents != 0) {
			return false, errors.New("Core predecessor has invalid callback index or incomplete Browser profile backfill")
		}
		// The postflight requires zero invalid indexes and no migration
		// rebuilds an existing one, so reject before mutating anything.
		if s.InvalidCoreIndexes != 0 {
			return false, fmt.Errorf("Core predecessor has %d invalid indexes; drop and rebuild them before migrating", s.InvalidCoreIndexes)
		}
		if err := validateCorePredecessorShape(s.CoreShape, s.Core.Version); err != nil {
			return false, err
		}
		if err := s.validateKnownRelations(); err != nil {
			return false, err
		}
		return false, nil
	case CoreReviewedBridgeVersion:
		if err := validateCoreReviewedBridgeShape(s.CoreShape); err != nil {
			return false, err
		}
		if err := s.validateKnownRelations(); err != nil {
			return false, err
		}
		return false, nil
	case CoreLegacyBridgeVersion:
		if err := validateCoreLegacyBridgeShape(s.CoreShape); err != nil {
			return false, err
		}
		if err := s.validateKnownRelations(); err != nil {
			return false, err
		}
		return false, nil
	default:
		return false, fmt.Errorf(
			"Core migration %d is unsupported; rebuild an empty database at version %d",
			s.Core.Version,
			CoreVersion,
		)
	}
}

// ValidateCloudUp returns true when the current Cloud schema is already installed.
func (s Snapshot) ValidateCloudUp() (bool, error) {
	if err := validateMigrationTableState("Core", s.Core); err != nil {
		return false, fmt.Errorf("Cloud initialization requires current Core: %w", err)
	}
	coreUpgradeable := false
	switch s.Core.Version {
	case CoreVersion:
		if !s.CallbackOwnerIndexValid {
			return false, errors.New("Cloud initialization requires current Core: idx_task_callback_subscriptions_owner is missing or invalid")
		}
		if s.InvalidCoreIndexes != 0 {
			return false, fmt.Errorf("Cloud initialization requires current Core: Core has %d invalid indexes", s.InvalidCoreIndexes)
		}
		if err := validateCoreShape(s.CoreShape); err != nil {
			return false, fmt.Errorf("Cloud initialization requires current Core: %w", err)
		}
		if s.UnclassifiedBrowserAgents != 0 {
			return false, fmt.Errorf(
				"Cloud initialization requires current Core: Browser Agent profile backfill is incomplete for %d Agents",
				s.UnclassifiedBrowserAgents,
			)
		}
	case CoreUpgradeVersion, CoreSkillPackagePredecessorVersion, CoreCLILoginPredecessorVersion, CoreNodeUpgradePredecessorVersion, CorePackagePublicationPredecessorVersion, CoreResourceMetadataPredecessorVersion, CoreMCPBindingPredecessorVersion, CoreFeatureUpgradePredecessorVersion, CoreAuthenticationPredecessorVersion, CoreSignalRetentionPredecessorVersion, CoreMCPTransportPredecessorVersion, CoreWorkflowAdmissionPredecessorVersion, CoreWorkflowAttemptsPredecessorVersion, CoreWorkflowVersionsPredecessorVersion, CoreWorkflowRevisionPredecessorVersion, CoreCatalogSourcesPredecessorVersion, CoreRegistryProjectionPredecessorVersion, CoreAgentPresencePredecessorVersion:
		if s.Core.Version >= CoreCLILoginPredecessorVersion && (!s.CallbackOwnerIndexValid || s.UnclassifiedBrowserAgents != 0) {
			return false, errors.New("Core predecessor has invalid callback index or incomplete Browser profile backfill")
		}
		// The postflight requires zero invalid indexes and no migration
		// rebuilds an existing one, so reject before mutating anything.
		if s.InvalidCoreIndexes != 0 {
			return false, fmt.Errorf("Core predecessor has %d invalid indexes; drop and rebuild them before migrating", s.InvalidCoreIndexes)
		}
		if err := validateCorePredecessorShape(s.CoreShape, s.Core.Version); err != nil {
			return false, fmt.Errorf(
				"Cloud initialization requires current Core: %w",
				err,
			)
		}
		coreUpgradeable = true
	case CoreReviewedBridgeVersion:
		if err := validateCoreReviewedBridgeShape(s.CoreShape); err != nil {
			return false, fmt.Errorf(
				"Cloud initialization requires current Core: %w",
				err,
			)
		}
		coreUpgradeable = true
	case CoreLegacyBridgeVersion:
		if err := validateCoreLegacyBridgeShape(s.CoreShape); err != nil {
			return false, fmt.Errorf(
				"Cloud initialization requires current Core: %w",
				err,
			)
		}
		coreUpgradeable = true
	default:
		return false, fmt.Errorf(
			"Cloud initialization requires current Core: Core migration %d is unsupported; rebuild an empty database at version %d",
			s.Core.Version,
			CoreVersion,
		)
	}
	if !s.Cloud.Exists {
		if coreUpgradeable {
			return false, errors.New(
				"Cloud initialization requires Core to complete its supported migration before a fresh Cloud schema is installed",
			)
		}
		if s.CloudShape.Tables != 0 || s.CloudShape.GuardFunctions != 0 || s.ObsoleteCloudObjects != 0 {
			return false, errors.New("Cloud initialization found a partial or legacy Cloud schema")
		}
		if err := s.validateKnownRelations(); err != nil {
			return false, err
		}
		return false, nil
	}
	if err := validateMigrationTable("Cloud", s.Cloud, CloudVersion); err != nil {
		return false, err
	}
	if err := validateCloudShape(s.CloudShape, s.ObsoleteCloudObjects); err != nil {
		return false, err
	}
	if err := s.validateKnownRelations(); err != nil {
		return false, err
	}
	return true, nil
}

func (s Snapshot) validateKnownRelations() error {
	want := s.CoreShape.Tables + s.CloudShape.Tables + s.ObsoleteCloudObjects
	if s.NonBookkeepingObjects != want {
		return fmt.Errorf("public relation ownership mismatch: found %d relations, recognized %d", s.NonBookkeepingObjects, want)
	}
	return nil
}

func validateMigrationTable(owner string, state MigrationTableState, current int64) error {
	if err := validateMigrationTableState(owner, state); err != nil {
		return err
	}
	if state.Version != current {
		return fmt.Errorf("%s migration %d is unsupported; rebuild an empty database at version %d", owner, state.Version, current)
	}
	return nil
}

func validateMigrationTableState(owner string, state MigrationTableState) error {
	if !state.Exists {
		return fmt.Errorf("%s migration table is missing", owner)
	}
	if state.Rows != 1 {
		return fmt.Errorf("%s migration table has %d rows; expected exactly one", owner, state.Rows)
	}
	if state.Dirty {
		return fmt.Errorf("%s migration %d is dirty", owner, state.Version)
	}
	return nil
}

func validateCoreShape(shape SchemaShape) error {
	want := SchemaShape{
		Digest:            CoreSchemaDigest,
		Tables:            106,
		Constraints:       829,
		Indexes:           339,
		Triggers:          86,
		CoreIdentities:    1,
		RuntimeControls:   1,
		RuntimeSchemas:    13,
		CurrentRuntime:    1,
		RuntimeWires:      5,
		CurrentWire:       1,
		PreviousWire:      1,
		BuiltInSkills:     30,
		BuiltInSkillCases: 15,
	}
	if shape.Digest != want.Digest || shape.Tables != want.Tables || shape.Constraints != want.Constraints ||
		shape.Indexes != want.Indexes || shape.Triggers != want.Triggers ||
		shape.CoreIdentities != want.CoreIdentities || shape.RuntimeControls != want.RuntimeControls ||
		shape.RuntimeSchemas != want.RuntimeSchemas || shape.CurrentRuntime != want.CurrentRuntime ||
		shape.RuntimeWires != want.RuntimeWires || shape.CurrentWire != want.CurrentWire ||
		shape.PreviousWire != want.PreviousWire || shape.BuiltInSkills != want.BuiltInSkills ||
		shape.BuiltInSkillCases < want.BuiltInSkillCases {
		return fmt.Errorf("Core schema fingerprint mismatch: %s", formatShape(shape))
	}
	return nil
}

func validateCoreAgentPresencePredecessorShape(shape SchemaShape) error {
	want := SchemaShape{
		Digest:            CoreAgentPresencePredecessorDigest,
		Tables:            104,
		Constraints:       817,
		Indexes:           333,
		Triggers:          85,
		CoreIdentities:    1,
		RuntimeControls:   1,
		RuntimeSchemas:    13,
		CurrentRuntime:    1,
		RuntimeWires:      5,
		CurrentWire:       1,
		PreviousWire:      1,
		BuiltInSkills:     30,
		BuiltInSkillCases: 15,
	}
	if shape.Digest != want.Digest || shape.Tables != want.Tables || shape.Constraints != want.Constraints ||
		shape.Indexes != want.Indexes || shape.Triggers != want.Triggers ||
		shape.CoreIdentities != want.CoreIdentities || shape.RuntimeControls != want.RuntimeControls ||
		shape.RuntimeSchemas != want.RuntimeSchemas || shape.CurrentRuntime != want.CurrentRuntime ||
		shape.RuntimeWires != want.RuntimeWires || shape.CurrentWire != want.CurrentWire ||
		shape.PreviousWire != want.PreviousWire || shape.BuiltInSkills != want.BuiltInSkills ||
		shape.BuiltInSkillCases < want.BuiltInSkillCases {
		return fmt.Errorf("Core agent presence predecessor fingerprint mismatch: %s", formatShape(shape))
	}
	return nil
}

func validateCoreRegistryProjectionPredecessorShape(shape SchemaShape) error {
	want := SchemaShape{
		Digest:            CoreRegistryProjectionPredecessorDigest,
		Tables:            97,
		Constraints:       791,
		Indexes:           324,
		Triggers:          80,
		CoreIdentities:    1,
		RuntimeControls:   1,
		RuntimeSchemas:    13,
		CurrentRuntime:    1,
		RuntimeWires:      5,
		CurrentWire:       1,
		PreviousWire:      1,
		BuiltInSkills:     30,
		BuiltInSkillCases: 15,
	}
	if shape.Digest != want.Digest || shape.Tables != want.Tables || shape.Constraints != want.Constraints ||
		shape.Indexes != want.Indexes || shape.Triggers != want.Triggers ||
		shape.CoreIdentities != want.CoreIdentities || shape.RuntimeControls != want.RuntimeControls ||
		shape.RuntimeSchemas != want.RuntimeSchemas || shape.CurrentRuntime != want.CurrentRuntime ||
		shape.RuntimeWires != want.RuntimeWires || shape.CurrentWire != want.CurrentWire ||
		shape.PreviousWire != want.PreviousWire || shape.BuiltInSkills != want.BuiltInSkills ||
		shape.BuiltInSkillCases < want.BuiltInSkillCases {
		return fmt.Errorf("Core registry projection predecessor fingerprint mismatch: %s", formatShape(shape))
	}
	return nil
}

func validateCoreCatalogSourcesPredecessorShape(shape SchemaShape) error {
	want := SchemaShape{
		Digest:            CoreCatalogSourcesPredecessorDigest,
		Tables:            96,
		Constraints:       782,
		Indexes:           322,
		Triggers:          80,
		CoreIdentities:    1,
		RuntimeControls:   1,
		RuntimeSchemas:    13,
		CurrentRuntime:    1,
		RuntimeWires:      5,
		CurrentWire:       1,
		PreviousWire:      1,
		BuiltInSkills:     30,
		BuiltInSkillCases: 15,
	}
	if shape.Digest != want.Digest || shape.Tables != want.Tables || shape.Constraints != want.Constraints ||
		shape.Indexes != want.Indexes || shape.Triggers != want.Triggers ||
		shape.CoreIdentities != want.CoreIdentities || shape.RuntimeControls != want.RuntimeControls ||
		shape.RuntimeSchemas != want.RuntimeSchemas || shape.CurrentRuntime != want.CurrentRuntime ||
		shape.RuntimeWires != want.RuntimeWires || shape.CurrentWire != want.CurrentWire ||
		shape.PreviousWire != want.PreviousWire || shape.BuiltInSkills != want.BuiltInSkills ||
		shape.BuiltInSkillCases < want.BuiltInSkillCases {
		return fmt.Errorf("Core schema fingerprint mismatch: %s", formatShape(shape))
	}
	return nil
}

func validateCoreWorkflowRevisionPredecessorShape(shape SchemaShape) error {
	want := SchemaShape{
		Digest: CoreWorkflowRevisionPredecessorDigest,
		// The exact 105 shape (workflow versions and version foreign keys).
		// Measured on a clean PostgreSQL 16 with 086..105 applied; the digest is
		// a catalog fingerprint and cannot be derived from the DDL alone.
		Tables:            96,
		Constraints:       781,
		Indexes:           322,
		Triggers:          80,
		CoreIdentities:    1,
		RuntimeControls:   1,
		RuntimeSchemas:    13,
		CurrentRuntime:    1,
		RuntimeWires:      5,
		CurrentWire:       1,
		PreviousWire:      1,
		BuiltInSkills:     30,
		BuiltInSkillCases: 15,
	}
	if shape.Digest != want.Digest || shape.Tables != want.Tables || shape.Constraints != want.Constraints ||
		shape.Indexes != want.Indexes || shape.Triggers != want.Triggers ||
		shape.CoreIdentities != want.CoreIdentities || shape.RuntimeControls != want.RuntimeControls ||
		shape.RuntimeSchemas != want.RuntimeSchemas || shape.CurrentRuntime != want.CurrentRuntime ||
		shape.RuntimeWires != want.RuntimeWires || shape.CurrentWire != want.CurrentWire ||
		shape.PreviousWire != want.PreviousWire || shape.BuiltInSkills != want.BuiltInSkills ||
		shape.BuiltInSkillCases < want.BuiltInSkillCases {
		return fmt.Errorf("Core schema fingerprint mismatch: %s", formatShape(shape))
	}
	return nil
}

func validateCoreWorkflowVersionsPredecessorShape(shape SchemaShape) error {
	want := SchemaShape{
		Digest: CoreWorkflowVersionsPredecessorDigest,
		// The exact 104 shape (workflow attempts, logical nodes, stop records,
		// run leases and their indexes).
		// Measured on a clean PostgreSQL 16 with 086..104 applied; the digest is
		// a catalog fingerprint and cannot be derived from the DDL alone.
		Tables:            94,
		Constraints:       761,
		Indexes:           316,
		Triggers:          80,
		CoreIdentities:    1,
		RuntimeControls:   1,
		RuntimeSchemas:    13,
		CurrentRuntime:    1,
		RuntimeWires:      5,
		CurrentWire:       1,
		PreviousWire:      1,
		BuiltInSkills:     30,
		BuiltInSkillCases: 15,
	}
	if shape.Digest != want.Digest || shape.Tables != want.Tables || shape.Constraints != want.Constraints ||
		shape.Indexes != want.Indexes || shape.Triggers != want.Triggers ||
		shape.CoreIdentities != want.CoreIdentities || shape.RuntimeControls != want.RuntimeControls ||
		shape.RuntimeSchemas != want.RuntimeSchemas || shape.CurrentRuntime != want.CurrentRuntime ||
		shape.RuntimeWires != want.RuntimeWires || shape.CurrentWire != want.CurrentWire ||
		shape.PreviousWire != want.PreviousWire || shape.BuiltInSkills != want.BuiltInSkills ||
		shape.BuiltInSkillCases < want.BuiltInSkillCases {
		return fmt.Errorf("Core schema fingerprint mismatch: %s", formatShape(shape))
	}
	return nil
}

func validateCoreWorkflowAttemptsPredecessorShape(shape SchemaShape) error {
	want := SchemaShape{
		Digest: CoreWorkflowAttemptsPredecessorDigest,
		// 103 adds the workflow_admission singleton (primary key, three CHECKs)
		// and the workflow cancellation request columns (one CHECK, one foreign
		// key); Runtime seeds stay fixed.
		// Measured on a clean PostgreSQL 16 with 086..103 applied; the digest is
		// a catalog fingerprint and cannot be derived from the DDL alone.
		Tables:            92,
		Constraints:       736,
		Indexes:           310,
		Triggers:          80,
		CoreIdentities:    1,
		RuntimeControls:   1,
		RuntimeSchemas:    13,
		CurrentRuntime:    1,
		RuntimeWires:      5,
		CurrentWire:       1,
		PreviousWire:      1,
		BuiltInSkills:     30,
		BuiltInSkillCases: 15,
	}
	if shape.Digest != want.Digest || shape.Tables != want.Tables || shape.Constraints != want.Constraints ||
		shape.Indexes != want.Indexes || shape.Triggers != want.Triggers ||
		shape.CoreIdentities != want.CoreIdentities || shape.RuntimeControls != want.RuntimeControls ||
		shape.RuntimeSchemas != want.RuntimeSchemas || shape.CurrentRuntime != want.CurrentRuntime ||
		shape.RuntimeWires != want.RuntimeWires || shape.CurrentWire != want.CurrentWire ||
		shape.PreviousWire != want.PreviousWire || shape.BuiltInSkills != want.BuiltInSkills ||
		shape.BuiltInSkillCases < want.BuiltInSkillCases {
		return fmt.Errorf("Core schema fingerprint mismatch: %s", formatShape(shape))
	}
	return nil
}

func validateCoreWorkflowAdmissionPredecessorShape(shape SchemaShape) error {
	want := SchemaShape{
		Digest: CoreWorkflowAdmissionPredecessorDigest,
		// 102 adds agents.mcp_transport and agents.endpoint_auth_header_name
		// with one CHECK each; Runtime seeds stay fixed.
		// Measured on a clean PostgreSQL 16 with 086..102 applied; the digest is
		// a catalog fingerprint and cannot be derived from the DDL alone.
		Tables:            91,
		Constraints:       730,
		Indexes:           309,
		Triggers:          80,
		CoreIdentities:    1,
		RuntimeControls:   1,
		RuntimeSchemas:    13,
		CurrentRuntime:    1,
		RuntimeWires:      5,
		CurrentWire:       1,
		PreviousWire:      1,
		BuiltInSkills:     30,
		BuiltInSkillCases: 15,
	}
	if shape.Digest != want.Digest || shape.Tables != want.Tables || shape.Constraints != want.Constraints ||
		shape.Indexes != want.Indexes || shape.Triggers != want.Triggers ||
		shape.CoreIdentities != want.CoreIdentities || shape.RuntimeControls != want.RuntimeControls ||
		shape.RuntimeSchemas != want.RuntimeSchemas || shape.CurrentRuntime != want.CurrentRuntime ||
		shape.RuntimeWires != want.RuntimeWires || shape.CurrentWire != want.CurrentWire ||
		shape.PreviousWire != want.PreviousWire || shape.BuiltInSkills != want.BuiltInSkills ||
		shape.BuiltInSkillCases < want.BuiltInSkillCases {
		return fmt.Errorf("Core schema fingerprint mismatch: %s", formatShape(shape))
	}
	return nil
}

func validateCoreMCPTransportPredecessorShape(shape SchemaShape) error {
	want := SchemaShape{
		Digest: CoreMCPTransportPredecessorDigest,
		// 101 adds the published-signal retention index; Runtime seeds stay fixed.
		// Measured on a clean PostgreSQL 16 with 086..101 applied; the digest is
		// a catalog fingerprint and cannot be derived from the DDL alone.
		Tables:            91,
		Constraints:       728,
		Indexes:           309,
		Triggers:          80,
		CoreIdentities:    1,
		RuntimeControls:   1,
		RuntimeSchemas:    13,
		CurrentRuntime:    1,
		RuntimeWires:      5,
		CurrentWire:       1,
		PreviousWire:      1,
		BuiltInSkills:     30,
		BuiltInSkillCases: 15,
	}
	if shape.Digest != want.Digest || shape.Tables != want.Tables || shape.Constraints != want.Constraints ||
		shape.Indexes != want.Indexes || shape.Triggers != want.Triggers ||
		shape.CoreIdentities != want.CoreIdentities || shape.RuntimeControls != want.RuntimeControls ||
		shape.RuntimeSchemas != want.RuntimeSchemas || shape.CurrentRuntime != want.CurrentRuntime ||
		shape.RuntimeWires != want.RuntimeWires || shape.CurrentWire != want.CurrentWire ||
		shape.PreviousWire != want.PreviousWire || shape.BuiltInSkills != want.BuiltInSkills ||
		shape.BuiltInSkillCases < want.BuiltInSkillCases {
		return fmt.Errorf("Core schema fingerprint mismatch: %s", formatShape(shape))
	}
	return nil
}

func validateCoreSignalRetentionPredecessorShape(shape SchemaShape) error {
	want := SchemaShape{
		Digest: CoreSignalRetentionPredecessorDigest,
		// 100 adds controlled authentication migration and certificate rotation.
		// Measured on a clean PostgreSQL 16 with 086..100 applied; the digest is
		// a catalog fingerprint and cannot be derived from the DDL alone.
		Tables:            91,
		Constraints:       728,
		Indexes:           308,
		Triggers:          80,
		CoreIdentities:    1,
		RuntimeControls:   1,
		RuntimeSchemas:    13,
		CurrentRuntime:    1,
		RuntimeWires:      5,
		CurrentWire:       1,
		PreviousWire:      1,
		BuiltInSkills:     30,
		BuiltInSkillCases: 15,
	}
	if shape.Digest != want.Digest || shape.Tables != want.Tables || shape.Constraints != want.Constraints ||
		shape.Indexes != want.Indexes || shape.Triggers != want.Triggers ||
		shape.CoreIdentities != want.CoreIdentities || shape.RuntimeControls != want.RuntimeControls ||
		shape.RuntimeSchemas != want.RuntimeSchemas || shape.CurrentRuntime != want.CurrentRuntime ||
		shape.RuntimeWires != want.RuntimeWires || shape.CurrentWire != want.CurrentWire ||
		shape.PreviousWire != want.PreviousWire || shape.BuiltInSkills != want.BuiltInSkills ||
		shape.BuiltInSkillCases < want.BuiltInSkillCases {
		return fmt.Errorf("Core schema fingerprint mismatch: %s", formatShape(shape))
	}
	return nil
}

func validateCoreAuthenticationPredecessorShape(shape SchemaShape) error {
	want := SchemaShape{
		Digest: CoreAuthenticationPredecessorDigest,
		// 099 binds exact feature sets to controlled upgrades and advances Runtime readiness.
		// Measured on a clean PostgreSQL 16 with 086..099 applied; the digest is
		// a catalog fingerprint and cannot be derived from the DDL alone.
		Tables:            88,
		Constraints:       714,
		Indexes:           303,
		Triggers:          75,
		CoreIdentities:    1,
		RuntimeControls:   1,
		RuntimeSchemas:    12,
		CurrentRuntime:    1,
		RuntimeWires:      5,
		CurrentWire:       1,
		PreviousWire:      1,
		BuiltInSkills:     30,
		BuiltInSkillCases: 15,
	}
	if shape.Digest != want.Digest || shape.Tables != want.Tables || shape.Constraints != want.Constraints ||
		shape.Indexes != want.Indexes || shape.Triggers != want.Triggers ||
		shape.CoreIdentities != want.CoreIdentities || shape.RuntimeControls != want.RuntimeControls ||
		shape.RuntimeSchemas != want.RuntimeSchemas || shape.CurrentRuntime != want.CurrentRuntime ||
		shape.RuntimeWires != want.RuntimeWires || shape.CurrentWire != want.CurrentWire ||
		shape.PreviousWire != want.PreviousWire || shape.BuiltInSkills != want.BuiltInSkills ||
		shape.BuiltInSkillCases < want.BuiltInSkillCases {
		return fmt.Errorf("Core schema fingerprint mismatch: %s", formatShape(shape))
	}
	return nil
}

func validateCoreFeatureUpgradePredecessorShape(shape SchemaShape) error {
	want := SchemaShape{
		Digest: CoreFeatureUpgradePredecessorDigest,
		// 098 adds owner MCP grants and immutable execution evidence; Runtime seeds stay fixed.
		// Measured on a clean PostgreSQL 16 with 086..098 applied; the digest is
		// a catalog fingerprint and cannot be derived from the DDL alone.
		Tables:            88,
		Constraints:       713,
		Indexes:           303,
		Triggers:          75,
		CoreIdentities:    1,
		RuntimeControls:   1,
		RuntimeSchemas:    11,
		CurrentRuntime:    1,
		RuntimeWires:      5,
		CurrentWire:       1,
		PreviousWire:      1,
		BuiltInSkills:     30,
		BuiltInSkillCases: 15,
	}
	if shape.Digest != want.Digest || shape.Tables != want.Tables || shape.Constraints != want.Constraints ||
		shape.Indexes != want.Indexes || shape.Triggers != want.Triggers ||
		shape.CoreIdentities != want.CoreIdentities || shape.RuntimeControls != want.RuntimeControls ||
		shape.RuntimeSchemas != want.RuntimeSchemas || shape.CurrentRuntime != want.CurrentRuntime ||
		shape.RuntimeWires != want.RuntimeWires || shape.CurrentWire != want.CurrentWire ||
		shape.PreviousWire != want.PreviousWire || shape.BuiltInSkills != want.BuiltInSkills ||
		shape.BuiltInSkillCases < want.BuiltInSkillCases {
		return fmt.Errorf("Core schema fingerprint mismatch: %s", formatShape(shape))
	}
	return nil
}

func validateCoreMCPBindingPredecessorShape(shape SchemaShape) error {
	want := SchemaShape{
		Digest: CoreMCPBindingPredecessorDigest,
		// 097 adds display metadata only; Runtime seeds and execution contracts stay fixed.
		// Measured on a clean PostgreSQL 16 with 086..097 applied; the digest is
		// a catalog fingerprint and cannot be derived from the DDL alone.
		Tables:            85,
		Constraints:       698,
		Indexes:           294,
		Triggers:          75,
		CoreIdentities:    1,
		RuntimeControls:   1,
		RuntimeSchemas:    11,
		CurrentRuntime:    1,
		RuntimeWires:      5,
		CurrentWire:       1,
		PreviousWire:      1,
		BuiltInSkills:     30,
		BuiltInSkillCases: 15,
	}
	if shape.Digest != want.Digest || shape.Tables != want.Tables || shape.Constraints != want.Constraints ||
		shape.Indexes != want.Indexes || shape.Triggers != want.Triggers ||
		shape.CoreIdentities != want.CoreIdentities || shape.RuntimeControls != want.RuntimeControls ||
		shape.RuntimeSchemas != want.RuntimeSchemas || shape.CurrentRuntime != want.CurrentRuntime ||
		shape.RuntimeWires != want.RuntimeWires || shape.CurrentWire != want.CurrentWire ||
		shape.PreviousWire != want.PreviousWire || shape.BuiltInSkills != want.BuiltInSkills ||
		shape.BuiltInSkillCases < want.BuiltInSkillCases {
		return fmt.Errorf("Core schema fingerprint mismatch: %s", formatShape(shape))
	}
	return nil
}

func validateCoreResourceMetadataPredecessorShape(shape SchemaShape) error {
	want := SchemaShape{
		Digest: CoreResourceMetadataPredecessorDigest,
		// 096 adds package visibility, version publication and import provenance.
		// Measured on a clean PostgreSQL 16 with 086..096 applied; the digest is
		// a catalog fingerprint and cannot be derived from the DDL alone.
		Tables:            84,
		Constraints:       692,
		Indexes:           293,
		Triggers:          75,
		CoreIdentities:    1,
		RuntimeControls:   1,
		RuntimeSchemas:    11,
		CurrentRuntime:    1,
		RuntimeWires:      5,
		CurrentWire:       1,
		PreviousWire:      1,
		BuiltInSkills:     30,
		BuiltInSkillCases: 15,
	}
	if shape.Digest != want.Digest || shape.Tables != want.Tables || shape.Constraints != want.Constraints ||
		shape.Indexes != want.Indexes || shape.Triggers != want.Triggers ||
		shape.CoreIdentities != want.CoreIdentities || shape.RuntimeControls != want.RuntimeControls ||
		shape.RuntimeSchemas != want.RuntimeSchemas || shape.CurrentRuntime != want.CurrentRuntime ||
		shape.RuntimeWires != want.RuntimeWires || shape.CurrentWire != want.CurrentWire ||
		shape.PreviousWire != want.PreviousWire || shape.BuiltInSkills != want.BuiltInSkills ||
		shape.BuiltInSkillCases < want.BuiltInSkillCases {
		return fmt.Errorf("Core schema fingerprint mismatch: %s", formatShape(shape))
	}
	return nil
}

func validateCorePublicationPredecessorShape(shape SchemaShape) error {
	want := SchemaShape{
		Digest: CorePackagePublicationPredecessorDigest,
		// 095 adds controlled Node operations, revisions and successor admissions.
		// Measured on a clean PostgreSQL 16 with 086..095 applied; the digest is
		// a catalog fingerprint and cannot be derived from the DDL alone.
		Tables:            84,
		Constraints:       691,
		Indexes:           290,
		Triggers:          75,
		CoreIdentities:    1,
		RuntimeControls:   1,
		RuntimeSchemas:    11,
		CurrentRuntime:    1,
		RuntimeWires:      5,
		CurrentWire:       1,
		PreviousWire:      1,
		BuiltInSkills:     30,
		BuiltInSkillCases: 15,
	}
	if shape.Digest != want.Digest || shape.Tables != want.Tables || shape.Constraints != want.Constraints ||
		shape.Indexes != want.Indexes || shape.Triggers != want.Triggers ||
		shape.CoreIdentities != want.CoreIdentities || shape.RuntimeControls != want.RuntimeControls ||
		shape.RuntimeSchemas != want.RuntimeSchemas || shape.CurrentRuntime != want.CurrentRuntime ||
		shape.RuntimeWires != want.RuntimeWires || shape.CurrentWire != want.CurrentWire ||
		shape.PreviousWire != want.PreviousWire || shape.BuiltInSkills != want.BuiltInSkills ||
		shape.BuiltInSkillCases < want.BuiltInSkillCases {
		return fmt.Errorf("Core schema fingerprint mismatch: %s", formatShape(shape))
	}
	return nil
}

func validateCoreNodeUpgradePredecessorShape(shape SchemaShape) error {
	want := SchemaShape{
		Digest: CoreNodeUpgradePredecessorDigest,
		// 094 adds expiring CLI authorization grants and shared rate counters.
		// Measured on a clean PostgreSQL 16 with 086..094 applied; the digest is
		// a catalog fingerprint and cannot be derived from the DDL alone.
		Tables:            81,
		Constraints:       670,
		Indexes:           286,
		Triggers:          70,
		CoreIdentities:    1,
		RuntimeControls:   1,
		RuntimeSchemas:    10,
		CurrentRuntime:    1,
		RuntimeWires:      5,
		CurrentWire:       1,
		PreviousWire:      1,
		BuiltInSkills:     30,
		BuiltInSkillCases: 15,
	}
	if shape.Digest != want.Digest || shape.Tables != want.Tables || shape.Constraints != want.Constraints ||
		shape.Indexes != want.Indexes || shape.Triggers != want.Triggers ||
		shape.CoreIdentities != want.CoreIdentities || shape.RuntimeControls != want.RuntimeControls ||
		shape.RuntimeSchemas != want.RuntimeSchemas || shape.CurrentRuntime != want.CurrentRuntime ||
		shape.RuntimeWires != want.RuntimeWires || shape.CurrentWire != want.CurrentWire ||
		shape.PreviousWire != want.PreviousWire || shape.BuiltInSkills != want.BuiltInSkills ||
		shape.BuiltInSkillCases < want.BuiltInSkillCases {
		return fmt.Errorf("Core schema fingerprint mismatch: %s", formatShape(shape))
	}
	return nil
}

func validateCoreLoginPredecessorShape(shape SchemaShape) error {
	want := SchemaShape{
		Digest: CoreCLILoginPredecessorDigest,
		// 093 adds private package versions, bindings and Run snapshots.
		// Measured on a clean PostgreSQL 16 with 086..093 applied; the digest is
		// a catalog fingerprint and cannot be derived from the DDL alone.
		Tables:            79,
		Constraints:       664,
		Indexes:           281,
		Triggers:          70,
		CoreIdentities:    1,
		RuntimeControls:   1,
		RuntimeSchemas:    10,
		CurrentRuntime:    1,
		RuntimeWires:      5,
		CurrentWire:       1,
		PreviousWire:      1,
		BuiltInSkills:     30,
		BuiltInSkillCases: 15,
	}
	if shape.Digest != want.Digest || shape.Tables != want.Tables || shape.Constraints != want.Constraints ||
		shape.Indexes != want.Indexes || shape.Triggers != want.Triggers ||
		shape.CoreIdentities != want.CoreIdentities || shape.RuntimeControls != want.RuntimeControls ||
		shape.RuntimeSchemas != want.RuntimeSchemas || shape.CurrentRuntime != want.CurrentRuntime ||
		shape.RuntimeWires != want.RuntimeWires || shape.CurrentWire != want.CurrentWire ||
		shape.PreviousWire != want.PreviousWire || shape.BuiltInSkills != want.BuiltInSkills ||
		shape.BuiltInSkillCases < want.BuiltInSkillCases {
		return fmt.Errorf("Core schema fingerprint mismatch: %s", formatShape(shape))
	}
	return nil
}

func validateCorePackagePredecessorShape(shape SchemaShape) error {
	want := SchemaShape{
		Digest: CoreSkillPackagePredecessorDigest,
		// 092 adds browser_observable_attempts and browser_observation_audits.
		// Measured on a clean PostgreSQL 16 with 086..092 applied; the digest is
		// a catalog fingerprint and cannot be derived from the DDL alone.
		Tables:            75,
		Constraints:       641,
		Indexes:           272,
		Triggers:          70,
		CoreIdentities:    1,
		RuntimeControls:   1,
		RuntimeSchemas:    10,
		CurrentRuntime:    1,
		RuntimeWires:      5,
		CurrentWire:       1,
		PreviousWire:      1,
		BuiltInSkills:     30,
		BuiltInSkillCases: 15,
	}
	if shape.Digest != want.Digest || shape.Tables != want.Tables || shape.Constraints != want.Constraints ||
		shape.Indexes != want.Indexes || shape.Triggers != want.Triggers ||
		shape.CoreIdentities != want.CoreIdentities || shape.RuntimeControls != want.RuntimeControls ||
		shape.RuntimeSchemas != want.RuntimeSchemas || shape.CurrentRuntime != want.CurrentRuntime ||
		shape.RuntimeWires != want.RuntimeWires || shape.CurrentWire != want.CurrentWire ||
		shape.PreviousWire != want.PreviousWire || shape.BuiltInSkills != want.BuiltInSkills ||
		shape.BuiltInSkillCases < want.BuiltInSkillCases {
		return fmt.Errorf("Core schema fingerprint mismatch: %s", formatShape(shape))
	}
	return nil
}

func validateCorePredecessorShape(shape SchemaShape, version int64) error {
	if version == CoreAgentPresencePredecessorVersion {
		return validateCoreAgentPresencePredecessorShape(shape)
	}
	if version == CoreRegistryProjectionPredecessorVersion {
		return validateCoreRegistryProjectionPredecessorShape(shape)
	}
	if version == CoreCatalogSourcesPredecessorVersion {
		return validateCoreCatalogSourcesPredecessorShape(shape)
	}
	if version == CoreWorkflowRevisionPredecessorVersion {
		return validateCoreWorkflowRevisionPredecessorShape(shape)
	}
	if version == CoreWorkflowVersionsPredecessorVersion {
		return validateCoreWorkflowVersionsPredecessorShape(shape)
	}
	if version == CoreWorkflowAttemptsPredecessorVersion {
		return validateCoreWorkflowAttemptsPredecessorShape(shape)
	}
	if version == CoreWorkflowAdmissionPredecessorVersion {
		return validateCoreWorkflowAdmissionPredecessorShape(shape)
	}
	if version == CoreMCPTransportPredecessorVersion {
		return validateCoreMCPTransportPredecessorShape(shape)
	}
	if version == CoreSignalRetentionPredecessorVersion {
		return validateCoreSignalRetentionPredecessorShape(shape)
	}
	if version == CoreAuthenticationPredecessorVersion {
		return validateCoreAuthenticationPredecessorShape(shape)
	}
	if version == CoreFeatureUpgradePredecessorVersion {
		return validateCoreFeatureUpgradePredecessorShape(shape)
	}
	if version == CoreMCPBindingPredecessorVersion {
		return validateCoreMCPBindingPredecessorShape(shape)
	}
	if version == CoreResourceMetadataPredecessorVersion {
		return validateCoreResourceMetadataPredecessorShape(shape)
	}
	if version == CorePackagePublicationPredecessorVersion {
		return validateCorePublicationPredecessorShape(shape)
	}
	if version == CoreNodeUpgradePredecessorVersion {
		return validateCoreNodeUpgradePredecessorShape(shape)
	}
	if version == CoreCLILoginPredecessorVersion {
		return validateCoreLoginPredecessorShape(shape)
	}
	if version == CoreSkillPackagePredecessorVersion {
		return validateCorePackagePredecessorShape(shape)
	}
	return validateCoreUpgradeShape(shape)
}

func validateCoreUpgradeShape(shape SchemaShape) error {
	want := SchemaShape{
		Digest:            CoreUpgradeSchemaDigest,
		Tables:            73,
		Constraints:       626,
		Indexes:           267,
		Triggers:          70,
		CoreIdentities:    1,
		RuntimeControls:   1,
		RuntimeSchemas:    10,
		CurrentRuntime:    1,
		RuntimeWires:      5,
		CurrentWire:       1,
		PreviousWire:      1,
		BuiltInSkills:     30,
		BuiltInSkillCases: 15,
	}
	if shape.Digest != want.Digest ||
		shape.Tables != want.Tables ||
		shape.Constraints != want.Constraints ||
		shape.Indexes != want.Indexes ||
		shape.Triggers != want.Triggers ||
		shape.CoreIdentities != want.CoreIdentities ||
		shape.RuntimeControls != want.RuntimeControls ||
		shape.RuntimeSchemas != want.RuntimeSchemas ||
		shape.CurrentRuntime != want.CurrentRuntime ||
		shape.RuntimeWires != want.RuntimeWires ||
		shape.CurrentWire != want.CurrentWire ||
		shape.PreviousWire != want.PreviousWire ||
		shape.BuiltInSkills != want.BuiltInSkills ||
		shape.BuiltInSkillCases < want.BuiltInSkillCases {
		return fmt.Errorf(
			"Core schema fingerprint mismatch for supported version %d upgrade: %s",
			CoreUpgradeVersion,
			formatShape(shape),
		)
	}
	return nil
}

func validateCoreReviewedBridgeShape(shape SchemaShape) error {
	want := SchemaShape{
		Digest:            CoreReviewedBridgeSchemaDigest,
		Tables:            72,
		Constraints:       615,
		Indexes:           265,
		Triggers:          70,
		CoreIdentities:    1,
		RuntimeControls:   1,
		RuntimeSchemas:    10,
		CurrentRuntime:    1,
		RuntimeWires:      5,
		CurrentWire:       1,
		PreviousWire:      1,
		BuiltInSkills:     30,
		BuiltInSkillCases: 15,
	}
	if shape.Digest != want.Digest ||
		shape.Tables != want.Tables ||
		shape.Constraints != want.Constraints ||
		shape.Indexes != want.Indexes ||
		shape.Triggers != want.Triggers ||
		shape.CoreIdentities != want.CoreIdentities ||
		shape.RuntimeControls != want.RuntimeControls ||
		shape.RuntimeSchemas != want.RuntimeSchemas ||
		shape.CurrentRuntime != want.CurrentRuntime ||
		shape.RuntimeWires != want.RuntimeWires ||
		shape.CurrentWire != want.CurrentWire ||
		shape.PreviousWire != want.PreviousWire ||
		shape.BuiltInSkills != want.BuiltInSkills ||
		shape.BuiltInSkillCases < want.BuiltInSkillCases {
		return fmt.Errorf(
			"Core schema fingerprint mismatch for reviewed version %d bridge: %s",
			CoreReviewedBridgeVersion,
			formatShape(shape),
		)
	}
	return nil
}

func validateCoreLegacyBridgeShape(shape SchemaShape) error {
	want := SchemaShape{
		Digest:            CoreLegacyBridgeSchemaDigest,
		Tables:            69,
		Constraints:       587,
		Indexes:           259,
		Triggers:          70,
		CoreIdentities:    1,
		RuntimeControls:   1,
		RuntimeSchemas:    10,
		CurrentRuntime:    1,
		RuntimeWires:      5,
		CurrentWire:       1,
		PreviousWire:      1,
		BuiltInSkills:     30,
		BuiltInSkillCases: 15,
	}
	if shape.Digest != want.Digest ||
		shape.Tables != want.Tables ||
		shape.Constraints != want.Constraints ||
		shape.Indexes != want.Indexes ||
		shape.Triggers != want.Triggers ||
		shape.CoreIdentities != want.CoreIdentities ||
		shape.RuntimeControls != want.RuntimeControls ||
		shape.RuntimeSchemas != want.RuntimeSchemas ||
		shape.CurrentRuntime != want.CurrentRuntime ||
		shape.RuntimeWires != want.RuntimeWires ||
		shape.CurrentWire != want.CurrentWire ||
		shape.PreviousWire != want.PreviousWire ||
		shape.BuiltInSkills != want.BuiltInSkills ||
		shape.BuiltInSkillCases < want.BuiltInSkillCases {
		return fmt.Errorf(
			"Core schema fingerprint mismatch for reviewed version %d bridge: %s",
			CoreLegacyBridgeVersion,
			formatShape(shape),
		)
	}
	return nil
}

func validateCloudShape(shape SchemaShape, obsolete int64) error {
	if shape.Digest != CloudSchemaDigest || shape.Tables != 7 || shape.Constraints != 72 || shape.Indexes != 30 ||
		shape.Triggers != 5 || shape.GuardFunctions != 1 || obsolete != 0 {
		return fmt.Errorf("Cloud schema fingerprint mismatch: %s obsolete=%d", formatShape(shape), obsolete)
	}
	return nil
}

func formatShape(shape SchemaShape) string {
	parts := []string{
		fmt.Sprintf("digest=%s", shape.Digest),
		fmt.Sprintf("tables=%d", shape.Tables),
		fmt.Sprintf("constraints=%d", shape.Constraints),
		fmt.Sprintf("indexes=%d", shape.Indexes),
		fmt.Sprintf("triggers=%d", shape.Triggers),
		fmt.Sprintf("guard_functions=%d", shape.GuardFunctions),
		fmt.Sprintf("runtime_schemas=%d", shape.RuntimeSchemas),
		fmt.Sprintf("runtime_wires=%d", shape.RuntimeWires),
	}
	return strings.Join(parts, ",")
}
