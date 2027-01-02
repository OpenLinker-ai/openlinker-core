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
	CoreVersion                         int64 = 135
	CoreCollaborationPredecessorVersion int64 = 109
	CoreCollaborationPredecessorDigest        = "7c3480b9bb47b269d2f9281e27df1596746be6de8919b9f5194c0017ca654ca7"
	// CoreShapeVersion is the migration version the shape constants below were
	// measured against. The digest and the object counts come from a live
	// catalog, so adding a migration cannot update them offline; leaving them
	// stale would pass every test and then fail the postflight shape check at
	// deploy time. A test requires these two to match, turning that into a
	// local failure with an explicit instruction.
	CoreShapeVersion                         int64 = 135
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
	CoreSchemaDigest                     = "f4afd427ed071d6f8f66bb86e447e36f0d401737d1035480e5783742ede01a56"
	CoreUpgradeSchemaDigest              = "1b2591b579018b4edd6465e19f36823fca28af01068742358293d1367c1c1ed8"
	CoreReviewedBridgeSchemaDigest       = "fb26f772c0a32842f968a7b6f3b6afcf0b0cdf89f20df556a7df6d67e0aa1e3e"
	CoreLegacyBridgeSchemaDigest         = "6c22808a8cd658cf827a5828a92d3343f040d7d6ff3302f9fdab691fe90aec5b"
	CloudSchemaDigest                    = "0cf21f9a518d9875e62e66e1b490148e45b67eaaeddf9cab118efd778575abd5"
)

var coreTables = []string{
	"collaboration_grants",
	"collaboration_rate_limits",
	"user_token_collaboration_grants",
	"cli_login_grant_snapshots",
	"run_authorization_basis",
	"work_run_origins",
	"work_mode",
	"work_accounts",
	"work_invalidations",
	"work_items",
	"work_creations",
	"work_terms",
	"work_offers",
	"work_blockers",
	"work_previews",
	"work_deliveries",
	"work_recipients",
	"work_sources",
	"work_reviews",
	"work_decisions",
	"review_rounds",
	"round_members",
	"review_votes",
	"round_results",
	"work_events",
	"work_operations",
	"work_limits",
	"work_usage",
	"work_snapshots",
	"work_deletion_jobs",
	"interaction_policies",
	"run_interaction_policies",
	"interaction_attempt_policies",
	"interaction_requests",
	"work_sessions",
	"work_session_roots",
	"work_session_members",
	"work_session_proposals",
	"work_session_turns",
	"work_session_streams",
	"work_session_events",
	"work_flows",
	"work_stages",
	"work_gates",
	"work_launches",
	"work_stops",
	"work_flow_interrupts",
	"workflow_private_runs",
	"workflow_private_children",
	"work_flow_incidents",
	"workflow_stage_incidents",
	"work_parts",
	"part_children",
	"part_links",
	"part_candidates",
	"assembly_drafts",
	"assembly_selections",
	"inclusions",
	"part_delivery_authors",
	"work_comments",
	"work_comment_mentions",
	"work_file_limits",
	"work_file_erasure",
	"work_files",
	"work_file_chunks",
	"work_delivery_files",
	"work_plan_principals",
	"work_plans",
	"work_plan_rules",
	"work_plan_connections",
	"work_plan_objects",
	"work_plan_bindings",
	"work_plan_deliveries",
	"work_plan_jobs",
	"work_plan_periods",
	"work_plan_occurrences",
	"work_rosters",
	"work_roster_members",
	"work_roster_events",
	"work_roster_reports",
	"work_inbox_state",
	"work_inbox_users",
	"work_inbox_seats",
	"work_inbox_entries",
	"work_outbox",
	"work_notices",
	"work_archives",
	"work_inbox_snapshots",
	"work_inbox_segments",
	"work_inbox_pages",
	"work_metric_publications",
	"work_metric_waits",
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
	Digest                 string
	Tables                 int64
	Columns                int64
	WorkModes              int64
	WorkFileLimits         int64
	ExternalFileColumns    int64
	WorkInboxStates        int64
	InvalidNextSeeds       int64
	MismatchedRuntimeSeeds int64
	Constraints            int64
	Indexes                int64
	Triggers               int64
	GuardFunctions         int64
	CoreIdentities         int64
	RuntimeControls        int64
	RuntimeSchemas         int64
	CurrentRuntime         int64
	RuntimeWires           int64
	CurrentWire            int64
	PreviousWire           int64
	BuiltInSkills          int64
	BuiltInSkillCases      int64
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
	InvalidCoreIndexes    int64
	InvalidCloudIndexes   int64
	InactiveCoreTriggers  int64
	InactiveCloudTriggers int64
}

// Inspect reads initialization evidence without creating migration tables.
func Inspect(ctx context.Context, databaseURL string) (Snapshot, error) {
	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		return Snapshot{}, fmt.Errorf("connect migration inspection database: %w", err)
	}
	defer func() { _ = conn.Close(context.Background()) }()

	return InspectConn(ctx, conn)
}

func InspectConn(ctx context.Context, conn *pgx.Conn) (Snapshot, error) {
	if conn == nil {
		return Snapshot{}, errors.New("migration inspection requires a connection")
	}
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
		SELECT count(*) FILTER (WHERE table_relation.relname = ANY($1::text[])),
               count(*) FILTER (WHERE table_relation.relname = ANY($2::text[]))
        FROM pg_catalog.pg_index index_metadata
		JOIN pg_catalog.pg_class table_relation
		  ON table_relation.oid = index_metadata.indrelid
		JOIN pg_catalog.pg_namespace table_namespace
		  ON table_namespace.oid = table_relation.relnamespace
		WHERE table_namespace.nspname = 'public'

		  AND NOT (index_metadata.indisvalid AND index_metadata.indisready)
	`, coreTables, cloudTables).Scan(&snapshot.InvalidCoreIndexes, &snapshot.InvalidCloudIndexes); err != nil {
		return Snapshot{}, fmt.Errorf("inspect Core index validity: %w", err)
	}
	if err := conn.QueryRow(ctx, `
        SELECT count(*) FILTER (WHERE c.relname = ANY($1::text[])),
               count(*) FILTER (WHERE c.relname = ANY($2::text[]))
        FROM pg_catalog.pg_trigger t
        JOIN pg_catalog.pg_class c ON c.oid=t.tgrelid
        WHERE c.relnamespace='public'::regnamespace AND t.tgenabled <> 'O'
    `, coreTables, cloudTables).Scan(&snapshot.InactiveCoreTriggers, &snapshot.InactiveCloudTriggers); err != nil {
		return Snapshot{}, fmt.Errorf("inspect database trigger status: %w", err)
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

	if expected, ok := coreCatalogs[snapshot.Core.Version]; ok && snapshot.CoreShape.Tables == expected.Tables {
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
	if err := conn.QueryRow(ctx, `
        SELECT count(*) FROM pg_catalog.pg_proc p
        WHERE p.pronamespace='public'::regnamespace
          AND (p.proname='service_listings_guard_slug')=$1::boolean
    `, cloud).Scan(&shape.GuardFunctions); err != nil {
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
	if err := conn.QueryRow(ctx, `
        SELECT count(*) FROM pg_catalog.pg_attribute a
        JOIN pg_catalog.pg_class c ON c.oid=a.attrelid
        WHERE c.relnamespace='public'::regnamespace AND c.relkind IN ('r','p')
          AND c.relname=ANY($1::text[]) AND a.attnum > 0 AND NOT a.attisdropped
    `, tables).Scan(&shape.Columns); err != nil {
		return SchemaShape{}, err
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
			SELECT 'column', t.relname || '/' ||
			       lpad((row_number() OVER (PARTITION BY t.oid ORDER BY a.attnum))::text, 5, '0'),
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
	if err := inspectRuntimeSeeds(ctx, conn, shape, version); err != nil {
		return err
	}
	if version >= 111 {
		if err := conn.QueryRow(ctx, `SELECT count(*) FROM public.work_mode WHERE singleton`).Scan(&shape.WorkModes); err != nil {
			return fmt.Errorf("inspect collaboration mode: %w", err)
		}
	}
	if version >= 116 {
		if err := conn.QueryRow(ctx, `
            SELECT (SELECT count(*) FROM public.work_file_limits WHERE singleton),
                   (SELECT count(*) FROM pg_catalog.pg_attribute
                    WHERE attrelid='public.work_file_chunks'::regclass AND attname='content'
                      AND attstorage='e' AND NOT attisdropped)
        `).Scan(&shape.WorkFileLimits, &shape.ExternalFileColumns); err != nil {
			return fmt.Errorf("inspect collaboration file limits and storage: %w", err)
		}
	}
	if version >= 118 {
		if err := conn.QueryRow(ctx, `SELECT count(*) FROM public.work_inbox_state WHERE singleton`).Scan(&shape.WorkInboxStates); err != nil {
			return fmt.Errorf("inspect collaboration inbox state: %w", err)
		}
	}
	if version >= 119 {
		if err := inspectNextSeeds(ctx, conn, shape, version); err != nil {
			return err
		}
	}
	queries := []struct {
		label string
		query string
		args  []any
		dest  *int64
	}{
		{"Core instance identity", `SELECT count(*) FROM public.core_instance_identity WHERE singleton`, nil, &shape.CoreIdentities},
		{"Runtime cluster control", `SELECT count(*) FROM public.runtime_cluster_control WHERE singleton_id = 1`, nil, &shape.RuntimeControls},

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
		if s.NonBookkeepingObjects != 0 || s.CoreShape.GuardFunctions != 0 || s.CloudShape.GuardFunctions != 0 {
			return false, fmt.Errorf("Core initialization requires an empty database; found %d public relations and %d functions", s.NonBookkeepingObjects, s.CoreShape.GuardFunctions+s.CloudShape.GuardFunctions)
		}
		if s.Cloud.Exists {
			return false, errors.New("Core initialization found Cloud migration bookkeeping without Core")
		}
		return false, nil
	}
	if err := s.validateCoreCatalog(); err != nil {
		return false, err
	}
	if s.Cloud.Exists {
		if err := validateMigrationTableState("Cloud", s.Cloud); err != nil {
			return false, err
		}
		if s.CloudShape.Tables != int64(len(cloudTables)) || s.CloudShape.GuardFunctions == 0 || s.ObsoleteCloudObjects != 0 {
			return false, errors.New("Core migration found a partial or legacy Cloud schema")
		}
	} else if s.CloudShape.Tables != 0 || s.CloudShape.GuardFunctions != 0 || s.ObsoleteCloudObjects != 0 {
		return false, errors.New("Core migration found a partial or legacy Cloud schema")
	}
	if err := s.validateKnownRelations(); err != nil {
		return false, err
	}
	return s.Core.Version == CoreVersion, nil
}

func (s Snapshot) validateCoreCatalog() error {
	if err := validateMigrationTableState("Core", s.Core); err != nil {
		return err
	}
	expected, ok := expectedCoreShape(s.Core.Version)
	if !ok || s.Core.Version > CoreVersion {
		return fmt.Errorf("Core migration %d is unsupported; rebuild an empty database at version %d", s.Core.Version, CoreVersion)
	}
	if s.Core.Version == CoreVersion {
		if !s.CallbackOwnerIndexValid {
			return errors.New("idx_task_callback_subscriptions_owner is missing or invalid")
		}
		if s.UnclassifiedBrowserAgents != 0 {
			return fmt.Errorf("Core Browser Agent profile backfill is incomplete: %d historical Browser Agents are unclassified", s.UnclassifiedBrowserAgents)
		}
	} else if s.Core.Version >= CoreCLILoginPredecessorVersion && (!s.CallbackOwnerIndexValid || s.UnclassifiedBrowserAgents != 0) {
		return errors.New("Core predecessor has invalid callback index or incomplete Browser profile backfill")
	}
	if s.InvalidCoreIndexes != 0 || s.InvalidCloudIndexes != 0 {
		return fmt.Errorf("invalid indexes: Core=%d Cloud=%d; rebuild them before migrating", s.InvalidCoreIndexes, s.InvalidCloudIndexes)
	}
	if s.InactiveCoreTriggers != 0 || s.InactiveCloudTriggers != 0 {
		return fmt.Errorf("unexpected trigger state: Core=%d Cloud=%d", s.InactiveCoreTriggers, s.InactiveCloudTriggers)
	}
	if s.CoreShape.BuiltInSkillCases > expected.BuiltInSkillCases {
		expected.BuiltInSkillCases = s.CoreShape.BuiltInSkillCases
	}
	if s.CoreShape != expected {
		return fmt.Errorf("Core schema fingerprint mismatch for version %d: %s", s.Core.Version, formatShape(s.CoreShape))
	}
	return nil
}

func (s Snapshot) ValidateCloudPrerequisites() error {
	if err := s.validateCoreCatalog(); err != nil {
		return fmt.Errorf("Cloud initialization requires current Core: %w", err)
	}
	if !s.Cloud.Exists {
		if s.Core.Version != CoreVersion {
			return errors.New("Cloud initialization requires Core to complete its supported migration before a fresh Cloud schema is installed")
		}
		if s.CloudShape.Tables != 0 || s.CloudShape.GuardFunctions != 0 || s.ObsoleteCloudObjects != 0 {
			return errors.New("Cloud initialization found a partial or legacy Cloud schema")
		}
	} else if err := validateMigrationTableState("Cloud", s.Cloud); err != nil {
		return err
	}
	return s.validateKnownRelations()
}

func (s Snapshot) ValidateCloudUp() (bool, error) {
	if err := s.ValidateCloudPrerequisites(); err != nil {
		return false, err
	}
	if !s.Cloud.Exists {
		return false, nil
	}
	if err := validateMigrationTable("Cloud", s.Cloud, CloudVersion); err != nil {
		return false, err
	}
	if err := validateCloudShape(s.CloudShape, s.ObsoleteCloudObjects); err != nil {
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

func validateCloudShape(shape SchemaShape, obsolete int64) error {
	if shape.Digest != CloudSchemaDigest || shape.Tables != 7 || shape.Columns != 103 || shape.Constraints != 72 || shape.Indexes != 30 ||
		shape.Triggers != 5 || shape.GuardFunctions != 1 || obsolete != 0 {
		return fmt.Errorf("Cloud schema fingerprint mismatch: %s obsolete=%d", formatShape(shape), obsolete)
	}
	return nil
}

func formatShape(shape SchemaShape) string {
	parts := []string{
		fmt.Sprintf("digest=%s", shape.Digest),
		fmt.Sprintf("tables=%d", shape.Tables),
		fmt.Sprintf("columns=%d", shape.Columns),
		fmt.Sprintf("work_modes=%d", shape.WorkModes),
		fmt.Sprintf("file_limits=%d", shape.WorkFileLimits),
		fmt.Sprintf("external_file_columns=%d", shape.ExternalFileColumns),
		fmt.Sprintf("inbox_states=%d", shape.WorkInboxStates),
		fmt.Sprintf("invalid_next_seeds=%d", shape.InvalidNextSeeds),
		fmt.Sprintf("runtime_current=%d", shape.CurrentRuntime),
		fmt.Sprintf("runtime_seed_mismatches=%d", shape.MismatchedRuntimeSeeds),
		fmt.Sprintf("constraints=%d", shape.Constraints),
		fmt.Sprintf("indexes=%d", shape.Indexes),
		fmt.Sprintf("triggers=%d", shape.Triggers),
		fmt.Sprintf("guard_functions=%d", shape.GuardFunctions),
		fmt.Sprintf("runtime_schemas=%d", shape.RuntimeSchemas),
		fmt.Sprintf("runtime_wires=%d", shape.RuntimeWires),
	}
	return strings.Join(parts, ",")
}
