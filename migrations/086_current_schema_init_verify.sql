-- 086_current_schema_init_verify.sql
-- Run after the complete Core migration chain and before Cloud initialization.

DO $$
DECLARE
    public_tables BIGINT;
    public_columns BIGINT;
    public_constraints BIGINT;
    public_indexes BIGINT;
    public_triggers BIGINT;
    public_functions BIGINT;
BEGIN
    SELECT count(*) INTO public_tables
    FROM pg_catalog.pg_tables
    WHERE schemaname = 'public'
      AND tablename NOT IN ('schema_migrations', 'schema_migrations_cloud');
    IF public_tables <> 290 THEN
        RAISE EXCEPTION 'Core initializer table count is %, expected 290', public_tables;
    END IF;

    SELECT count(*) INTO public_columns
    FROM pg_catalog.pg_attribute a
    JOIN pg_catalog.pg_class r ON r.oid = a.attrelid
    WHERE r.relnamespace = 'public'::regnamespace
      AND r.relkind IN ('r', 'p')
      AND r.relname NOT IN ('schema_migrations', 'schema_migrations_cloud')
      AND a.attnum > 0 AND NOT a.attisdropped;
    IF public_columns <> 3098 THEN
        RAISE EXCEPTION 'Core initializer column count is %, expected 3098', public_columns;
    END IF;

    SELECT count(*) INTO public_constraints
    FROM pg_catalog.pg_constraint c
    JOIN pg_catalog.pg_class r ON r.oid = c.conrelid
    JOIN pg_catalog.pg_namespace n ON n.oid = r.relnamespace
    WHERE n.nspname = 'public'
      AND r.relname NOT IN ('schema_migrations', 'schema_migrations_cloud');
    IF public_constraints <> 2561 THEN
        RAISE EXCEPTION 'Core initializer constraint count is %, expected 2561', public_constraints;
    END IF;

    SELECT count(*) INTO public_indexes
    FROM pg_catalog.pg_indexes
    WHERE schemaname = 'public'
      AND tablename NOT IN ('schema_migrations', 'schema_migrations_cloud');
    IF public_indexes <> 1012 THEN
        RAISE EXCEPTION 'Core initializer index count is %, expected 1012', public_indexes;
    END IF;

    SELECT count(*) INTO public_triggers
    FROM pg_catalog.pg_trigger t
    JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = 'public'
      AND c.relname NOT IN ('schema_migrations', 'schema_migrations_cloud')
      AND NOT t.tgisinternal;
    IF public_triggers <> 267 THEN
        RAISE EXCEPTION 'Core initializer trigger count is %, expected 267', public_triggers;
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_catalog.pg_trigger t
        JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
        WHERE c.relnamespace = 'public'::regnamespace
          AND t.tgenabled <> 'O'
    ) THEN
        RAISE EXCEPTION 'Core initializer has a disabled or nonstandard trigger';
    END IF;

    SELECT count(*) INTO public_functions
    FROM pg_catalog.pg_proc p
    JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
    WHERE n.nspname = 'public';
    IF public_functions <> 199 THEN
        RAISE EXCEPTION 'Core initializer function count is %, expected 199', public_functions;
    END IF;

    IF EXISTS (
        SELECT FROM unnest(ARRAY[
        'work_next_admin_changes', 'work_next_control', 'work_next_instances', 'work_next_members', 'work_next_metric_events', 'work_next_metric_windows', 'work_next_operations', 'work_next_policies', 'work_next_previews',
        'runtime_artifact_corrections', 'runtime_artifact_parts', 'runtime_artifact_publications', 'runtime_artifact_sources',
        'interaction_receipt_control', 'interaction_receipts',
        'work_desk_changes', 'work_desk_occurrences', 'work_desk_page_sessions', 'work_desk_pages', 'work_desk_preferences', 'work_desk_refs',
        'work_next_notices', 'work_next_reminders', 'work_preference_policy',
        'work_handover_fences',
        'work_check_connections', 'work_check_groups', 'work_check_links', 'work_check_observations', 'work_check_policies', 'work_check_previews', 'work_check_receipts', 'work_check_targets', 'work_connection_grants', 'work_target_contacts',
        'work_dispatch_permits', 'work_regression_budgets', 'work_regression_custody', 'work_regression_manifests', 'work_regression_runs',
        'work_delivery_attestations', 'work_proof_dependencies', 'work_proof_guards', 'work_proof_losses', 'work_proof_sources', 'work_protected_assemblies', 'work_required_ballots', 'work_required_eligibilities', 'work_required_items', 'work_required_previews',
        'work_share_applications', 'work_share_invitations', 'work_share_previews', 'work_share_recipients', 'work_share_snapshots', 'work_source_declarations', 'work_source_policy', 'work_source_rights',
        'runtime_native_bindings', 'work_fixed_audiences', 'work_session_executions', 'work_session_previews', 'work_session_proposal_scopes', 'work_session_scopes',
        'work_input_claims', 'work_input_ranges', 'work_material_uses', 'work_proposal_chunks', 'work_proposal_files', 'work_proposal_uploads',
        'work_review_anchors', 'work_review_mappings',
        'login_revocations', 'web_login_handoffs', 'web_login_instances',
        'work_delivery_queue', 'work_device_authority', 'work_device_intents', 'work_device_subscriptions',
        'runtime_delegation_approved_slots', 'runtime_delegation_authorizations', 'runtime_delegation_operations', 'runtime_delegation_pilots', 'runtime_delegation_policy', 'runtime_delegation_targets',
        'runtime_delegation_batches', 'runtime_delegation_capacity', 'runtime_delegation_events', 'runtime_delegation_joins', 'runtime_delegation_queue', 'runtime_delegation_slots', 'runtime_delegation_waiters'
        ]::text[]) AS required(name)
        WHERE NOT EXISTS (SELECT FROM pg_catalog.pg_tables WHERE schemaname='public' AND tablename=required.name)
    ) THEN
        RAISE EXCEPTION 'Core initializer is missing a registered collaboration relation';
    END IF;

    IF (SELECT count(*) FROM public.work_next_control WHERE singleton) <> 1
       OR (SELECT array_agg(feature::text ORDER BY feature COLLATE "C") FROM public.work_next_policies)
          IS DISTINCT FROM ARRAY['annotations','desk','fresh_sessions','handover','proposal_files','push','regression','required_checks','snapshots','tracking']
       OR (SELECT count(*) FROM public.interaction_receipt_control c
           JOIN public.work_mode m USING(deployment) WHERE c.singleton AND m.singleton) <> 1
       OR (SELECT count(*) FROM public.work_preference_policy WHERE singleton) <> 1
       OR (SELECT count(*) FROM public.work_source_policy WHERE singleton) <> 1 THEN
        RAISE EXCEPTION 'Core initializer collaboration seed contract is incomplete';
    END IF;

    IF (SELECT count(*) FROM skills WHERE id IN (
        'content/translation', 'content/summarization', 'content/copywriting',
        'content/proofreading', 'content/structured-data', 'dev/code-review',
        'dev/code-generation', 'dev/code-explanation', 'dev/test-generation',
        'dev/devops-ci', 'data/sql-query', 'data/data-cleaning', 'data/analysis',
        'data/visualization', 'data/forecasting', 'media/image-generate',
        'media/image-edit', 'media/audio-transcribe', 'media/audio-generate',
        'media/video-process', 'ops/document-generate', 'ops/email-process',
        'ops/scheduling', 'ops/web-scraping', 'ops/notification', 'ai/rag',
        'ai/agent-orchestration', 'ai/finetune', 'ai/prompt-engineering',
        'ai/safety-eval'
    )) <> 30 THEN
        RAISE EXCEPTION 'Core initializer built-in skills are incomplete';
    END IF;

    IF (SELECT count(*) FROM skill_test_cases WHERE skill_id IN (
        'content/translation', 'content/summarization', 'dev/code-review',
        'data/sql-query', 'ops/email-process'
    )) < 15 THEN
        RAISE EXCEPTION 'Core initializer benchmark cases are incomplete';
    END IF;

    IF (SELECT count(*) FROM core_instance_identity WHERE singleton) <> 1
       OR (SELECT count(*) FROM runtime_cluster_control WHERE singleton_id = 1) <> 1 THEN
        RAISE EXCEPTION 'Core singleton initialization is incomplete';
    END IF;

    IF (SELECT count(*) FROM runtime_schema_contracts) <> 15
       OR (SELECT count(*) FROM runtime_schema_contracts WHERE is_current) <> 1
       OR NOT EXISTS (
            SELECT 1 FROM runtime_schema_contracts
            WHERE schema_version = 112
              AND migration_name = '112_interaction_requests'
              AND runtime_contract_id = 'openlinker.runtime.v2'
              AND runtime_contract_digest = '4be9b2fe09eeedf0e37119075134064be88f93b301c502cdfa21a6cb978c6481'
              AND is_current
       ) THEN
        RAISE EXCEPTION 'Core Runtime schema contract initialization is inconsistent';
    END IF;

    IF (SELECT count(*) FROM public.runtime_schema_contracts
        WHERE (schema_version, migration_name) IN (
            (95, '095_runtime_node_upgrade'),
            (99, '099_runtime_node_upgrade_features'),
            (100, '100_runtime_mtls_transition'),
            (110, '110_agent_collaboration')
        ) AND NOT is_current AND runtime_contract_id = 'openlinker.runtime.v2'
          AND runtime_contract_digest = '4be9b2fe09eeedf0e37119075134064be88f93b301c502cdfa21a6cb978c6481'
    ) <> 4 THEN
        RAISE EXCEPTION 'Core historical Runtime contracts are inconsistent';
    END IF;

    IF (SELECT count(*) FROM runtime_wire_contracts) <> 5
       OR NOT EXISTS (
            SELECT 1 FROM runtime_wire_contracts
            WHERE runtime_contract_id = 'openlinker.runtime.v2'
              AND runtime_contract_digest = '4be9b2fe09eeedf0e37119075134064be88f93b301c502cdfa21a6cb978c6481'
              AND support_tier = 'current'
       )
       OR NOT EXISTS (
            SELECT 1 FROM runtime_wire_contracts
            WHERE runtime_contract_id = 'openlinker.runtime.v2'
              AND runtime_contract_digest = '3f84df167bbe211efdc6362ad5ec876aeedf881cbfb9677606982af63c7423e9'
              AND support_tier = 'previous'
       ) THEN
        RAISE EXCEPTION 'Core Runtime wire contract initialization is inconsistent';
    END IF;

    IF to_regclass('public.idx_run_events_metric_cursor') IS NULL
       OR to_regclass('public.idx_runtime_node_certificates_retention') IS NULL
       OR to_regclass('public.idx_runtime_sessions_credential_lifecycle') IS NULL
       OR to_regclass('public.runtime_agent_execution_profiles_browser_idx') IS NULL
       OR to_regclass('public.browser_run_controls_expiry_idx') IS NULL
       OR to_regclass('public.browser_human_control_audits_run_created_idx') IS NULL
       OR to_regclass('public.browser_observable_attempts') IS NULL
       OR to_regclass('public.browser_observation_audits_active_run_idx') IS NULL
       OR to_regclass('public.browser_observation_audits_reconcile_idx') IS NULL THEN
        RAISE EXCEPTION 'Core initializer is missing a required current index';
    END IF;

    IF NOT EXISTS (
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
    ) THEN
        RAISE EXCEPTION 'idx_task_callback_subscriptions_owner is missing or invalid';
    END IF;

    IF NOT EXISTS (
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
          AND index_relation.relname = 'idx_runtime_signal_outbox_published_retention'
          AND table_namespace.nspname = 'public'
          AND table_relation.relname = 'runtime_signal_outbox'
          AND index_metadata.indisvalid
          AND index_metadata.indisready
    ) THEN
        RAISE EXCEPTION 'idx_runtime_signal_outbox_published_retention is missing or invalid';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_catalog.pg_index index_metadata
        JOIN pg_catalog.pg_class table_relation
          ON table_relation.oid = index_metadata.indrelid
        JOIN pg_catalog.pg_namespace table_namespace
          ON table_namespace.oid = table_relation.relnamespace
        WHERE table_namespace.nspname = 'public'
          AND NOT (index_metadata.indisvalid AND index_metadata.indisready)
    ) THEN
        RAISE EXCEPTION 'Core has an invalid index; drop and rebuild it before continuing';
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'skill_packages'
          AND column_name = 'visibility'
          AND is_nullable = 'NO'
          AND column_default = '''private''::text'
    ) OR (
        SELECT count(*) FROM information_schema.columns
        WHERE table_schema = 'public'
          AND ((table_name = 'skill_packages' AND column_name = 'source_package_id')
            OR (table_name = 'skill_package_versions' AND column_name IN ('published_at', 'source_version_id')))
          AND is_nullable = 'YES'
    ) <> 3 OR NOT EXISTS (
        SELECT 1
        FROM pg_catalog.pg_constraint constraint_row
        JOIN pg_catalog.pg_class relation ON relation.oid = constraint_row.conrelid
        JOIN pg_catalog.pg_namespace namespace ON namespace.oid = relation.relnamespace
        WHERE namespace.nspname = 'public'
          AND relation.relname = 'skill_packages'
          AND constraint_row.conname = 'skill_packages_visibility_valid'
          AND constraint_row.contype = 'c'
    ) OR to_regclass('public.skill_packages_public_listing') IS NULL
       OR to_regclass('public.skill_package_versions_published') IS NULL
       OR to_regclass('public.skill_packages_owner_source') IS NULL THEN
        RAISE EXCEPTION 'Core initializer is missing the skill package publication contract';
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'users'
          AND column_name = 'token_version'
          AND data_type = 'bigint'
          AND is_nullable = 'NO'
          AND column_default = '0'
    ) OR NOT EXISTS (
        SELECT 1
        FROM pg_catalog.pg_constraint constraint_row
        JOIN pg_catalog.pg_class relation ON relation.oid = constraint_row.conrelid
        JOIN pg_catalog.pg_namespace namespace ON namespace.oid = relation.relnamespace
        WHERE namespace.nspname = 'public'
          AND relation.relname = 'users'
          AND constraint_row.conname = 'users_token_version_nonnegative'
          AND constraint_row.contype = 'c'
          AND constraint_row.convalidated
    ) THEN
        RAISE EXCEPTION 'Core initializer is missing the JWT token-version contract';
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'agents'
          AND column_name = 'mcp_transport'
          AND data_type = 'text'
          AND is_nullable = 'NO'
          AND column_default = '''legacy_json''::text'
    ) OR NOT EXISTS (
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'agents'
          AND column_name = 'endpoint_auth_header_name'
          AND data_type = 'text'
          AND is_nullable = 'YES'
          AND column_default IS NULL
    ) OR (
        SELECT count(*)
        FROM pg_catalog.pg_constraint constraint_row
        JOIN pg_catalog.pg_class relation ON relation.oid = constraint_row.conrelid
        JOIN pg_catalog.pg_namespace namespace ON namespace.oid = relation.relnamespace
        WHERE namespace.nspname = 'public'
          AND relation.relname = 'agents'
          AND constraint_row.conname IN ('agents_mcp_transport_valid', 'agents_endpoint_auth_header_name_token')
          AND constraint_row.contype = 'c'
          AND constraint_row.convalidated
    ) <> 2 THEN
        RAISE EXCEPTION 'Core initializer is missing the Agent MCP transport contract';
    END IF;

    IF (
        SELECT count(*) FROM public.workflow_admission
        WHERE singleton AND state = 'open'
    ) <> 1 OR (
        SELECT count(*) FROM public.workflow_admission
    ) <> 1 OR NOT EXISTS (
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'workflow_run_cancellations'
          AND column_name = 'requested_by'
          AND data_type = 'uuid'
          AND is_nullable = 'NO'
    ) OR NOT EXISTS (
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'workflow_run_cancellations'
          AND column_name = 'requested_via'
          AND data_type = 'text'
          AND is_nullable = 'NO'
          AND column_default = '''owner''::text'
    ) OR (
        SELECT count(*)
        FROM pg_catalog.pg_constraint constraint_row
        JOIN pg_catalog.pg_class relation ON relation.oid = constraint_row.conrelid
        JOIN pg_catalog.pg_namespace namespace ON namespace.oid = relation.relnamespace
        WHERE namespace.nspname = 'public'
          AND relation.relname = 'workflow_run_cancellations'
          AND constraint_row.conname IN ('workflow_run_cancellations_requested_via_valid', 'workflow_run_cancellations_requested_by_fkey')
          AND constraint_row.convalidated
    ) <> 2 THEN
        RAISE EXCEPTION 'Core initializer is missing the workflow admission contract';
    END IF;

    IF to_regclass('public.workflow_run_nodes') IS NULL
       OR to_regclass('public.workflow_step_stops') IS NULL
       OR (
        SELECT count(*)
        FROM information_schema.columns
        WHERE table_schema = 'public'
          AND (table_name, column_name) IN (
              ('workflow_runs', 'lease_owner'), ('workflow_runs', 'lease_expires_at'),
              ('workflow_runs', 'lease_epoch'), ('workflow_runs', 'lease_mode'),
              ('workflow_runs', 'recovery_count'),
              ('workflow_run_steps', 'attempt'), ('workflow_run_steps', 'deadline_at'),
              ('workflow_run_steps', 'not_before'), ('workflow_run_steps', 'legacy_unfinished'),
              ('workflow_step_launches', 'attempt'), ('workflow_step_launches', 'legacy_orphan')
          )
       ) <> 11
       OR NOT EXISTS (
        SELECT 1
        FROM pg_catalog.pg_constraint constraint_row
        JOIN pg_catalog.pg_class relation ON relation.oid = constraint_row.conrelid
        JOIN pg_catalog.pg_namespace namespace ON namespace.oid = relation.relnamespace
        WHERE namespace.nspname = 'public'
          AND relation.relname = 'workflow_step_launches'
          AND constraint_row.conname = 'workflow_step_launches_pkey'
          AND pg_catalog.pg_get_constraintdef(constraint_row.oid) = 'PRIMARY KEY (workflow_run_id, workflow_node_id, attempt)'
       ) THEN
        RAISE EXCEPTION 'Core initializer is missing the workflow attempt contract';
    END IF;

    IF to_regclass('public.workflow_versions') IS NULL
       OR to_regclass('public.workflow_version_nodes') IS NULL
       OR NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'workflow_runs'
          AND column_name = 'workflow_version_id' AND is_nullable = 'NO'
       )
       OR (
        SELECT count(*)
        FROM pg_catalog.pg_constraint constraint_row
        WHERE constraint_row.conname IN (
            'workflow_run_steps_workflow_version_node_id_fkey',
            'workflow_step_launches_workflow_version_node_id_fkey',
            'workflow_run_nodes_workflow_version_node_id_fkey',
            'workflow_runs_workflow_version_fkey',
            'workflows_current_version_fkey'
        )
          AND constraint_row.convalidated
       ) <> 5 THEN
        RAISE EXCEPTION 'Core initializer is missing the workflow version contract';
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'workflow_runs'
          AND column_name = 'revision' AND is_nullable = 'NO'
    ) THEN
        RAISE EXCEPTION 'Core initializer is missing the workflow run revision';
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_constraint
        WHERE conname = 'skill_source_complete'
          AND conrelid = 'public.skill_package_versions'::regclass
    ) OR to_regclass('public.agent_catalog_sources') IS NULL THEN
        RAISE EXCEPTION 'Core initializer is missing the registry catalog sources';
    END IF;

    IF to_regclass('public.registry_projection_settings') IS NULL OR to_regclass('public.registry_projection_dirty') IS NULL
       OR NOT EXISTS (SELECT 1 FROM public.registry_projection_settings WHERE mode = 'local') THEN
        RAISE EXCEPTION 'Core initializer is missing the registry projection state';
    END IF;

    IF to_regclass('public.agent_owner_settings') IS NULL OR to_regclass('public.notifications') IS NULL
       OR NOT EXISTS (
        SELECT 1
        FROM pg_catalog.pg_trigger trigger_row
        WHERE trigger_row.tgrelid = 'public.agent_availability_alerts'::regclass
          AND trigger_row.tgname = 'agent_availability_alerts_mirror_notification'
          AND trigger_row.tgenabled = 'O'
          AND NOT trigger_row.tgisinternal
       ) THEN
        RAISE EXCEPTION 'Core initializer is missing the notification mirror of availability alerts';
    END IF;

    IF to_regclass('public.work_accounts') IS NULL
       OR to_regclass('public.work_items') IS NULL
       OR to_regclass('public.work_reviews') IS NULL
       OR to_regclass('public.work_decisions') IS NULL
       OR to_regclass('public.work_operations') IS NULL
       OR to_regclass('public.work_run_origins') IS NULL
       OR to_regclass('public.collaboration_grants') IS NULL
       OR to_regclass('public.run_authorization_basis') IS NULL
       OR to_regclass('public.interaction_requests') IS NULL
       OR to_regclass('public.work_sessions') IS NULL
       OR to_regclass('public.work_flows') IS NULL
       OR to_regclass('public.work_parts') IS NULL
       OR to_regclass('public.work_plans') IS NULL
       OR to_regclass('public.work_metric_publications') IS NULL
       OR to_regclass('public.work_metric_waits') IS NULL
       OR (SELECT count(*) FROM public.work_file_limits WHERE singleton) <> 1
       OR (SELECT count(*) FROM public.work_inbox_state WHERE singleton AND pilot_generation > 0) <> 1
       OR NOT EXISTS (
            SELECT 1 FROM pg_catalog.pg_attribute
            WHERE attrelid='public.work_file_chunks'::regclass
              AND attname='content' AND attstorage='e' AND NOT attisdropped
       )
       OR (SELECT count(*) FROM public.work_mode WHERE singleton) <> 1 THEN
        RAISE EXCEPTION 'Core collaboration data or operating mode is missing';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM (VALUES
            ('users', 'work_sync_user'),
            ('work_mode', 'work_mode_guard'),
            ('work_accounts', 'work_guard_account'),
            ('work_items', 'work_check_item'),
            ('work_decisions', 'work_check_decision'),
            ('runs', 'record_openlinker_run_creation'),
            ('runtime_agent_execution_profiles', 'close_browser_agent_origins'),
            ('run_authorization_basis', 'guard_run_authorization_basis'),
            ('run_attempts', 'enforce_collaboration_claim'),
            ('runs', 'interaction_run_guard'),
            ('run_attempts', 'interaction_attempt_guard'),
            ('run_mcp_tool_calls', 'interaction_mcp_guard'),
            ('work_sessions', 'work_session_reserve'),
            ('run_interaction_policies', 'work_session_interaction_guard'),
            ('work_accounts', 'work_session_account_end'),
            ('a2a_context_mappings', 'work_session_root_guard'),
            ('work_launches', 'work_guard_launch'),
            ('work_invalidations', 'work_flow_account_end'),
            ('run_deliveries', 'work_private_delivery'),
            ('webhook_deliveries', 'work_private_webhook'),
            ('run_effect_outbox', 'work_private_effect'),
            ('part_links', 'part_check_link'),
            ('work_file_chunks', 'work_guard_file_chunk'),
            ('users', 'work_plan_retire_account'),
            ('work_mode', 'work_metric_pilot_list'),
            ('work_accounts', 'work_metric_pilot_exception'),
            ('work_items', 'work_metric_clear')
        ) AS guard(table_name, trigger_name)
        WHERE NOT EXISTS (
            SELECT 1
            FROM pg_catalog.pg_trigger t
            WHERE t.tgrelid = to_regclass('public.' || guard.table_name)
              AND t.tgname = guard.trigger_name AND t.tgenabled = 'O' AND NOT t.tgisinternal
        )
    ) THEN
        RAISE EXCEPTION 'Core collaboration guard is missing or disabled';
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'runtime_node_bindings'
          AND column_name = 'binding_mode'
          AND is_nullable = 'NO'
          AND column_default = '''mtls''::text'
    ) THEN
        RAISE EXCEPTION 'Core initializer is missing Runtime token-only binding state';
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'agents'
          AND column_name = 'browser_execution_profile'
          AND is_nullable = 'NO'
          AND column_default = 'false'
    ) OR NOT EXISTS (
        SELECT 1
        FROM pg_catalog.pg_constraint constraint_row
        JOIN pg_catalog.pg_class relation ON relation.oid = constraint_row.conrelid
        JOIN pg_catalog.pg_namespace namespace ON namespace.oid = relation.relnamespace
        WHERE namespace.nspname = 'public'
          AND relation.relname = 'agents'
          AND constraint_row.conname = 'agents_browser_execution_profile_private'
          AND constraint_row.contype = 'c'
    ) OR NOT EXISTS (
        SELECT 1
        FROM pg_catalog.pg_constraint constraint_row
        JOIN pg_catalog.pg_class relation ON relation.oid = constraint_row.conrelid
        JOIN pg_catalog.pg_namespace namespace ON namespace.oid = relation.relnamespace
        WHERE namespace.nspname = 'public'
          AND relation.relname = 'agents'
          AND constraint_row.conname = 'agents_browser_execution_profile_runtime'
          AND constraint_row.contype = 'c'
          AND constraint_row.convalidated
    ) THEN
        RAISE EXCEPTION 'Core initializer is missing a durable Browser Agent boundary invariant';
    END IF;

    IF (
        SELECT count(*)
        FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'runtime_agent_execution_profiles'
          AND column_name IN (
              'interaction_policy',
              'browser_mutation_origins',
              'interaction_policy_generation',
              'interaction_policy_changed_at',
              'interaction_policy_changed_by_user_id'
          )
          AND is_nullable = 'NO'
    ) <> 5 OR (
        SELECT count(*)
        FROM pg_catalog.pg_constraint constraint_row
        JOIN pg_catalog.pg_class relation
          ON relation.oid = constraint_row.conrelid
        JOIN pg_catalog.pg_namespace namespace
          ON namespace.oid = relation.relnamespace
        WHERE namespace.nspname = 'public'
          AND relation.relname = 'runtime_agent_execution_profiles'
          AND constraint_row.conname IN (
              'runtime_agent_execution_profiles_interaction_policy_valid',
              'runtime_agent_profiles_policy_generation_positive',
              'runtime_agent_execution_profiles_mutation_origins_consistent',
              'runtime_agent_execution_profiles_policy_changed_by_user_id_fkey'
          )
          AND constraint_row.convalidated
    ) <> 4 THEN
        RAISE EXCEPTION 'Core initializer is missing the Browser interaction-policy contract';
    END IF;

    IF (
        SELECT count(*)
        FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'runtime_agent_browser_policy_intents'
          AND column_name IN (
              'agent_id',
              'interaction_policy',
              'browser_mutation_origins',
              'configured_at',
              'configured_by_user_id'
          )
          AND is_nullable = 'NO'
    ) <> 5 OR (
        SELECT count(*)
        FROM pg_catalog.pg_constraint constraint_row
        JOIN pg_catalog.pg_class relation
          ON relation.oid = constraint_row.conrelid
        JOIN pg_catalog.pg_namespace namespace
          ON namespace.oid = relation.relnamespace
        WHERE namespace.nspname = 'public'
          AND relation.relname = 'runtime_agent_browser_policy_intents'
          AND constraint_row.conname IN (
              'runtime_agent_browser_policy_intents_pkey',
              'runtime_agent_browser_policy_intents_agent_id_fkey',
              'runtime_agent_browser_policy_intents_configured_by_user_id_fkey',
              'runtime_agent_browser_policy_intents_policy_valid',
              'runtime_agent_browser_policy_intents_origins_consistent'
          )
          AND constraint_row.convalidated
    ) <> 5 THEN
        RAISE EXCEPTION 'Core initializer is missing the initial Browser policy-intent contract';
    END IF;
END
$$;
