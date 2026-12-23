-- 086_current_schema_init_verify.sql
-- Run after the complete Core migration chain and before Cloud initialization.

DO $$
DECLARE
    public_tables BIGINT;
    public_constraints BIGINT;
    public_indexes BIGINT;
    public_triggers BIGINT;
    public_functions BIGINT;
BEGIN
    SELECT count(*) INTO public_tables
    FROM pg_catalog.pg_tables
    WHERE schemaname = 'public'
      AND tablename NOT IN ('schema_migrations', 'schema_migrations_cloud');
    IF public_tables <> 106 THEN
        RAISE EXCEPTION 'Core initializer table count is %, expected 106', public_tables;
    END IF;

    SELECT count(*) INTO public_constraints
    FROM pg_catalog.pg_constraint c
    JOIN pg_catalog.pg_class r ON r.oid = c.conrelid
    JOIN pg_catalog.pg_namespace n ON n.oid = r.relnamespace
    WHERE n.nspname = 'public'
      AND r.relname NOT IN ('schema_migrations', 'schema_migrations_cloud');
    IF public_constraints <> 829 THEN
        RAISE EXCEPTION 'Core initializer constraint count is %, expected 829', public_constraints;
    END IF;

    SELECT count(*) INTO public_indexes
    FROM pg_catalog.pg_indexes
    WHERE schemaname = 'public'
      AND tablename NOT IN ('schema_migrations', 'schema_migrations_cloud');
    IF public_indexes <> 339 THEN
        RAISE EXCEPTION 'Core initializer index count is %, expected 339', public_indexes;
    END IF;

    SELECT count(*) INTO public_triggers
    FROM pg_catalog.pg_trigger t
    JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = 'public'
      AND c.relname NOT IN ('schema_migrations', 'schema_migrations_cloud')
      AND NOT t.tgisinternal;
    IF public_triggers <> 86 THEN
        RAISE EXCEPTION 'Core initializer trigger count is %, expected 86', public_triggers;
    END IF;

    SELECT count(*) INTO public_functions
    FROM pg_catalog.pg_proc p
    JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
    WHERE n.nspname = 'public';
    IF public_functions <> 80 THEN
        RAISE EXCEPTION 'Core initializer function count is %, expected 80', public_functions;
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

    IF (SELECT count(*) FROM runtime_schema_contracts) <> 13
       OR (SELECT count(*) FROM runtime_schema_contracts WHERE is_current) <> 1
       OR NOT EXISTS (
            SELECT 1 FROM runtime_schema_contracts
            WHERE schema_version = 100
              AND migration_name = '100_runtime_mtls_transition'
              AND runtime_contract_id = 'openlinker.runtime.v2'
              AND runtime_contract_digest = '4be9b2fe09eeedf0e37119075134064be88f93b301c502cdfa21a6cb978c6481'
              AND is_current
       ) THEN
        RAISE EXCEPTION 'Core Runtime schema contract initialization is inconsistent';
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
       )
       OR EXISTS (
        SELECT 1
        FROM public.agent_availability_alerts alert
        WHERE NOT EXISTS (SELECT 1 FROM public.notifications mirrored WHERE mirrored.source_alert_id = alert.id)
       ) THEN
        RAISE EXCEPTION 'Core initializer is missing the notification mirror of availability alerts';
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
