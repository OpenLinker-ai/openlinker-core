BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '90s';
SET LOCAL search_path = pg_catalog, public;

CREATE TABLE public.work_flows (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    item_id uuid NOT NULL REFERENCES public.work_items(id),
    executor_term uuid NOT NULL,
    session_id uuid NOT NULL,
    incarnation bigint NOT NULL CHECK (incarnation > 0),
    delivery_version bigint NOT NULL CHECK (delivery_version > 0),
    version bigint NOT NULL DEFAULT 1 CHECK (version > 0),
    plan_revision bigint NOT NULL DEFAULT 1 CHECK (plan_revision > 0),
    status text NOT NULL CHECK (status IN ('planning','waiting_decision','ready_for_executor','launching','running','needs_replan','reconciling','stopping','completed','stopped','failed_final')),
    paused boolean NOT NULL DEFAULT false,
    canceled_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    next_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (item_id,executor_term) REFERENCES public.work_terms(item_id,id),
    UNIQUE (id,item_id),
    CHECK (NOT paused OR status NOT IN ('stopping','stopped','completed','failed_final')),
    CHECK (canceled_at IS NULL OR status IN ('stopping','reconciling','stopped'))
);
CREATE UNIQUE INDEX work_flows_one_active ON public.work_flows(item_id)
    WHERE status NOT IN ('completed','stopped','failed_final');
CREATE INDEX work_flows_history ON public.work_flows(item_id,created_at DESC,id);
CREATE INDEX work_flows_session ON public.work_flows(session_id,id)
    WHERE status NOT IN ('completed','stopped','failed_final');
CREATE INDEX work_flows_due ON public.work_flows(next_at,id)
    WHERE status NOT IN ('completed','stopped','failed_final');

CREATE TABLE public.work_stages (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    flow_id uuid NOT NULL REFERENCES public.work_flows(id) ON DELETE CASCADE,
    ordinal bigint NOT NULL CHECK (ordinal BETWEEN 1 AND 10),
    generation bigint NOT NULL CHECK (generation > 0),
    is_current boolean NOT NULL DEFAULT true,
    workflow_id uuid NOT NULL,
    definition_id uuid NOT NULL,
    version bigint NOT NULL CHECK (version BETWEEN 1 AND 2147483647),
    expected_current_version bigint NOT NULL CHECK (expected_current_version=version),
    input jsonb NOT NULL CHECK (jsonb_typeof(input)='object'),
    input_ref text NOT NULL CHECK (input_ref<>''),
    max_attempts bigint NOT NULL CHECK (max_attempts BETWEEN 1 AND 10),
    policy text NOT NULL CHECK (policy<>''),
    dependencies jsonb NOT NULL DEFAULT '[]' CHECK (jsonb_typeof(dependencies)='array'),
    status text NOT NULL DEFAULT 'planning' CHECK (status IN ('planning','waiting_decision','ready_for_executor','running','success','failed','stopping','stopped','unknown','superseded')),
    run_id uuid UNIQUE,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (flow_id,ordinal,generation),
    UNIQUE (flow_id,id,ordinal,generation),
    UNIQUE (flow_id,id)
);
CREATE UNIQUE INDEX work_stages_current ON public.work_stages(flow_id,ordinal) WHERE is_current;

CREATE TABLE public.work_gates (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    stage_id uuid NOT NULL REFERENCES public.work_stages(id) ON DELETE CASCADE,
    round bigint NOT NULL CHECK (round > 0),
    version bigint NOT NULL DEFAULT 1 CHECK (version > 0),
    plan_revision bigint NOT NULL CHECK (plan_revision > 0),
    upstream_generation bigint,
    answer_term uuid,
    member_id uuid,
    actual_audience jsonb NOT NULL CHECK (jsonb_typeof(actual_audience)='object'),
    question text,
    evidence text,
    options jsonb NOT NULL CHECK (jsonb_typeof(options)='array' AND jsonb_array_length(options) BETWEEN 1 AND 10),
    binding text NOT NULL CHECK (binding<>''),
    choice text,
    note text,
    created_at timestamptz NOT NULL,
    material_until timestamptz,
    answer_by timestamptz,
    answered_at timestamptz,
    confirm_by timestamptz,
    consumed_at timestamptz,
    status text NOT NULL CHECK (status IN ('pending','answered','consumed','supplement','rejected','closed','expired')),
    UNIQUE (stage_id,round),
    UNIQUE (stage_id,id),
    CHECK ((answer_term IS NULL AND member_id IS NULL AND question IS NULL AND evidence IS NULL AND answer_by IS NULL AND upstream_generation IS NULL)
        OR (answer_term IS NOT NULL AND member_id IS NOT NULL AND question IS NOT NULL AND evidence IS NOT NULL AND answer_by IS NOT NULL AND upstream_generation IS NOT NULL AND upstream_generation>0)),
    CHECK (answer_by IS NULL OR (created_at<answer_by AND answer_by<=created_at+interval '48 hours')),
    CHECK (answered_at IS NULL OR (created_at<=answered_at AND (answer_by IS NULL OR answered_at<answer_by))),
    CHECK (confirm_by IS NULL OR (answered_at IS NOT NULL AND answered_at<confirm_by AND confirm_by<=answered_at+interval '24 hours')),
    CHECK (material_until IS NULL OR ((answer_by IS NULL OR answer_by<=material_until) AND (confirm_by IS NULL OR confirm_by<=material_until))),
    CHECK (status<>'pending' OR (answer_term IS NOT NULL AND answered_at IS NULL AND choice IS NULL AND note IS NULL AND confirm_by IS NULL)),
    CHECK (status NOT IN ('answered','consumed') OR (choice IS NOT NULL AND confirm_by IS NOT NULL)),
    CHECK ((status='consumed')=(consumed_at IS NOT NULL)),
    CHECK (consumed_at IS NULL OR (consumed_at>=answered_at AND consumed_at<confirm_by))
);
CREATE UNIQUE INDEX work_gates_current ON public.work_gates(stage_id) WHERE status IN ('pending','answered','consumed');
CREATE INDEX work_gates_answer ON public.work_gates(answer_term,answer_by) WHERE status='pending';
CREATE INDEX work_gates_membership ON public.work_gates(member_id) WHERE member_id IS NOT NULL;

CREATE TABLE public.work_launches (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    deployment uuid NOT NULL,
    flow_id uuid NOT NULL,
    ordinal bigint NOT NULL,
    generation bigint NOT NULL,
    stage_id uuid NOT NULL UNIQUE,
    gate_id uuid UNIQUE,
    engine_id uuid NOT NULL UNIQUE DEFAULT gen_random_uuid(),
    state text NOT NULL DEFAULT 'reserved' CHECK (state IN ('reserved','bound','sealed','unknown')),
    input_ref text,
    run_id uuid UNIQUE,
    observed_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (deployment,flow_id,ordinal,generation),
    FOREIGN KEY (flow_id,stage_id,ordinal,generation) REFERENCES public.work_stages(flow_id,id,ordinal,generation) ON DELETE CASCADE,
    FOREIGN KEY (stage_id,gate_id) REFERENCES public.work_gates(stage_id,id) DEFERRABLE INITIALLY DEFERRED,
    CHECK ((state='bound')=(run_id IS NOT NULL)),
    CHECK (run_id IS NULL OR run_id=engine_id),
    CHECK (state<>'bound' OR (gate_id IS NOT NULL AND input_ref IS NOT NULL AND observed_at IS NOT NULL))
);

CREATE TABLE public.work_stops (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    launch_id uuid NOT NULL REFERENCES public.work_launches(id) ON DELETE CASCADE,
    child_run_id uuid,
    status text NOT NULL CHECK (status IN ('requested','sent','stopping','unknown','stopped','natural','absent')),
    responsible text NOT NULL DEFAULT 'core_ops' CHECK (responsible='core_ops'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    observed_at timestamptz,
    next_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    attempts bigint NOT NULL DEFAULT 0 CHECK (attempts>=0),
    escalated_at timestamptz,
    UNIQUE NULLS NOT DISTINCT (launch_id,child_run_id)
);
CREATE INDEX work_stops_due ON public.work_stops(next_at,id) WHERE status NOT IN ('natural','absent','stopped');

CREATE TABLE public.work_flow_interrupts (
    flow_id uuid PRIMARY KEY,
    effective_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE public.workflow_private_runs (
    run_id uuid PRIMARY KEY REFERENCES public.workflow_runs(id) ON DELETE CASCADE,
    allowed boolean NOT NULL DEFAULT true,
    targets jsonb NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(targets)='object')
);
CREATE TABLE public.workflow_private_children (
    run_id uuid PRIMARY KEY REFERENCES public.runs(id) ON DELETE CASCADE,
    workflow_run_id uuid NOT NULL
);
CREATE INDEX workflow_private_children_parent ON public.workflow_private_children(workflow_run_id);
CREATE INDEX workflow_private_children_root ON public.workflow_private_children(('ctx-'||run_id::text));
CREATE TABLE public.work_flow_incidents (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    engine_id uuid UNIQUE,
    responsible text NOT NULL DEFAULT 'core_ops' CHECK (responsible='core_ops'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    opened_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    observed_at timestamptz,
    next_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    attempts bigint NOT NULL DEFAULT 0 CHECK (attempts>=0),
    escalated_at timestamptz,
    closed_at timestamptz,
    receipt uuid,
    CHECK ((engine_id IS NULL)=(closed_at IS NOT NULL))
);
CREATE INDEX work_flow_incidents_due ON public.work_flow_incidents(next_at,id) WHERE closed_at IS NULL;
CREATE TABLE public.workflow_stage_incidents (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    engine_id uuid NOT NULL UNIQUE,
    responsible text NOT NULL DEFAULT 'engine_ops' CHECK (responsible='engine_ops'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    observed_at timestamptz,
    next_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    closed_at timestamptz
);
CREATE INDEX workflow_stage_incidents_due ON public.workflow_stage_incidents(next_at,id);

CREATE FUNCTION public.work_guard_stage() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF (NEW.id,NEW.flow_id,NEW.ordinal,NEW.generation,NEW.workflow_id,NEW.definition_id,NEW.version,NEW.expected_current_version,NEW.input,NEW.input_ref,NEW.max_attempts,NEW.policy,NEW.dependencies,NEW.created_at)
        IS DISTINCT FROM (OLD.id,OLD.flow_id,OLD.ordinal,OLD.generation,OLD.workflow_id,OLD.definition_id,OLD.version,OLD.expected_current_version,OLD.input,OLD.input_ref,OLD.max_attempts,OLD.policy,OLD.dependencies,OLD.created_at)
        OR (NOT OLD.is_current AND NEW.is_current)
        OR (OLD.run_id IS NOT NULL AND NEW.run_id IS DISTINCT FROM OLD.run_id)
        OR (NEW.run_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM public.work_launches WHERE stage_id=NEW.id AND run_id=NEW.run_id AND state='bound'))
    THEN RAISE EXCEPTION 'immutable work stage' USING ERRCODE='23514'; END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_guard_stage BEFORE UPDATE ON public.work_stages FOR EACH ROW EXECUTE FUNCTION public.work_guard_stage();

CREATE FUNCTION public.work_guard_gate() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF OLD.status NOT IN ('pending','answered') OR NEW.version<>OLD.version+1
       OR (NEW.id,NEW.stage_id,NEW.round,NEW.plan_revision,NEW.upstream_generation,NEW.answer_term,NEW.member_id,NEW.actual_audience,NEW.question,NEW.evidence,NEW.options,NEW.binding,NEW.created_at,NEW.material_until,NEW.answer_by)
          IS DISTINCT FROM (OLD.id,OLD.stage_id,OLD.round,OLD.plan_revision,OLD.upstream_generation,OLD.answer_term,OLD.member_id,OLD.actual_audience,OLD.question,OLD.evidence,OLD.options,OLD.binding,OLD.created_at,OLD.material_until,OLD.answer_by)
       OR (OLD.status='pending' AND NEW.status NOT IN ('answered','supplement','rejected','closed','expired'))
       OR (OLD.status='answered' AND (NEW.status NOT IN ('consumed','closed','expired')
           OR (NEW.answered_at,NEW.confirm_by,NEW.choice,NEW.note) IS DISTINCT FROM (OLD.answered_at,OLD.confirm_by,OLD.choice,OLD.note)))
       OR (NEW.status='answered' AND NOT EXISTS (SELECT FROM jsonb_array_elements(NEW.options) o WHERE o->>'label'=NEW.choice))
    THEN RAISE EXCEPTION 'invalid work gate transition' USING ERRCODE='23514'; END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_guard_gate BEFORE UPDATE ON public.work_gates FOR EACH ROW EXECUTE FUNCTION public.work_guard_gate();

CREATE FUNCTION public.work_target_policy(a public.agents) RETURNS text
LANGUAGE sql STABLE SET search_path=pg_catalog,public AS $$
    SELECT encode(sha256(convert_to(jsonb_build_array(a.creator_id,a.visibility,a.connection_mode,a.endpoint_url,
        a.endpoint_auth_header_name,a.endpoint_auth_header,a.price_per_call_cents,a.mcp_transport,a.mcp_tool_name,
        a.browser_execution_profile,a.webhook_url,a.lifecycle_status,
        (SELECT jsonb_build_array(c.id,c.version,c.input_schema,c.output_schema)
         FROM public.agent_capabilities c WHERE c.agent_id=a.id),
        (SELECT jsonb_build_array(p.execution_profile,p.interaction_policy_generation)
         FROM public.runtime_agent_execution_profiles p WHERE p.agent_id=a.id))::text,'UTF8')),'hex')
    WHERE a.lifecycle_status='active' AND NOT a.browser_execution_profile AND COALESCE(a.webhook_url,'')=''
      AND NOT EXISTS (SELECT FROM public.runtime_agent_execution_profiles p WHERE p.agent_id=a.id AND p.execution_profile='browser')
$$;

CREATE FUNCTION public.work_guard_launch() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.state<>'reserved' OR NEW.gate_id IS NOT NULL OR NEW.input_ref IS NOT NULL THEN
            RAISE EXCEPTION 'initial work launch must be reserved' USING ERRCODE='23514';
        END IF;
        RETURN NEW;
    END IF;
    IF OLD.state IN ('bound','sealed')
       OR (NEW.id,NEW.deployment,NEW.flow_id,NEW.stage_id,NEW.ordinal,NEW.generation,NEW.engine_id,NEW.created_at)
          IS DISTINCT FROM (OLD.id,OLD.deployment,OLD.flow_id,OLD.stage_id,OLD.ordinal,OLD.generation,OLD.engine_id,OLD.created_at)
       OR (OLD.gate_id IS NOT NULL AND NEW.gate_id IS DISTINCT FROM OLD.gate_id)
       OR (OLD.input_ref IS NOT NULL AND NEW.input_ref IS DISTINCT FROM OLD.input_ref)
       OR (OLD.state='unknown' AND NEW.state NOT IN ('bound','sealed'))
    THEN RAISE EXCEPTION 'immutable work launch' USING ERRCODE='23514'; END IF;
    IF NEW.state='bound' THEN
        IF NOT EXISTS (
            SELECT 1 FROM public.work_stages s
            JOIN public.work_flows f ON f.id=s.flow_id
            JOIN public.work_terms t ON t.id=f.executor_term
            JOIN public.work_gates g ON g.stage_id=s.id AND g.id=NEW.gate_id AND g.status='consumed'
            JOIN public.workflow_runs r ON r.id=NEW.run_id AND r.id=NEW.engine_id AND r.user_id=t.user_id AND r.workflow_id=s.workflow_id
                AND r.workflow_version_id=s.definition_id AND r.max_attempts=s.max_attempts
            JOIN public.workflow_versions v ON v.id=r.workflow_version_id AND v.version=s.version
            WHERE s.id=NEW.stage_id AND s.is_current AND f.plan_revision=g.plan_revision
              AND EXISTS (SELECT FROM jsonb_array_elements(g.options) o WHERE o->>'label'=g.choice AND o->'input'=r.input)
              AND ((r.created_at=transaction_timestamp() AND r.status='pending' AND OLD.state='reserved')
                OR (OLD.state='unknown' AND EXISTS(SELECT FROM public.workflow_private_runs WHERE run_id=NEW.engine_id)))
        ) THEN RAISE EXCEPTION 'unverified work run' USING ERRCODE='23514'; END IF;
        INSERT INTO public.workflow_private_runs(run_id,targets)
        SELECT NEW.run_id,COALESCE(jsonb_object_agg(a.id,public.work_target_policy(a)),'{}')
        FROM public.workflow_runs r JOIN public.workflow_version_nodes n ON n.workflow_version_id=r.workflow_version_id
        JOIN public.agents a ON n.agent_id=a.id WHERE r.id=NEW.run_id
        ON CONFLICT DO NOTHING;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_guard_launch BEFORE INSERT OR UPDATE ON public.work_launches FOR EACH ROW EXECUTE FUNCTION public.work_guard_launch();

CREATE FUNCTION public.work_flow_account_end() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    INSERT INTO public.work_flow_interrupts(flow_id,effective_at)
    SELECT DISTINCT f.id,NEW.effective_at FROM public.work_terms t
    JOIN public.work_flows f ON f.item_id=t.item_id
    WHERE t.user_id=NEW.user_id AND t.epoch=NEW.epoch AND t.ended_at IS NULL
      AND f.status NOT IN ('completed','stopped','failed_final')
      AND (t.slot='O' OR t.id=f.executor_term OR EXISTS (
          SELECT 1 FROM public.work_gates g JOIN public.work_stages s ON s.id=g.stage_id
          WHERE s.flow_id=f.id AND s.is_current AND g.answer_term=t.id AND g.status IN ('pending','answered','consumed')))
    ON CONFLICT DO NOTHING;
    RETURN NULL;
END;
$$;
CREATE TRIGGER work_flow_account_end AFTER INSERT ON public.work_invalidations
FOR EACH ROW EXECUTE FUNCTION public.work_flow_account_end();

CREATE FUNCTION public.work_flow_mode_end() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF NEW.mode<>'on' OR NOT NEW.verified OR NOT NEW.ready OR NEW.incarnation<>OLD.incarnation
       OR NEW.extensions->>'flows' IS DISTINCT FROM 'on' OR NEW.extensions->>'sessions' IS DISTINCT FROM 'on' THEN
        INSERT INTO public.work_flow_interrupts(flow_id)
        SELECT id FROM public.work_flows WHERE status NOT IN ('completed','stopped','failed_final')
        ON CONFLICT DO NOTHING;
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER work_flow_mode_end AFTER UPDATE ON public.work_mode FOR EACH ROW EXECUTE FUNCTION public.work_flow_mode_end();

CREATE FUNCTION public.work_guard_flow_delivery() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM public.work_flows WHERE item_id=NEW.item_id AND status NOT IN ('completed','stopped','failed_final')) THEN
        RAISE EXCEPTION 'work flow not settled' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_guard_flow_delivery BEFORE INSERT ON public.work_deliveries FOR EACH ROW EXECUTE FUNCTION public.work_guard_flow_delivery();

CREATE FUNCTION public.work_private_revoke() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    affected uuid;
BEGIN
    IF TG_TABLE_NAME='work_flows' THEN affected:=NEW.id; ELSE affected:=NEW.flow_id; END IF;
    UPDATE public.workflow_private_runs SET allowed=false,targets='{}'
    WHERE allowed AND run_id IN (SELECT engine_id FROM public.work_launches WHERE flow_id=affected);
    RETURN NULL;
END;
$$;
CREATE TRIGGER work_private_interrupt AFTER INSERT ON public.work_flow_interrupts FOR EACH ROW EXECUTE FUNCTION public.work_private_revoke();
CREATE TRIGGER work_private_close AFTER UPDATE OF status,canceled_at ON public.work_flows FOR EACH ROW
WHEN (NEW.canceled_at IS NOT NULL OR NEW.status IN ('stopping','stopped','completed','failed_final'))
EXECUTE FUNCTION public.work_private_revoke();

CREATE FUNCTION public.work_private_start() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    parent uuid;
    child uuid;
    actor uuid;
    target uuid;
BEGIN
    child:=NEW.run_id;
    IF TG_TABLE_NAME='workflow_step_launches' THEN
        parent:=NEW.workflow_run_id;
        IF NOT EXISTS (SELECT FROM public.workflow_private_runs WHERE run_id=parent) THEN RETURN NEW; END IF;
    ELSE
        SELECT workflow_run_id INTO parent FROM public.workflow_private_children WHERE run_id=child;
        IF NOT FOUND THEN RETURN NEW; END IF;
    END IF;
    SELECT r.user_id,r.agent_id INTO actor,target FROM public.runs r WHERE r.id=child;
    IF actor IS NULL OR NOT EXISTS (
        SELECT FROM public.workflow_private_runs p
        JOIN public.workflow_runs w ON w.id=p.run_id AND w.user_id=actor AND w.status='running'
        JOIN public.agents a ON a.id=target AND a.creator_id=actor AND a.lifecycle_status='active'
             AND NOT a.browser_execution_profile AND coalesce(a.webhook_url,'')=''
        WHERE p.run_id=parent AND p.allowed AND p.targets->>target::text=public.work_target_policy(a)
        FOR SHARE OF p,a NOWAIT
    ) OR NOT EXISTS (
        SELECT FROM public.work_launches l JOIN public.work_flows f ON f.id=l.flow_id
        JOIN public.work_stages s ON s.id=l.stage_id AND s.is_current AND s.status='running'
        JOIN public.work_mode m ON m.singleton AND m.ready AND m.verified AND m.mode='on'
            AND m.extensions->>'flows'='on' AND m.extensions->>'sessions'='on' AND m.incarnation=f.incarnation
        WHERE l.run_id=parent AND l.state='bound' AND f.canceled_at IS NULL
          AND NOT EXISTS(SELECT FROM public.work_flow_interrupts b WHERE b.flow_id=f.id)
    ) OR EXISTS (SELECT FROM public.run_authorization_basis WHERE run_id=child AND grant_id IS NOT NULL) THEN
        RAISE EXCEPTION 'private workflow start revoked' USING ERRCODE='23514';
    END IF;
    IF TG_TABLE_NAME='workflow_step_launches' THEN
        IF NOT EXISTS (SELECT FROM public.workflow_version_nodes n JOIN public.workflow_runs w ON w.workflow_version_id=n.workflow_version_id
                       WHERE n.id=NEW.workflow_node_id AND w.id=parent AND n.agent_id=target) THEN
            RAISE EXCEPTION 'private workflow node changed' USING ERRCODE='23514';
        END IF;
        INSERT INTO public.workflow_private_children(run_id,workflow_run_id) VALUES(child,parent);
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_private_child BEFORE UPDATE OF run_id ON public.workflow_step_launches
FOR EACH ROW WHEN (OLD.run_id IS NULL AND NEW.run_id IS NOT NULL) EXECUTE FUNCTION public.work_private_start();
CREATE TRIGGER work_private_attempt BEFORE INSERT ON public.run_attempts FOR EACH ROW EXECUTE FUNCTION public.work_private_start();
CREATE TRIGGER work_private_accept BEFORE UPDATE OF accepted_at ON public.run_attempts
FOR EACH ROW WHEN (OLD.accepted_at IS NULL AND NEW.accepted_at IS NOT NULL) EXECUTE FUNCTION public.work_private_start();

CREATE FUNCTION public.work_private_route() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    origin uuid;
BEGIN
    IF TG_TABLE_NAME='runs' THEN
        origin:=NEW.replay_of_run_id;
    ELSIF TG_TABLE_NAME IN ('task_callback_subscriptions','run_deliveries','webhook_deliveries','run_effect_outbox') THEN
        origin:=NEW.run_id;
    ELSE
        origin:=NEW.parent_run_id;
    END IF;
    IF origin IS NOT NULL AND EXISTS(SELECT FROM public.workflow_private_children WHERE run_id=origin) THEN
        RAISE EXCEPTION 'private workflow route forbidden' USING ERRCODE='23514';
    END IF;
    IF TG_TABLE_NAME='a2a_context_mappings' THEN
        IF EXISTS(SELECT FROM public.workflow_private_children WHERE run_id=NEW.run_id) THEN
            IF NEW.root_context_id IS DISTINCT FROM 'ctx-'||NEW.run_id::text OR NEW.protocol_context_id IS DISTINCT FROM NEW.root_context_id
               OR NEW.protocol_task_id IS DISTINCT FROM NEW.run_id::text OR NEW.target_agent_id IS DISTINCT FROM NEW.agent_id
               OR NEW.parent_run_id IS NOT NULL OR NEW.parent_context_id<>'' OR NEW.parent_task_id<>''
               OR NEW.caller_agent_id IS NOT NULL OR cardinality(NEW.reference_task_ids)<>0
               OR NOT EXISTS(SELECT FROM public.runs r WHERE r.id=NEW.run_id AND r.user_id=NEW.user_id AND r.agent_id=NEW.agent_id)
               OR EXISTS(SELECT FROM public.a2a_context_mappings WHERE user_id=NEW.user_id AND root_context_id=NEW.root_context_id AND run_id<>NEW.run_id)
            THEN RAISE EXCEPTION 'private workflow root required' USING ERRCODE='23514',CONSTRAINT='work_session_root_guard'; END IF;
        ELSIF EXISTS(
            SELECT FROM public.workflow_private_children k JOIN public.runs child ON child.id=k.run_id
            WHERE child.user_id=NEW.user_id AND 'ctx-'||k.run_id::text IN (NEW.root_context_id,NEW.protocol_context_id,
                (SELECT r.request_metadata#>>'{conversation,session_key}' FROM public.runs r WHERE r.id=NEW.run_id))
        ) THEN
            RAISE EXCEPTION 'private workflow root unavailable' USING ERRCODE='23514',CONSTRAINT='work_session_root_guard';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_private_delegation BEFORE INSERT OR UPDATE ON public.run_delegations FOR EACH ROW EXECUTE FUNCTION public.work_private_route();
CREATE TRIGGER work_private_mcp BEFORE INSERT OR UPDATE ON public.run_mcp_tool_calls FOR EACH ROW EXECUTE FUNCTION public.work_private_route();
CREATE TRIGGER work_private_callback BEFORE INSERT ON public.task_callback_subscriptions FOR EACH ROW EXECUTE FUNCTION public.work_private_route();
CREATE TRIGGER work_private_delivery BEFORE INSERT OR UPDATE OF run_id ON public.run_deliveries FOR EACH ROW EXECUTE FUNCTION public.work_private_route();
CREATE TRIGGER work_private_webhook BEFORE INSERT OR UPDATE OF run_id ON public.webhook_deliveries FOR EACH ROW EXECUTE FUNCTION public.work_private_route();
CREATE TRIGGER work_private_effect BEFORE INSERT OR UPDATE OF run_id ON public.run_effect_outbox FOR EACH ROW EXECUTE FUNCTION public.work_private_route();
CREATE TRIGGER work_private_replay BEFORE INSERT OR UPDATE OF replay_of_run_id ON public.runs
FOR EACH ROW WHEN (NEW.replay_of_run_id IS NOT NULL) EXECUTE FUNCTION public.work_private_route();
CREATE TRIGGER work_private_root BEFORE INSERT OR UPDATE ON public.a2a_context_mappings FOR EACH ROW EXECUTE FUNCTION public.work_private_route();

REVOKE ALL ON FUNCTION public.work_guard_stage(),public.work_guard_gate(),public.work_guard_launch(),public.work_flow_account_end(),
    public.work_flow_mode_end(),public.work_guard_flow_delivery(),public.work_private_revoke(),public.work_private_start(),
    public.work_private_route(),public.work_target_policy(public.agents) FROM PUBLIC;
REVOKE ALL ON TABLE public.work_flow_incidents,public.workflow_stage_incidents,public.workflow_private_runs,public.workflow_private_children FROM PUBLIC;
COMMIT;
