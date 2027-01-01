BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '30s';

CREATE TABLE public.interaction_policies (
    agent_id uuid PRIMARY KEY REFERENCES public.agents(id) ON DELETE CASCADE,
    owner_id uuid NOT NULL REFERENCES public.users(id),
    version bigint NOT NULL CHECK (version > 0),
    enabled boolean NOT NULL,
    rules jsonb NOT NULL CHECK (jsonb_typeof(rules) = 'object' AND rules ?& ARRAY['owner','invited','public']),
    required_features text[] NOT NULL CHECK (NOT enabled OR required_features @> ARRAY['interaction.v1']),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE public.run_interaction_policies (
    run_id uuid PRIMARY KEY REFERENCES public.runs(id),
    agent_id uuid NOT NULL REFERENCES public.agents(id),
    owner_id uuid NOT NULL REFERENCES public.users(id),
    version bigint NOT NULL CHECK (version > 0),
    audience text NOT NULL CHECK (audience IN ('owner','invited','public')),
    can_wait boolean NOT NULL,
    rule jsonb NOT NULL CHECK (jsonb_typeof(rule) = 'object'),
    required_features text[] NOT NULL CHECK (required_features @> ARRAY['interaction.v1']),
    UNIQUE (run_id,version)
);
CREATE INDEX run_interaction_policies_agent_idx ON public.run_interaction_policies(agent_id,version);

CREATE TABLE public.interaction_attempt_policies (
    attempt_id uuid PRIMARY KEY REFERENCES public.run_attempts(id),
    run_id uuid NOT NULL,
    version bigint NOT NULL,
    FOREIGN KEY (run_id,version) REFERENCES public.run_interaction_policies(run_id,version),
    UNIQUE (attempt_id,run_id,version)
);

CREATE TABLE public.interaction_requests (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id uuid NOT NULL,
    attempt_id uuid NOT NULL,
    fencing_token bigint NOT NULL CHECK (fencing_token > 0),
    request_id uuid NOT NULL,
    policy_version bigint NOT NULL,
    node_id uuid NOT NULL REFERENCES public.runtime_nodes(node_id),
    kind text NOT NULL CHECK (kind IN ('question','approval')),
    tool text NOT NULL CHECK (char_length(tool) BETWEEN 1 AND 128),
    environment text NOT NULL CHECK (environment IN ('sandbox','external','owner_credentials')),
    credential_owner uuid REFERENCES public.users(id),
    actor_id uuid NOT NULL REFERENCES public.users(id),
    args_binding text NOT NULL CHECK (args_binding ~ '^[a-f0-9]{64}$'),
    body jsonb NOT NULL CHECK (jsonb_typeof(body) = 'object'),
    deadline timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','answered','expired','canceled','aborted','ineffective','delivered','execution_unknown','started')),
    decision text CHECK (decision IN ('answer','approve','deny')),
    answer text CHECK (octet_length(answer) BETWEEN 1 AND 8192),
    answered_by uuid REFERENCES public.users(id),
    answered_at timestamptz,
    acknowledged_at timestamptz,
    child_run_id uuid UNIQUE REFERENCES public.runs(id),
    closed_reason text,
    FOREIGN KEY (attempt_id,run_id,policy_version) REFERENCES public.interaction_attempt_policies(attempt_id,run_id,version),
    UNIQUE (attempt_id,request_id),
    CHECK ((environment = 'owner_credentials') = (credential_owner IS NOT NULL)),
    CHECK (credential_owner IS NULL OR actor_id = credential_owner),
    CHECK ((kind = 'question' AND environment = 'sandbox' AND tool = 'ask_user') OR kind = 'approval'),
    CHECK ((status IN ('pending','expired','canceled','aborted')) = (decision IS NULL)),
    CHECK ((decision IS NULL) = (answered_by IS NULL) AND (decision IS NULL) = (answered_at IS NULL)),
    CHECK (answered_by IS NULL OR answered_by = actor_id),
    CHECK ((decision IS NOT DISTINCT FROM 'answer') = (answer IS NOT NULL)),
    CHECK (decision IS NULL OR decision = 'deny' OR (kind = 'question') = (decision = 'answer')),
    CHECK ((status IN ('delivered','execution_unknown','started')) = (acknowledged_at IS NOT NULL)),
    CHECK ((status = 'started') = (child_run_id IS NOT NULL)),
    CHECK (status NOT IN ('execution_unknown','started') OR decision = 'approve')
);
CREATE INDEX interaction_requests_actor_idx ON public.interaction_requests(actor_id,deadline,id) WHERE status = 'pending';
CREATE INDEX interaction_requests_run_idx ON public.interaction_requests(run_id,created_at,id);
CREATE INDEX interaction_requests_unsettled_idx ON public.interaction_requests(deadline,id) WHERE status IN ('pending','answered');

CREATE FUNCTION public.interaction_require_policy() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM public.interaction_policies p WHERE p.agent_id = NEW.agent_id AND p.enabled)
       AND NOT EXISTS (
           SELECT 1 FROM public.run_interaction_policies r
           JOIN public.interaction_policies p ON p.agent_id = r.agent_id AND p.version = r.version
           JOIN public.agents a ON a.id = p.agent_id AND a.creator_id = p.owner_id
           WHERE r.run_id = NEW.id AND r.agent_id = NEW.agent_id AND r.owner_id = p.owner_id
             AND NEW.connection_mode_snapshot = 'runtime' AND p.enabled
             AND r.required_features = p.required_features AND r.rule = p.rules->r.audience
             AND (r.audience = 'owner') = (NEW.user_id = r.owner_id)
       ) THEN
        RAISE EXCEPTION 'interaction policy required' USING ERRCODE = '23514';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER interaction_run_guard AFTER INSERT ON public.runs
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.interaction_require_policy();

CREATE FUNCTION public.interaction_require_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM public.run_interaction_policies r WHERE r.run_id = NEW.run_id)
       AND NOT EXISTS (
           SELECT 1 FROM public.interaction_attempt_policies i
           JOIN public.run_interaction_policies r ON r.run_id = i.run_id AND r.version = i.version
           JOIN public.runtime_sessions s ON s.runtime_session_id = NEW.runtime_session_id
           JOIN public.runtime_nodes n ON n.node_id = s.node_id
           WHERE i.attempt_id = NEW.id AND i.run_id = NEW.run_id AND r.agent_id = NEW.agent_id
             AND NEW.executor_type = 'runtime' AND s.agent_id = r.agent_id AND s.node_id = NEW.node_id
             AND s.features @> r.required_features AND n.features @> r.required_features
       ) THEN
        RAISE EXCEPTION 'interaction attempt policy required' USING ERRCODE = '23514';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER interaction_attempt_guard AFTER INSERT ON public.run_attempts
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.interaction_require_attempt();

CREATE FUNCTION public.interaction_immutable_snapshot() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'interaction policy snapshot is immutable' USING ERRCODE = '23514';
END;
$$;
CREATE TRIGGER interaction_run_immutable BEFORE UPDATE OR DELETE ON public.run_interaction_policies
    FOR EACH ROW EXECUTE FUNCTION public.interaction_immutable_snapshot();
CREATE TRIGGER interaction_attempt_immutable BEFORE UPDATE OR DELETE ON public.interaction_attempt_policies
    FOR EACH ROW EXECUTE FUNCTION public.interaction_immutable_snapshot();

CREATE FUNCTION public.interaction_close_run() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE public.interaction_requests
       SET status = CASE WHEN status = 'answered' THEN 'ineffective'
                         WHEN NEW.cancel_requested_at IS NOT NULL THEN 'canceled' ELSE 'aborted' END,
           closed_reason = CASE WHEN NEW.cancel_requested_at IS NOT NULL THEN 'canceled' ELSE 'attempt_ended' END
     WHERE run_id = NEW.id AND status IN ('pending','answered')
       AND (NEW.cancel_requested_at IS NOT NULL OR NEW.status <> 'running' OR attempt_id IS DISTINCT FROM NEW.active_attempt_id);
    RETURN NULL;
END;
$$;
CREATE TRIGGER interaction_run_closed AFTER UPDATE OF active_attempt_id,status,cancel_requested_at ON public.runs
    FOR EACH ROW WHEN (OLD.active_attempt_id IS DISTINCT FROM NEW.active_attempt_id OR OLD.status IS DISTINCT FROM NEW.status OR OLD.cancel_requested_at IS DISTINCT FROM NEW.cancel_requested_at)
    EXECUTE FUNCTION public.interaction_close_run();

CREATE FUNCTION public.interaction_guard_mcp() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM public.run_interaction_policies r WHERE r.run_id = NEW.parent_run_id AND r.rule->>'bound_mcp' IN ('ask','deny'))
       AND NOT EXISTS (
           SELECT 1 FROM public.interaction_requests i
           JOIN public.run_interaction_policies r ON r.run_id = i.run_id
           WHERE i.run_id = NEW.parent_run_id AND i.attempt_id = NEW.parent_attempt_id
             AND i.child_run_id = NEW.run_id AND i.body->>'binding_id' = NEW.binding_id::text
             AND i.status = 'started' AND i.decision = 'approve' AND i.actor_id = r.owner_id
             AND r.rule->>'bound_mcp' = 'ask'
       ) THEN
        RAISE EXCEPTION 'interaction approval required' USING ERRCODE = '23514';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER interaction_mcp_guard AFTER INSERT ON public.run_mcp_tool_calls
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.interaction_guard_mcp();

UPDATE public.runtime_schema_contracts SET is_current = false WHERE is_current;
INSERT INTO public.runtime_schema_contracts(schema_version,migration_name,runtime_contract_id,runtime_contract_digest,is_current)
VALUES (112,'112_interaction_requests','openlinker.runtime.v2','4be9b2fe09eeedf0e37119075134064be88f93b301c502cdfa21a6cb978c6481',true);
COMMIT;
