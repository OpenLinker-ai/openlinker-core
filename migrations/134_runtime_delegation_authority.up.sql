BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='90s';
SET LOCAL search_path=pg_catalog,public;

CREATE TABLE public.runtime_delegation_policy (
    deployment_id text PRIMARY KEY CHECK(length(deployment_id) BETWEEN 1 AND 128),
    mode text NOT NULL DEFAULT 'disabled' CHECK(mode IN ('disabled','finishing','on')),
    max_parallel integer NOT NULL DEFAULT 1 CHECK(max_parallel BETWEEN 1 AND 4),
    global_slots integer NOT NULL DEFAULT 500 CHECK(global_slots BETWEEN 1 AND 500),
    user_slots integer NOT NULL DEFAULT 4 CHECK(user_slots BETWEEN 1 AND 500),
    global_cost bigint NOT NULL DEFAULT 5000 CHECK(global_cost BETWEEN 1 AND 9007199254740991),
    user_cost bigint NOT NULL DEFAULT 500 CHECK(user_cost BETWEEN 1 AND 9007199254740991),
    parent_cost bigint NOT NULL DEFAULT 64 CHECK(parent_cost BETWEEN 1 AND 9007199254740991),
    generation bigint NOT NULL DEFAULT 1 CHECK(generation>0),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE public.runtime_delegation_pilots (
    deployment_id text NOT NULL REFERENCES public.runtime_delegation_policy(deployment_id),
    user_id uuid NOT NULL REFERENCES public.users(id),
    enabled boolean NOT NULL DEFAULT true,
    max_parallel integer NOT NULL DEFAULT 1 CHECK(max_parallel BETWEEN 1 AND 4),
    generation bigint NOT NULL DEFAULT 1 CHECK(generation>0),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(deployment_id,user_id)
);

CREATE TABLE public.runtime_delegation_targets (
    deployment_id text NOT NULL REFERENCES public.runtime_delegation_policy(deployment_id),
    parent_agent_id uuid NOT NULL REFERENCES public.agents(id),
    target_agent_id uuid NOT NULL REFERENCES public.agents(id),
    operator_id uuid NOT NULL REFERENCES public.users(id),
    readonly_verified boolean NOT NULL DEFAULT false,
    native_generation bigint CHECK(native_generation>0),
    CHECK(NOT readonly_verified OR native_generation IS NOT NULL),
    cost_units bigint NOT NULL DEFAULT 1 CHECK(cost_units BETWEEN 1 AND 1000000000),
    generation bigint NOT NULL DEFAULT 1 CHECK(generation>0),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(deployment_id,parent_agent_id,target_agent_id),
    CHECK(parent_agent_id<>target_agent_id)
);
CREATE INDEX runtime_delegation_target_agent_idx ON public.runtime_delegation_targets(target_agent_id);

CREATE FUNCTION public.runtime_delegation_generation() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF NEW.generation IS DISTINCT FROM OLD.generation OR NEW.deployment_id<>OLD.deployment_id THEN
        RAISE EXCEPTION 'invalid runtime delegation policy update' USING ERRCODE='23514';
    END IF;
    IF (to_jsonb(NEW)-'updated_at') IS DISTINCT FROM (to_jsonb(OLD)-'updated_at') THEN
        NEW.generation:=OLD.generation+1;
        NEW.updated_at:=clock_timestamp();
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER runtime_delegation_policy_refresh BEFORE UPDATE ON public.runtime_delegation_policy
    FOR EACH ROW EXECUTE FUNCTION public.runtime_delegation_generation();
CREATE TRIGGER runtime_delegation_pilot_refresh BEFORE UPDATE ON public.runtime_delegation_pilots
    FOR EACH ROW EXECUTE FUNCTION public.runtime_delegation_generation();
CREATE TRIGGER runtime_delegation_target_refresh BEFORE UPDATE ON public.runtime_delegation_targets
    FOR EACH ROW EXECUTE FUNCTION public.runtime_delegation_generation();

CREATE FUNCTION public.runtime_delegation_target_limit() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF NOT NEW.readonly_verified THEN RETURN NEW; END IF;
    PERFORM 1 FROM public.runtime_native_bindings b JOIN public.agents a ON a.id=b.agent_id AND a.creator_id=b.operator_id
        WHERE b.agent_id=NEW.target_agent_id AND b.operator_id=NEW.operator_id AND b.enabled
        AND b.generation=NEW.native_generation FOR SHARE OF a,b;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'invalid native target' USING ERRCODE='23514';
    END IF;
    PERFORM 1 FROM runtime_delegation_policy WHERE deployment_id=NEW.deployment_id FOR UPDATE;
    IF (SELECT count(*) FROM runtime_delegation_targets
        WHERE deployment_id=NEW.deployment_id AND parent_agent_id=NEW.parent_agent_id
        AND target_agent_id<>NEW.target_agent_id AND readonly_verified)>=32 THEN
        RAISE EXCEPTION 'too many runtime delegation targets' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER runtime_delegation_target_limit BEFORE INSERT OR UPDATE ON public.runtime_delegation_targets
    FOR EACH ROW EXECUTE FUNCTION public.runtime_delegation_target_limit();

CREATE TABLE public.runtime_delegation_authorizations (
    preview_ref uuid PRIMARY KEY,
    authorization_ref uuid UNIQUE,
    deployment_id text NOT NULL,
    incarnation bigint NOT NULL CHECK(incarnation>0),
    control_epoch bigint NOT NULL CHECK(control_epoch>0),
    actor_id uuid NOT NULL,
    token_version bigint NOT NULL CHECK(token_version>=0),
    account_epoch bigint NOT NULL CHECK(account_epoch>=0),
    policy_generation bigint NOT NULL CHECK(policy_generation>0),
    pilot_generation bigint NOT NULL CHECK(pilot_generation>0),
    parent_agent_id uuid NOT NULL REFERENCES public.agents(id),
    parent_operator_id uuid NOT NULL REFERENCES public.users(id),
    launch_intent uuid NOT NULL,
    plan_hash bytea NOT NULL CHECK(octet_length(plan_hash)=32),
    launch_hash bytea NOT NULL CHECK(octet_length(launch_hash)=32),
    machine_hash bytea NOT NULL CHECK(octet_length(machine_hash)=32),
    min_parallel integer NOT NULL CHECK(min_parallel BETWEEN 1 AND 4),
    max_parallel integer NOT NULL CHECK(max_parallel BETWEEN min_parallel AND 4),
    slot_count integer NOT NULL CHECK(slot_count BETWEEN 2 AND 4 AND slot_count>=max_parallel),
    cost_cap bigint NOT NULL CHECK(cost_cap BETWEEN slot_count AND 4000000000),
    issued_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL CHECK(expires_at>issued_at AND expires_at<=issued_at+interval '5 minutes'),
    start_by timestamptz NOT NULL CHECK(start_by>=expires_at),
    finish_by timestamptz NOT NULL CHECK(finish_by>start_by AND finish_by<=issued_at+interval '24 hours'),
    state text NOT NULL CHECK(state IN ('previewed','authorized','consumed','revoked','expired','closed')),
    authorized_at timestamptz,
    parent_run_id uuid UNIQUE REFERENCES public.runs(id),
    parent_attempt_id uuid UNIQUE REFERENCES public.run_attempts(id),
    consumed_at timestamptz,
    closed_at timestamptz,
    revision bigint NOT NULL DEFAULT 1 CHECK(revision>0),
    FOREIGN KEY(deployment_id,actor_id) REFERENCES public.runtime_delegation_pilots(deployment_id,user_id),
    UNIQUE(deployment_id,actor_id,launch_intent),
    UNIQUE(preview_ref,deployment_id,parent_agent_id),
    UNIQUE(authorization_ref,parent_run_id,parent_attempt_id),
    UNIQUE(preview_ref,deployment_id,actor_id),
    CHECK((authorization_ref IS NULL)=(authorized_at IS NULL)),
    CHECK((parent_run_id IS NULL)=(consumed_at IS NULL)),
    CHECK(parent_attempt_id IS NULL OR parent_run_id IS NOT NULL),
    CHECK(parent_run_id IS NULL OR authorization_ref IS NOT NULL),
    CHECK((closed_at IS NOT NULL)=(state IN ('revoked','expired','closed'))),
    CHECK(state<>'previewed' OR authorization_ref IS NULL),
    CHECK(state<>'authorized' OR (authorization_ref IS NOT NULL AND parent_run_id IS NULL)),
    CHECK(state<>'consumed' OR parent_run_id IS NOT NULL)
);
CREATE INDEX runtime_delegation_actor_idx ON public.runtime_delegation_authorizations(actor_id,issued_at DESC,preview_ref);
CREATE INDEX runtime_delegation_expiry_idx ON public.runtime_delegation_authorizations(expires_at) WHERE state IN ('previewed','authorized');
CREATE INDEX runtime_delegation_finish_idx ON public.runtime_delegation_authorizations(finish_by) WHERE state='consumed';

CREATE TABLE public.runtime_delegation_approved_slots (
    preview_ref uuid NOT NULL,
    deployment_id text NOT NULL,
    parent_agent_id uuid NOT NULL,
    ordinal integer NOT NULL CHECK(ordinal BETWEEN 1 AND 4),
    slot text NOT NULL CHECK(slot~'^[a-zA-Z0-9_-]{1,32}$'),
    target_agent_id uuid NOT NULL,
    target_generation bigint NOT NULL CHECK(target_generation>0),
    operator_id uuid NOT NULL REFERENCES public.users(id),
    input_hash bytea NOT NULL CHECK(octet_length(input_hash)=32),
    cost_units bigint NOT NULL CHECK(cost_units BETWEEN 1 AND 1000000000),
    PRIMARY KEY(preview_ref,ordinal),
    UNIQUE(preview_ref,slot),
    UNIQUE(preview_ref,target_agent_id),
    UNIQUE(preview_ref,ordinal,slot,target_agent_id),
    FOREIGN KEY(preview_ref,deployment_id,parent_agent_id) REFERENCES public.runtime_delegation_authorizations(preview_ref,deployment_id,parent_agent_id),
    FOREIGN KEY(deployment_id,parent_agent_id,target_agent_id) REFERENCES public.runtime_delegation_targets(deployment_id,parent_agent_id,target_agent_id)
);
CREATE INDEX runtime_delegation_approved_target_idx ON public.runtime_delegation_approved_slots(target_agent_id,preview_ref);

CREATE TABLE public.runtime_delegation_operations (
    deployment_id text NOT NULL,
    actor_id uuid NOT NULL,
    request_id uuid NOT NULL,
    preview_ref uuid NOT NULL,
    kind text NOT NULL CHECK(kind IN ('preview','authorize','launch','revoke')),
    fingerprint bytea NOT NULL CHECK(octet_length(fingerprint)=32),
    incarnation bigint NOT NULL CHECK(incarnation>0),
    token_version bigint NOT NULL CHECK(token_version>=0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(deployment_id,actor_id,request_id),
    FOREIGN KEY(preview_ref,deployment_id,actor_id) REFERENCES public.runtime_delegation_authorizations(preview_ref,deployment_id,actor_id)
);
CREATE INDEX runtime_delegation_operation_preview_idx ON public.runtime_delegation_operations(preview_ref,kind);

CREATE FUNCTION public.runtime_delegation_close_previous() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF NOT NEW.ready OR NOT NEW.verified OR NEW.mode='blocked'
        OR OLD.incarnation IS DISTINCT FROM NEW.incarnation
        OR OLD.control_epoch IS DISTINCT FROM NEW.control_epoch
        OR OLD.deployment IS DISTINCT FROM NEW.deployment THEN
        UPDATE runtime_delegation_authorizations
            SET state='revoked',closed_at=clock_timestamp(),revision=revision+1
            WHERE state IN ('previewed','authorized','consumed');
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER runtime_delegation_close_previous AFTER UPDATE OF ready,verified,mode,incarnation,control_epoch,deployment ON public.work_mode
    FOR EACH ROW EXECUTE FUNCTION public.runtime_delegation_close_previous();

COMMIT;
