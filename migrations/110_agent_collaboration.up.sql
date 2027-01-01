BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

ALTER TABLE public.agent_owner_settings
    ADD COLUMN invitations_enabled boolean NOT NULL DEFAULT false,
    ADD COLUMN risks_confirmed_by uuid REFERENCES public.users(id),
    ADD COLUMN risks_confirmed_at timestamptz,
    ADD CONSTRAINT agent_invitation_confirmation CHECK (
        NOT invitations_enabled OR (risks_confirmed_by IS NOT NULL AND risks_confirmed_at IS NOT NULL)
    );

CREATE TABLE public.collaboration_grants (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    resource_type text NOT NULL DEFAULT 'agent' CHECK (resource_type = 'agent'),
    resource_id uuid NOT NULL REFERENCES public.agents(id) ON DELETE CASCADE,
    owner_id uuid NOT NULL REFERENCES public.users(id),
    grantee_id uuid REFERENCES public.users(id),
    role text NOT NULL CHECK (role IN ('caller','manager')),
    status text NOT NULL DEFAULT 'invited' CHECK (status IN ('invited','pending','active','declined','revoked','expired')),
    version bigint NOT NULL DEFAULT 1 CHECK (version > 0),
    token_hash bytea UNIQUE CHECK (octet_length(token_hash) = 32),
    short_code text CHECK (short_code ~ '^[0-9]{6}$'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    expires_at timestamptz NOT NULL DEFAULT clock_timestamp() + interval '7 days',
    applied_at timestamptz,
    decided_at timestamptz,
    decided_by uuid REFERENCES public.users(id),
    revoked_at timestamptz,
    revoked_by uuid REFERENCES public.users(id),
    expired_at timestamptz,
    CHECK (owner_id IS DISTINCT FROM grantee_id),
    CHECK ((status = 'invited') = (token_hash IS NOT NULL)),
    CHECK ((grantee_id IS NULL) = (short_code IS NULL) AND (grantee_id IS NULL) = (applied_at IS NULL)),
    CHECK (status NOT IN ('pending','active','declined') OR grantee_id IS NOT NULL),
    CHECK (status NOT IN ('active','declined') OR (decided_at IS NOT NULL AND decided_by IS NOT NULL AND decided_by=owner_id)),
    CHECK (status <> 'revoked' OR (revoked_at IS NOT NULL AND revoked_by IS NOT NULL AND revoked_by=owner_id)),
    CHECK (status <> 'expired' OR expired_at IS NOT NULL)
);
CREATE UNIQUE INDEX collaboration_grants_one_active ON public.collaboration_grants(resource_id,grantee_id) WHERE status='active';
CREATE INDEX collaboration_grants_by_resource ON public.collaboration_grants(resource_id,status,created_at DESC,id);
CREATE INDEX collaboration_grants_by_member ON public.collaboration_grants(grantee_id,resource_id) WHERE status='active';
CREATE INDEX collaboration_grants_expiry ON public.collaboration_grants(expires_at) WHERE status IN ('invited','pending');

CREATE TABLE public.collaboration_rate_limits (
    key text PRIMARY KEY,
    hits integer NOT NULL CHECK (hits>0),
    expires_at timestamptz NOT NULL
);
CREATE INDEX collaboration_rate_limits_expiry ON public.collaboration_rate_limits(expires_at);

CREATE TABLE public.user_token_collaboration_grants (
    token_id uuid NOT NULL REFERENCES public.user_tokens(id) ON DELETE CASCADE,
    grant_id uuid NOT NULL REFERENCES public.collaboration_grants(id) ON DELETE CASCADE,
    grant_version bigint NOT NULL CHECK (grant_version>0),
    PRIMARY KEY(token_id,grant_id)
);
CREATE INDEX user_token_collaboration_by_grant ON public.user_token_collaboration_grants(grant_id);

CREATE TABLE public.cli_login_grant_snapshots (
    device_hash text NOT NULL REFERENCES public.cli_login_requests(device_hash) ON DELETE CASCADE,
    user_id uuid NOT NULL REFERENCES public.users(id) ON DELETE CASCADE,
    grants jsonb NOT NULL CHECK (jsonb_typeof(grants)='array'),
    digest text NOT NULL,
    approved_at timestamptz,
    PRIMARY KEY(device_hash,user_id)
);

CREATE TABLE public.run_authorization_basis (
    run_id uuid PRIMARY KEY REFERENCES public.runs(id) ON DELETE CASCADE,
    basis text NOT NULL CHECK (basis IN ('owner','public','unlisted','mcp_binding','grant')),
    grant_id uuid REFERENCES public.collaboration_grants(id),
    grant_version bigint CHECK (grant_version > 0),
    required_feature text CHECK (required_feature='collab_callers.v1'),
    CHECK ((basis='grant') = (grant_id IS NOT NULL) AND (basis='grant') = (grant_version IS NOT NULL)),
    CHECK (required_feature IS NULL OR basis='grant')
);
CREATE INDEX run_authorization_by_grant ON public.run_authorization_basis(grant_id,run_id) WHERE grant_id IS NOT NULL;
REVOKE INSERT,UPDATE,DELETE ON public.run_authorization_basis FROM PUBLIC;

CREATE TABLE public.work_run_origins (
    run_id uuid PRIMARY KEY REFERENCES public.runs(id) ON DELETE CASCADE,
    user_id uuid NOT NULL,
    agent_id uuid NOT NULL,
    epoch bigint NOT NULL,
    incarnation bigint NOT NULL,
    entry text NOT NULL CHECK (entry IN ('rest_sync','rest_async')),
    basis text NOT NULL CHECK (basis IN ('owner','public','unlisted','grant')),
    grant_id uuid,
    grant_version bigint,
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    status text NOT NULL CHECK (status IN ('running','success')),
    finished_at timestamptz,
    CHECK ((status='success') = (finished_at IS NOT NULL)),
    CHECK ((basis='grant') = (grant_id IS NOT NULL) AND (basis='grant') = (grant_version IS NOT NULL)),
    CHECK (expires_at > created_at AND expires_at <= created_at + interval '4320 hours')
);
CREATE INDEX work_run_origins_for_user ON public.work_run_origins(user_id,epoch,incarnation,finished_at DESC,run_id) WHERE status='success';
CREATE INDEX work_run_origins_by_grant ON public.work_run_origins(grant_id) WHERE grant_id IS NOT NULL;
CREATE INDEX work_run_origins_by_agent ON public.work_run_origins(agent_id) WHERE grant_id IS NOT NULL;
CREATE INDEX work_run_origins_expiry ON public.work_run_origins(expires_at);
REVOKE INSERT,UPDATE ON public.work_run_origins FROM PUBLIC;

CREATE FUNCTION public.guard_run_authorization_basis() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog,public AS $$
DECLARE
    stack text;
BEGIN
    IF TG_OP='DELETE' AND NOT EXISTS (SELECT 1 FROM public.runs WHERE id=OLD.run_id) THEN
        RETURN OLD;
    END IF;
    IF TG_OP<>'INSERT' OR pg_trigger_depth()<>2 THEN
        RAISE EXCEPTION 'immutable authorization basis' USING ERRCODE='23514';
    END IF;
    GET DIAGNOSTICS stack = PG_CONTEXT;
    IF position('record_openlinker_run_creation()' in stack)=0
        OR NULLIF(current_setting('openlinker.run_creation',true),'')::jsonb->>'run_id' IS DISTINCT FROM NEW.run_id::text
        OR NOT EXISTS (
            SELECT 1 FROM public.runs r
            WHERE r.id=NEW.run_id AND r.started_at=transaction_timestamp()
                AND (r.xmin=pg_current_xact_id()::xid OR EXISTS (
                    SELECT 1 FROM pg_catalog.pg_locks l
                    WHERE l.locktype='transactionid' AND l.transactionid=r.xmin
                        AND l.mode='ExclusiveLock' AND l.granted AND l.pid=pg_backend_pid()
                ))
                AND NOT EXISTS (SELECT 1 FROM public.run_attempts a WHERE a.run_id=r.id)
        ) THEN
        RAISE EXCEPTION 'invalid authorization basis provenance' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER guard_run_authorization_basis BEFORE INSERT OR UPDATE OR DELETE ON public.run_authorization_basis
FOR EACH ROW EXECUTE FUNCTION public.guard_run_authorization_basis();

CREATE FUNCTION public.guard_work_run_origin() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog,public AS $$
DECLARE
    stack text;
BEGIN
    GET DIAGNOSTICS stack = PG_CONTEXT;
    IF pg_trigger_depth()<2 OR
       (TG_OP='INSERT' AND position('record_openlinker_run_creation()' in stack)=0) OR
       (TG_OP='UPDATE' AND position('sync_openlinker_run_origin()' in stack)=0) THEN
        RAISE EXCEPTION 'invalid run origin provenance' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER guard_work_run_origin BEFORE INSERT OR UPDATE ON public.work_run_origins
FOR EACH ROW EXECUTE FUNCTION public.guard_work_run_origin();

CREATE FUNCTION public.capture_openlinker_run_origin(r public.runs, proof jsonb) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog,public SET lock_timeout = '10ms' AS $$
DECLARE
    deployment bigint;
    account_epoch bigint;
BEGIN
    SELECT incarnation INTO deployment FROM public.work_mode
    WHERE singleton AND ready AND verified AND mode='on' AND sources_enabled
        AND (pilot_users IS NULL OR r.user_id=ANY(pilot_users))
        AND (proof->>'basis'<>'grant' OR p1_sources_enabled)
    FOR SHARE NOWAIT;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    SELECT epoch INTO account_epoch FROM public.work_accounts
    WHERE user_id=r.user_id AND eligible AND pilot AND NOT erased AND invalidated_at IS NULL
    FOR SHARE NOWAIT;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    INSERT INTO public.work_run_origins (
        run_id,user_id,agent_id,epoch,incarnation,entry,basis,grant_id,grant_version,created_at,expires_at,status
    ) VALUES (
        r.id,r.user_id,r.agent_id,account_epoch,deployment,proof->>'entry',proof->>'basis',
        (proof->>'grant_id')::uuid,(proof->>'grant_version')::bigint,r.started_at,r.started_at+interval '4320 hours','running'
    );
END;
$$;
REVOKE ALL ON FUNCTION public.capture_openlinker_run_origin(public.runs,jsonb) FROM PUBLIC;

CREATE FUNCTION public.record_openlinker_run_creation() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog,public AS $$
DECLARE
    proof jsonb := NULLIF(current_setting('openlinker.run_creation',true),'')::jsonb;
    actual text;
    feature text;
    browser boolean;
BEGIN
    IF proof IS NULL THEN
        RETURN NULL;
    END IF;
    IF TG_RELID<>'public.runs'::regclass OR TG_NAME<>'record_openlinker_run_creation' OR
       proof->>'run_id' IS DISTINCT FROM NEW.id::text THEN
        RAISE EXCEPTION 'wrong authorization basis run' USING ERRCODE='23514';
    END IF;
    SELECT CASE
        WHEN a.creator_id=NEW.user_id THEN 'owner'
        WHEN a.visibility IN ('public','unlisted') THEN a.visibility
        WHEN proof->>'basis'='mcp_binding' THEN 'mcp_binding'
        ELSE 'grant'
    END,a.browser_execution_profile OR EXISTS (
        SELECT 1 FROM public.runtime_agent_execution_profiles ep WHERE ep.agent_id=a.id AND ep.execution_profile='browser'
    ) INTO actual,browser FROM public.agents a
    WHERE a.id=NEW.agent_id AND a.lifecycle_status='active';
    IF actual IS NULL OR actual IS DISTINCT FROM proof->>'basis' THEN
        RAISE EXCEPTION 'wrong authorization basis type' USING ERRCODE='23514';
    END IF;
    IF actual='grant' THEN
        IF browser OR NOT EXISTS (
            SELECT 1 FROM public.collaboration_grants g
            JOIN public.agent_owner_settings o ON o.agent_id=g.resource_id AND o.invitations_enabled
            JOIN public.agents a ON a.id=g.resource_id AND a.creator_id=g.owner_id
            JOIN public.users u ON u.id=g.grantee_id AND u.disabled_at IS NULL AND u.deleted_at IS NULL
            WHERE g.id=(proof->>'grant_id')::uuid AND g.version=(proof->>'grant_version')::bigint
              AND g.status='active' AND g.resource_id=NEW.agent_id AND g.grantee_id=NEW.user_id
        ) THEN
            RAISE EXCEPTION 'invalid collaboration authorization basis' USING ERRCODE='23514';
        END IF;
        IF NEW.connection_mode_snapshot='runtime' THEN
            feature := 'collab_callers.v1';
        END IF;
    END IF;
    INSERT INTO public.run_authorization_basis(run_id,basis,grant_id,grant_version,required_feature)
    VALUES(NEW.id,actual,(proof->>'grant_id')::uuid,(proof->>'grant_version')::bigint,feature);
    IF proof->>'entry' IN ('rest_sync','rest_async') AND NOT browser AND actual<>'mcp_binding'
       AND NEW.replay_of_run_id IS NULL AND NEW.source='web' THEN
        BEGIN
            PERFORM public.capture_openlinker_run_origin(NEW,proof);
        EXCEPTION WHEN OTHERS THEN
            PERFORM set_config('openlinker.run_origin_lost','true',true);
        END;
    END IF;
    PERFORM set_config('openlinker.run_creation','',true);
    RETURN NULL;
END;
$$;
CREATE TRIGGER record_openlinker_run_creation AFTER INSERT ON public.runs
FOR EACH ROW EXECUTE FUNCTION public.record_openlinker_run_creation();

CREATE FUNCTION public.sync_openlinker_run_origin() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog,public AS $$
BEGIN
    IF NEW.status='success' AND NEW.finished_at IS NOT NULL THEN
        UPDATE public.work_run_origins SET status='success',finished_at=NEW.finished_at
        WHERE run_id=NEW.id AND expires_at>clock_timestamp();
    ELSIF NEW.status<>'running' OR NEW.finished_at IS NOT NULL THEN
        DELETE FROM public.work_run_origins WHERE run_id=NEW.id;
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER sync_openlinker_run_origin AFTER UPDATE OF status,finished_at ON public.runs
FOR EACH ROW WHEN (OLD.status IS DISTINCT FROM NEW.status OR OLD.finished_at IS DISTINCT FROM NEW.finished_at)
EXECUTE FUNCTION public.sync_openlinker_run_origin();

CREATE FUNCTION public.drop_restricted_run_origins() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog,public AS $$
BEGIN
    IF TG_TABLE_NAME='collaboration_grants' THEN
        DELETE FROM public.work_run_origins WHERE grant_id=OLD.id;
    ELSIF TG_TABLE_NAME='agents' THEN
        DELETE FROM public.work_run_origins WHERE agent_id=OLD.id AND grant_id IS NOT NULL;
    ELSIF TG_TABLE_NAME='runtime_agent_execution_profiles' THEN
        DELETE FROM public.work_run_origins WHERE agent_id=NEW.agent_id AND grant_id IS NOT NULL;
    ELSIF TG_OP='DELETE' OR NOT NEW.invitations_enabled THEN
        DELETE FROM public.work_run_origins WHERE agent_id=OLD.agent_id AND grant_id IS NOT NULL;
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER close_grant_run_origins AFTER UPDATE OF status,version ON public.collaboration_grants
FOR EACH ROW WHEN (OLD.status='active' AND (NEW.status<>'active' OR NEW.version<>OLD.version))
EXECUTE FUNCTION public.drop_restricted_run_origins();
CREATE TRIGGER close_disabled_agent_origins AFTER UPDATE OF lifecycle_status,browser_execution_profile,creator_id ON public.agents
FOR EACH ROW WHEN (NEW.lifecycle_status<>'active' OR NEW.browser_execution_profile OR OLD.creator_id<>NEW.creator_id)
EXECUTE FUNCTION public.drop_restricted_run_origins();
CREATE TRIGGER close_browser_agent_origins AFTER INSERT OR UPDATE OF execution_profile ON public.runtime_agent_execution_profiles
FOR EACH ROW WHEN (NEW.execution_profile='browser') EXECUTE FUNCTION public.drop_restricted_run_origins();
CREATE TRIGGER close_disabled_invitation_origins AFTER UPDATE OF invitations_enabled OR DELETE ON public.agent_owner_settings
FOR EACH ROW WHEN (OLD.invitations_enabled) EXECUTE FUNCTION public.drop_restricted_run_origins();

CREATE FUNCTION public.enforce_collaboration_claim() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog,public AS $$
DECLARE
    feature text;
BEGIN
    SELECT required_feature INTO feature FROM public.run_authorization_basis
    WHERE run_id=NEW.run_id AND basis='grant';
    IF NOT FOUND THEN
        RETURN NEW;
    END IF;
    IF current_setting('openlinker.collaboration_attempt',true) IS DISTINCT FROM NEW.id::text THEN
        RAISE EXCEPTION 'missing collaboration attempt proof' USING ERRCODE='23514';
    END IF;
    IF (feature IS NOT NULL) IS DISTINCT FROM (NEW.executor_type='runtime') OR
       (NEW.executor_type='runtime' AND NOT EXISTS (
           SELECT 1 FROM public.runtime_sessions s WHERE s.runtime_session_id=NEW.runtime_session_id
             AND s.agent_id=NEW.agent_id AND s.node_id=NEW.node_id AND s.features @> ARRAY[feature]
       )) THEN
        RAISE EXCEPTION 'missing collaboration worker feature' USING ERRCODE='23514';
    END IF;
    PERFORM set_config('openlinker.collaboration_attempt','',true);
    RETURN NEW;
END;
$$;
CREATE TRIGGER enforce_collaboration_claim BEFORE INSERT ON public.run_attempts
FOR EACH ROW EXECUTE FUNCTION public.enforce_collaboration_claim();

UPDATE public.runtime_schema_contracts SET is_current=false WHERE is_current;
INSERT INTO public.runtime_schema_contracts(schema_version,migration_name,runtime_contract_id,runtime_contract_digest,is_current)
VALUES(110,'110_agent_collaboration','openlinker.runtime.v2','4be9b2fe09eeedf0e37119075134064be88f93b301c502cdfa21a6cb978c6481',true);
COMMIT;
