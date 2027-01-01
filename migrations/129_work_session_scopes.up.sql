BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='90s';
SET LOCAL search_path=pg_catalog,public;

CREATE TABLE public.runtime_native_bindings (
    agent_id uuid PRIMARY KEY REFERENCES public.agents(id),
    operator_id uuid NOT NULL REFERENCES public.users(id),
    native_binding text NOT NULL CHECK(native_binding COLLATE "C" ~ '^native_binding[.]v1[.][0-9a-f]{64}$'
        AND native_binding<>'native_binding.v1.'||repeat('0',64)),
    enabled boolean NOT NULL DEFAULT false,
    generation bigint NOT NULL DEFAULT 1 CHECK(generation>0),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK(isfinite(updated_at))
);

CREATE FUNCTION public.runtime_native_matches(features text[],binding text) RETURNS boolean
LANGUAGE sql IMMUTABLE PARALLEL SAFE SET search_path=pg_catalog AS $$
    SELECT coalesce(array_ndims(features)=1 AND array_lower(features,1)=1
        AND binding COLLATE "C" ~ '^native_binding[.]v1[.][0-9a-f]{64}$'
        AND binding<>'native_binding.v1.'||repeat('0',64)
        AND count(*) FILTER(WHERE f IS NULL)=0
        AND count(*) FILTER(WHERE f='native_isolation.v1')=1
        AND count(*) FILTER(WHERE f=binding)=1
        AND count(*) FILTER(WHERE lower(translate(btrim(f,U&'\0009\000A\000B\000C\000D\0020\0085\00A0\1680\2000\2001\2002\2003\2004\2005\2006\2007\2008\2009\200A\2028\2029\202F\205F\3000'),U&'\0130','i') COLLATE "C") ~ '^native_(isolation|binding)')=2,false)
    FROM unnest(features) AS tokens(f)
$$;

CREATE FUNCTION public.runtime_native_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
    IF TG_OP='DELETE' OR TG_OP='INSERT' AND NEW.generation<>1 OR TG_OP='UPDATE'
       AND (OLD.agent_id,OLD.operator_id,OLD.generation,OLD.updated_at)
           IS DISTINCT FROM (NEW.agent_id,NEW.operator_id,NEW.generation,NEW.updated_at) THEN
        RAISE EXCEPTION 'invalid native enrollment' USING ERRCODE='23514';
    END IF;
    IF TG_OP='INSERT' OR NEW.enabled THEN
        PERFORM 1 FROM public.agents WHERE id=NEW.agent_id AND creator_id=NEW.operator_id
            AND connection_mode='runtime' AND NOT browser_execution_profile FOR SHARE;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'invalid native operator' USING ERRCODE='23514';
        END IF;
    END IF;
    IF TG_OP='UPDATE' AND (OLD.native_binding,OLD.enabled) IS DISTINCT FROM (NEW.native_binding,NEW.enabled) THEN
        NEW.generation:=OLD.generation+1;
        NEW.updated_at:=clock_timestamp();
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER runtime_native_guard BEFORE INSERT OR UPDATE OR DELETE ON public.runtime_native_bindings
FOR EACH ROW EXECUTE FUNCTION public.runtime_native_guard();
REVOKE ALL ON public.runtime_native_bindings FROM PUBLIC;
REVOKE ALL ON FUNCTION public.runtime_native_guard(),public.runtime_native_matches(text[],text) FROM PUBLIC;

CREATE TABLE public.work_session_scopes (
    session_id uuid PRIMARY KEY REFERENCES public.work_sessions(id),
    state text NOT NULL DEFAULT 'gathering' CHECK(state IN ('gathering','sealed')),
    generation bigint NOT NULL DEFAULT 1 CHECK(generation>0),
    incarnation bigint NOT NULL CHECK(incarnation>0),
    node_id uuid NOT NULL,
    credential_id uuid NOT NULL,
    worker_id text NOT NULL CHECK(char_length(worker_id) BETWEEN 1 AND 256),
    isolation_ref text NOT NULL CHECK(isolation_ref ~ '^[A-Za-z0-9_-]{1,128}$'),
    native_generation bigint NOT NULL CHECK(native_generation>0),
    policy_version bigint NOT NULL DEFAULT 1 CHECK(policy_version=1),
    allow_files boolean NOT NULL,
    cost_cents integer NOT NULL DEFAULT 0 CHECK(cost_cents>=0),
    session_sha256 text UNIQUE CHECK(session_sha256 ~ '^[0-9a-f]{64}$'),
    channel text CHECK(channel IN ('node_readonly_v1','plugin_readonly_v1')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK(isfinite(created_at)),
    sealed_at timestamptz,
    closed_at timestamptz,
    CHECK((session_sha256 IS NULL)=(channel IS NULL)),
    CHECK((state='gathering')=(sealed_at IS NULL)),
    CHECK(session_sha256 IS NULL OR state='sealed'),
    CHECK(isfinite(sealed_at) AND sealed_at>=created_at),
    CHECK(isfinite(closed_at) AND closed_at>=created_at)
);
CREATE INDEX work_session_scopes_host ON public.work_session_scopes(node_id,credential_id,worker_id) WHERE closed_at IS NULL;

CREATE TABLE public.work_fixed_audiences (
    session_id uuid NOT NULL REFERENCES public.work_session_scopes(session_id),
    generation bigint NOT NULL CHECK(generation>0),
    members jsonb NOT NULL CHECK(jsonb_typeof(members)='array'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK(isfinite(created_at)),
    PRIMARY KEY(session_id,generation)
);
CREATE TABLE public.work_session_proposal_scopes (
    proposal_id uuid PRIMARY KEY,
    session_id uuid NOT NULL,
    generation bigint NOT NULL,
    kind text NOT NULL CHECK(kind IN ('text','files')),
    FOREIGN KEY(session_id,proposal_id) REFERENCES public.work_session_proposals(session_id,id),
    FOREIGN KEY(session_id,generation) REFERENCES public.work_fixed_audiences(session_id,generation),
    UNIQUE(session_id,proposal_id,generation,kind)
);
CREATE INDEX work_session_proposal_scopes_lookup ON public.work_session_proposal_scopes(session_id,generation,kind);

CREATE TABLE public.work_session_previews (
    preview_ref uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    session_id uuid NOT NULL,
    revision bigint NOT NULL CHECK(revision>0),
    generation bigint NOT NULL,
    kind text NOT NULL CHECK(kind IN ('direct','resend','text','files')),
    proposal_id uuid,
    origin_turn uuid,
    audience_ref text NOT NULL CHECK(audience_ref ~ '^[A-Za-z0-9_-]{1,128}$'),
    binding text NOT NULL CHECK(binding ~ '^[A-Za-z0-9_-]{43}$'),
    created_at timestamptz NOT NULL CHECK(isfinite(created_at)),
    expires_at timestamptz NOT NULL CHECK(expires_at>created_at AND expires_at<=created_at+interval '5 minutes'),
    consumed_at timestamptz,
    invalidated_at timestamptz,
    FOREIGN KEY(session_id,generation) REFERENCES public.work_fixed_audiences(session_id,generation),
    FOREIGN KEY(session_id,proposal_id,generation,kind) REFERENCES public.work_session_proposal_scopes(session_id,proposal_id,generation,kind),
    FOREIGN KEY(session_id,origin_turn) REFERENCES public.work_session_turns(session_id,id) ON DELETE CASCADE,
    UNIQUE(session_id,preview_ref,generation,kind),
    CHECK((kind='resend')=(origin_turn IS NOT NULL)),
    CHECK((kind IN ('text','files'))=(proposal_id IS NOT NULL)),
    CHECK(num_nonnulls(consumed_at,invalidated_at)<=1),
    CHECK(consumed_at>=created_at AND consumed_at<expires_at),
    CHECK(isfinite(invalidated_at) AND invalidated_at>=created_at)
);
CREATE INDEX work_session_previews_open ON public.work_session_previews(session_id,expires_at)
    WHERE consumed_at IS NULL AND invalidated_at IS NULL;
CREATE INDEX work_session_previews_due ON public.work_session_previews(expires_at)
    WHERE consumed_at IS NULL AND invalidated_at IS NULL;

CREATE TABLE public.work_session_executions (
    run_id uuid PRIMARY KEY,
    turn_id uuid NOT NULL UNIQUE,
    session_id uuid NOT NULL,
    generation bigint NOT NULL,
    kind text NOT NULL,
    preview_ref uuid NOT NULL UNIQUE,
    attempt_id uuid UNIQUE,
    lease_id uuid,
    fencing_token bigint CHECK(fencing_token>0),
    bound_at timestamptz,
    started_at timestamptz,
    revoked_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK(isfinite(created_at)),
    FOREIGN KEY(session_id,preview_ref,generation,kind) REFERENCES public.work_session_previews(session_id,preview_ref,generation,kind),
    FOREIGN KEY(session_id,turn_id) REFERENCES public.work_session_turns(session_id,id) ON DELETE CASCADE,
    UNIQUE(session_id,run_id,generation),
    CHECK(num_nonnulls(attempt_id,lease_id,fencing_token,bound_at) IN (0,4)),
    CHECK(bound_at>=created_at AND isfinite(bound_at)),
    CHECK(started_at IS NULL OR (bound_at IS NOT NULL AND started_at>=bound_at AND isfinite(started_at))),
    CHECK(revoked_at>=created_at AND isfinite(revoked_at))
);
CREATE INDEX work_session_executions_by_root ON public.work_session_executions(session_id,generation,created_at);
CREATE INDEX work_session_executions_stopped ON public.work_session_executions(revoked_at,run_id) WHERE revoked_at IS NOT NULL;

CREATE FUNCTION public.work_fixed_members(sid uuid) RETURNS jsonb
LANGUAGE sql STABLE SET search_path=pg_catalog,public AS $$
    SELECT COALESCE(jsonb_agg(jsonb_build_object(
        'member_id',id,'user_id',user_id,'epoch',epoch,'version',version,'role',role
    ) ORDER BY user_id,epoch,id),'[]'::jsonb)
    FROM public.work_session_members WHERE session_id=sid AND status='active'
$$;

CREATE FUNCTION public.work_scope_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        PERFORM 1 FROM public.work_sessions s JOIN public.work_session_roots r ON r.session_id=s.id
            JOIN public.agents a ON a.id=s.agent_id
            JOIN public.runtime_native_bindings b ON b.agent_id=a.id AND b.operator_id=a.creator_id AND b.enabled
                AND b.generation=NEW.native_generation
            WHERE s.id=NEW.session_id AND s.reserved AND s.state='active' AND s.revision=1
            AND r.owner_id=s.owner_id AND r.root_context_id=s.root_context_id FOR UPDATE OF s FOR SHARE OF a,b;
        IF NOT FOUND OR NEW.state<>'gathering' OR NEW.generation<>1 OR NEW.closed_at IS NOT NULL
           OR NOT EXISTS(SELECT FROM public.work_mode WHERE singleton AND incarnation=NEW.incarnation)
           OR EXISTS(SELECT FROM public.work_session_members WHERE session_id=NEW.session_id)
           OR EXISTS(SELECT FROM public.work_session_turns WHERE session_id=NEW.session_id) THEN
            RAISE EXCEPTION 'session root must be new' USING ERRCODE='23514';
        END IF;
        RETURN NEW;
    END IF;
    IF TG_OP='DELETE' OR (NEW.session_id,NEW.incarnation,NEW.node_id,NEW.credential_id,NEW.worker_id,NEW.isolation_ref,
           NEW.allow_files,NEW.cost_cents,NEW.policy_version,NEW.native_generation,NEW.created_at) IS DISTINCT FROM
          (OLD.session_id,OLD.incarnation,OLD.node_id,OLD.credential_id,OLD.worker_id,OLD.isolation_ref,
           OLD.allow_files,OLD.cost_cents,OLD.policy_version,OLD.native_generation,OLD.created_at)
       OR OLD.closed_at IS NOT NULL AND (NEW.closed_at,NEW.state,NEW.session_sha256) IS DISTINCT FROM (OLD.closed_at,OLD.state,OLD.session_sha256)
       OR OLD.session_sha256 IS NOT NULL AND (NEW.session_sha256,NEW.channel) IS DISTINCT FROM (OLD.session_sha256,OLD.channel)
       OR NEW.generation NOT IN (OLD.generation,OLD.generation+1)
       OR NEW.generation<>OLD.generation AND pg_trigger_depth()=1
       OR NEW.sealed_at IS DISTINCT FROM OLD.sealed_at THEN
        RAISE EXCEPTION 'immutable session isolation' USING ERRCODE='23514';
    END IF;
    IF NEW.state<>OLD.state THEN
        IF OLD.state<>'gathering' OR NEW.closed_at IS NOT NULL
           OR EXISTS(SELECT FROM public.work_session_members WHERE session_id=NEW.session_id AND status IN ('invited','applied'))
           OR NOT EXISTS(SELECT FROM public.work_session_members WHERE session_id=NEW.session_id AND status='active') THEN
            RAISE EXCEPTION 'session cannot be sealed' USING ERRCODE='23514';
        END IF;
        NEW.sealed_at:=clock_timestamp();
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_scope_guard BEFORE INSERT OR UPDATE OR DELETE ON public.work_session_scopes
FOR EACH ROW EXECUTE FUNCTION public.work_scope_guard();

CREATE FUNCTION public.work_scope_member() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    scope public.work_session_scopes;
BEGIN
    IF TG_WHEN='AFTER' THEN
        UPDATE public.work_session_scopes SET generation=generation+1 WHERE session_id=NEW.session_id;
        IF FOUND THEN
            UPDATE public.work_sessions SET revision=revision+1,updated_at=clock_timestamp() WHERE id=NEW.session_id;
        END IF;
        RETURN NULL;
    END IF;
    IF NOT EXISTS(SELECT FROM public.work_session_scopes WHERE session_id=NEW.session_id) THEN RETURN NEW; END IF;
    PERFORM 1 FROM public.work_sessions WHERE id=NEW.session_id FOR NO KEY UPDATE;
    SELECT * INTO STRICT scope FROM public.work_session_scopes WHERE session_id=NEW.session_id FOR UPDATE;
    IF (scope.state='sealed' OR scope.closed_at IS NOT NULL) AND NEW.status<>'ended' THEN
        RAISE EXCEPTION 'fixed audience cannot expand' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_scope_member_guard BEFORE INSERT OR UPDATE ON public.work_session_members
FOR EACH ROW EXECUTE FUNCTION public.work_scope_member();
CREATE TRIGGER work_scope_member_generation AFTER INSERT OR UPDATE ON public.work_session_members
FOR EACH ROW EXECUTE FUNCTION public.work_scope_member();

CREATE FUNCTION public.work_scope_change() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF NEW.state='sealed' AND (NEW.state,NEW.generation) IS DISTINCT FROM (OLD.state,OLD.generation) THEN
        INSERT INTO public.work_fixed_audiences(session_id,generation,members)
            VALUES(NEW.session_id,NEW.generation,public.work_fixed_members(NEW.session_id));
    END IF;
    IF NEW.generation<>OLD.generation OR NEW.closed_at IS DISTINCT FROM OLD.closed_at THEN
        UPDATE public.work_session_previews SET invalidated_at=clock_timestamp()
            WHERE session_id=NEW.session_id AND consumed_at IS NULL AND invalidated_at IS NULL;
        UPDATE public.work_session_executions SET revoked_at=clock_timestamp()
            WHERE session_id=NEW.session_id AND revoked_at IS NULL
            AND EXISTS(SELECT FROM public.runs r WHERE r.id=run_id AND r.status='running');
        UPDATE public.work_session_proposals SET state='revoked',closed_at=clock_timestamp(),body=NULL
            WHERE session_id=NEW.session_id AND state='pending';
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER work_scope_change AFTER UPDATE ON public.work_session_scopes
FOR EACH ROW EXECUTE FUNCTION public.work_scope_change();

CREATE FUNCTION public.work_scope_archive() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF NEW.state='archived' AND OLD.state<>NEW.state THEN
        UPDATE public.work_session_scopes SET closed_at=clock_timestamp() WHERE session_id=NEW.id AND closed_at IS NULL;
    END IF;
    IF OLD.revision<>NEW.revision THEN
        UPDATE public.work_session_previews SET invalidated_at=clock_timestamp() WHERE session_id=NEW.id
            AND consumed_at IS NULL AND invalidated_at IS NULL AND revision<>NEW.revision;
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER work_scope_archive AFTER UPDATE OF state,revision ON public.work_sessions
FOR EACH ROW EXECUTE FUNCTION public.work_scope_archive();
CREATE TRIGGER work_scope_audience_evidence BEFORE UPDATE OR DELETE ON public.work_fixed_audiences
FOR EACH ROW EXECUTE FUNCTION public.work_session_protect();
CREATE TRIGGER work_scope_proposal_evidence BEFORE UPDATE OR DELETE ON public.work_session_proposal_scopes
FOR EACH ROW EXECUTE FUNCTION public.work_session_protect();

CREATE FUNCTION public.work_scope_proposal_check() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF EXISTS(SELECT FROM public.work_session_scopes WHERE session_id=NEW.session_id)
       AND NOT EXISTS(SELECT FROM public.work_session_proposal_scopes f
           JOIN public.work_session_scopes s ON s.session_id=f.session_id AND s.generation=f.generation
           WHERE f.proposal_id=NEW.id AND f.session_id=NEW.session_id AND s.state='sealed' AND s.closed_at IS NULL
             AND (f.kind='text' OR s.allow_files)) THEN
        RAISE EXCEPTION 'unbound session proposal' USING ERRCODE='23514';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER work_scope_proposal_check AFTER INSERT ON public.work_session_proposals
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.work_scope_proposal_check();

CREATE FUNCTION public.work_scope_proposal_close() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    UPDATE public.work_session_previews SET invalidated_at=clock_timestamp()
        WHERE session_id=NEW.session_id AND proposal_id=NEW.id AND consumed_at IS NULL AND invalidated_at IS NULL;
    RETURN NULL;
END;
$$;
CREATE TRIGGER work_scope_proposal_close AFTER UPDATE ON public.work_session_proposals
FOR EACH ROW WHEN (NEW.state NOT IN ('pending','adopted')) EXECUTE FUNCTION public.work_scope_proposal_close();

CREATE FUNCTION public.work_scope_preview_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_OP='DELETE' AND OLD.consumed_at IS NULL AND OLD.expires_at<=clock_timestamp() THEN RETURN OLD; END IF;
    IF TG_OP='DELETE' OR OLD.consumed_at IS NOT NULL OR OLD.invalidated_at IS NOT NULL
       OR (NEW.preview_ref,NEW.session_id,NEW.revision,NEW.generation,NEW.kind,NEW.proposal_id,
           NEW.origin_turn,NEW.audience_ref,NEW.binding,NEW.created_at,NEW.expires_at)
          IS DISTINCT FROM
          (OLD.preview_ref,OLD.session_id,OLD.revision,OLD.generation,OLD.kind,OLD.proposal_id,
           OLD.origin_turn,OLD.audience_ref,OLD.binding,OLD.created_at,OLD.expires_at)
       OR NEW.consumed_at IS NOT NULL AND (clock_timestamp()>=OLD.expires_at OR NOT EXISTS(
           SELECT FROM public.work_session_scopes x JOIN public.work_sessions s ON s.id=x.session_id
           WHERE x.session_id=NEW.session_id AND x.state='sealed' AND x.closed_at IS NULL
           AND x.generation=NEW.generation AND s.state='active' AND s.revision=NEW.revision)) THEN
        RAISE EXCEPTION 'invalid session preview' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_scope_preview_guard BEFORE UPDATE OR DELETE ON public.work_session_previews
FOR EACH ROW EXECUTE FUNCTION public.work_scope_preview_guard();

CREATE FUNCTION public.work_scope_execution_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        IF NOT EXISTS(SELECT FROM public.runs WHERE id=OLD.run_id) THEN RETURN OLD; END IF;
        RAISE EXCEPTION 'session execution required' USING ERRCODE='23514';
    END IF;
    IF TG_OP='INSERT' THEN
        IF NEW.attempt_id IS NOT NULL OR NEW.revoked_at IS NOT NULL OR NOT EXISTS(
            SELECT FROM public.work_session_turns t JOIN public.work_sessions s ON s.id=t.session_id
            JOIN public.work_session_scopes x ON x.session_id=s.id AND x.generation=NEW.generation
            JOIN public.work_session_previews v ON v.preview_ref=NEW.preview_ref
            JOIN public.work_fixed_audiences a ON a.session_id=s.id AND a.generation=x.generation
            JOIN public.runs r ON r.id=t.run_id
            WHERE t.session_id=NEW.session_id AND t.id=NEW.turn_id AND t.run_id=NEW.run_id
              AND v.session_id=s.id AND v.revision=s.revision AND v.consumed_at IS NOT NULL AND clock_timestamp()<v.expires_at
              AND v.origin_turn IS NOT DISTINCT FROM t.resend_of AND v.proposal_id IS NOT DISTINCT FROM t.proposal_id
              AND NOT t.legacy AND t.reference_id IS NULL AND s.owner_id=t.executor_id AND s.owner_id=r.user_id
              AND s.agent_id=r.agent_id AND s.state='active' AND x.state='sealed' AND x.closed_at IS NULL
              AND r.replay_of_run_id IS NULL AND r.connection_mode_snapshot='runtime' AND r.cost_cents=x.cost_cents
              AND jsonb_typeof(r.input->'message')='string' AND r.input-'message'='{}'::jsonb
              AND a.members=public.work_fixed_members(s.id)
              AND (v.kind<>'resend' OR EXISTS(
                  SELECT FROM public.work_session_executions e JOIN public.runs origin_run ON origin_run.id=e.run_id
                  WHERE e.turn_id=v.origin_turn AND e.session_id=s.id AND e.kind='direct' AND origin_run.input=r.input))
              AND (v.proposal_id IS NULL OR EXISTS(
                  SELECT FROM public.work_session_proposals p WHERE p.id=v.proposal_id AND p.state='adopted'
                  AND p.body=r.input->>'message' AND p.expires_at>clock_timestamp()))
        ) THEN
            RAISE EXCEPTION 'unauthorized session turn' USING ERRCODE='23514',CONSTRAINT='work_session_root_guard';
        END IF;
    ELSIF (NEW.run_id,NEW.turn_id,NEW.session_id,NEW.generation,NEW.kind,NEW.preview_ref,NEW.created_at)
            IS DISTINCT FROM (OLD.run_id,OLD.turn_id,OLD.session_id,OLD.generation,OLD.kind,OLD.preview_ref,OLD.created_at)
       OR OLD.revoked_at IS NOT NULL AND NEW IS DISTINCT FROM OLD
       OR OLD.attempt_id IS NOT NULL AND (NEW.attempt_id,NEW.bound_at) IS DISTINCT FROM (OLD.attempt_id,OLD.bound_at)
       OR OLD.started_at IS NOT NULL AND NEW.started_at IS DISTINCT FROM OLD.started_at
       OR NEW.fencing_token<OLD.fencing_token THEN
        RAISE EXCEPTION 'invalid session attempt transition' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_scope_execution_guard BEFORE INSERT OR UPDATE OR DELETE ON public.work_session_executions
FOR EACH ROW EXECUTE FUNCTION public.work_scope_execution_guard();

CREATE FUNCTION public.work_scope_turn_check() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_TABLE_NAME='work_session_turns' THEN
        IF NOT EXISTS(SELECT FROM public.work_session_scopes WHERE session_id=NEW.session_id) THEN RETURN NULL; END IF;
        IF EXISTS(SELECT FROM public.work_session_executions WHERE turn_id=NEW.id AND run_id=NEW.run_id AND session_id=NEW.session_id) THEN RETURN NULL; END IF;
    ELSIF NOT EXISTS(SELECT FROM public.work_session_executions WHERE run_id=NEW.parent_run_id)
       AND NOT EXISTS(SELECT FROM public.work_session_turns t JOIN public.work_session_scopes x ON x.session_id=t.session_id
            WHERE t.run_id=NEW.parent_run_id) THEN
        RETURN NULL;
    END IF;
    RAISE EXCEPTION 'protected root cannot be reused' USING ERRCODE='23514',CONSTRAINT='work_session_root_guard';
END;
$$;
CREATE CONSTRAINT TRIGGER work_scope_turn_check AFTER INSERT ON public.work_session_turns
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.work_scope_turn_check();
CREATE CONSTRAINT TRIGGER work_scope_child_check AFTER INSERT OR UPDATE ON public.run_delegations
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.work_scope_turn_check();

CREATE FUNCTION public.work_scope_fence() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    who uuid;
    files_only boolean:=false;
    restore boolean:=false;
BEGIN
    IF TG_TABLE_NAME='work_next_policies' THEN
        IF NEW.generation=OLD.generation OR NEW.feature NOT IN ('desk','snapshots','fresh_sessions','proposal_files') THEN RETURN NULL; END IF;
        files_only:=NEW.feature='proposal_files';
    ELSIF TG_TABLE_NAME='work_next_members' THEN
        IF TG_OP='UPDATE' AND NEW.generation=OLD.generation THEN RETURN NULL; END IF;
        who:=NEW.user_id;
        IF NOT NEW.enabled AND NOT EXISTS(SELECT FROM public.work_next_control WHERE singleton AND all_users) THEN
            UPDATE public.work_session_members m SET status='ended',ended_at=clock_timestamp(),
                version=version+1,token_digest=NULL,check_code=NULL
                WHERE m.user_id=who AND m.status<>'ended'
                AND EXISTS(SELECT FROM public.work_session_scopes WHERE session_id=m.session_id);
        END IF;
    ELSIF TG_TABLE_NAME='work_accounts' THEN
        IF (NEW.epoch,NEW.eligible,NEW.pilot,NEW.erased) IS NOT DISTINCT FROM (OLD.epoch,OLD.eligible,OLD.pilot,OLD.erased) THEN RETURN NULL; END IF;
        who:=NEW.user_id;
    ELSIF TG_TABLE_NAME='work_next_control' THEN
        IF OLD.generation=NEW.generation THEN RETURN NULL; END IF;
    ELSE
        restore:=OLD.incarnation<>NEW.incarnation OR NOT NEW.verified;
        IF (NEW.incarnation,NEW.ready,NEW.verified,NEW.mode,NEW.extensions->'sessions',NEW.pilot_users)
            IS NOT DISTINCT FROM (OLD.incarnation,OLD.ready,OLD.verified,OLD.mode,OLD.extensions->'sessions',OLD.pilot_users) THEN
            IF NEW.extensions->'files' IS NOT DISTINCT FROM OLD.extensions->'files' THEN RETURN NULL; END IF;
            files_only:=true;
        END IF;
    END IF;
    PERFORM 1 FROM public.work_session_scopes x JOIN public.work_sessions s ON s.id=x.session_id
        WHERE x.closed_at IS NULL AND (who IS NULL OR s.owner_id=who OR EXISTS(
            SELECT FROM public.work_session_members m WHERE m.session_id=x.session_id AND m.user_id=who AND m.status='active'))
        ORDER BY x.session_id FOR UPDATE OF x;
    IF restore THEN
        UPDATE public.work_session_scopes SET closed_at=clock_timestamp() WHERE closed_at IS NULL;
        RETURN NULL;
    END IF;
    UPDATE public.work_session_executions e SET revoked_at=clock_timestamp()
        FROM public.work_sessions s,public.runs r
        WHERE e.session_id=s.id AND e.revoked_at IS NULL AND r.id=e.run_id AND r.status='running'
        AND (NOT files_only OR e.kind='files') AND (who IS NULL OR s.owner_id=who OR EXISTS(
            SELECT FROM public.work_session_members m WHERE m.session_id=s.id AND m.user_id=who AND m.status='active'));
    UPDATE public.work_session_previews p SET invalidated_at=clock_timestamp()
        FROM public.work_sessions s WHERE p.session_id=s.id AND p.consumed_at IS NULL AND p.invalidated_at IS NULL
        AND (NOT files_only OR p.kind='files') AND (who IS NULL OR s.owner_id=who OR EXISTS(
            SELECT FROM public.work_session_members m WHERE m.session_id=s.id AND m.user_id=who AND m.status='active'));
    UPDATE public.work_session_proposals p SET state='revoked',body=NULL,closed_at=clock_timestamp()
        FROM public.work_session_proposal_scopes ps,public.work_sessions s
        WHERE p.id=ps.proposal_id AND p.session_id=s.id AND p.state='pending'
        AND (NOT files_only OR ps.kind='files') AND (who IS NULL OR s.owner_id=who OR EXISTS(
            SELECT FROM public.work_session_members m WHERE m.session_id=s.id AND m.user_id=who AND m.status='active'));
    RETURN NULL;
END;
$$;
CREATE TRIGGER work_scope_mode_fence AFTER UPDATE ON public.work_mode FOR EACH ROW EXECUTE FUNCTION public.work_scope_fence();
CREATE TRIGGER work_scope_control_fence AFTER UPDATE ON public.work_next_control FOR EACH ROW EXECUTE FUNCTION public.work_scope_fence();
CREATE TRIGGER work_scope_policy_fence AFTER UPDATE ON public.work_next_policies FOR EACH ROW EXECUTE FUNCTION public.work_scope_fence();
CREATE TRIGGER work_scope_member_fence AFTER INSERT OR UPDATE ON public.work_next_members FOR EACH ROW EXECUTE FUNCTION public.work_scope_fence();
CREATE TRIGGER work_scope_account_fence AFTER UPDATE OF eligible,pilot,erased,epoch ON public.work_accounts FOR EACH ROW EXECUTE FUNCTION public.work_scope_fence();

REVOKE ALL ON public.work_session_scopes,public.work_fixed_audiences,public.work_session_proposal_scopes,
    public.work_session_previews,public.work_session_executions FROM PUBLIC;
REVOKE ALL ON FUNCTION public.work_fixed_members(uuid),public.work_scope_guard(),public.work_scope_member(),
    public.work_scope_change(),public.work_scope_archive(),public.work_scope_proposal_check(),public.work_scope_proposal_close(),
    public.work_scope_preview_guard(),public.work_scope_execution_guard(),public.work_scope_turn_check(),public.work_scope_fence() FROM PUBLIC;
COMMIT;
