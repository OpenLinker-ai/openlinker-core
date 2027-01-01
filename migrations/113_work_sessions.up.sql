BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='60s';
SET LOCAL search_path=pg_catalog,public;

CREATE TABLE public.work_sessions (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    owner_id uuid NOT NULL,
    owner_epoch bigint NOT NULL CHECK (owner_epoch>0),
    agent_id uuid NOT NULL,
    root_context_id text NOT NULL CHECK (char_length(root_context_id) BETWEEN 1 AND 200),
    reserved boolean NOT NULL,
    title text NOT NULL CHECK (char_length(title) BETWEEN 1 AND 120 AND btrim(title)<>''),
    state text NOT NULL DEFAULT 'active' CHECK (state IN ('active','archived')),
    revision bigint NOT NULL DEFAULT 1 CHECK (revision>0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (owner_id,agent_id,root_context_id),
    CHECK (NOT reserved OR root_context_id ~ '^work-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$')
);
CREATE UNIQUE INDEX work_sessions_exclusive ON public.work_sessions(owner_id,root_context_id) WHERE reserved;
CREATE INDEX work_sessions_mine ON public.work_sessions(owner_id,owner_epoch,updated_at DESC,id);

CREATE TABLE public.work_session_roots (
    owner_id uuid NOT NULL,
    root_context_id text NOT NULL,
    session_id uuid UNIQUE REFERENCES public.work_sessions(id) DEFERRABLE INITIALLY DEFERRED,
    PRIMARY KEY(owner_id,root_context_id)
);

CREATE TABLE public.work_session_members (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    session_id uuid NOT NULL REFERENCES public.work_sessions(id),
    user_id uuid,
    epoch bigint CHECK (epoch>0),
    role text NOT NULL CHECK (role IN ('observer','proposer')),
    status text NOT NULL DEFAULT 'invited' CHECK (status IN ('invited','applied','active','ended')),
    version bigint NOT NULL DEFAULT 1 CHECK (version BETWEEN 1 AND 4),
    invite_epoch bigint NOT NULL CHECK (invite_epoch>0),
    token_digest text UNIQUE,
    check_code text CHECK (check_code ~ '^[0-9]{6}$'),
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    applied_at timestamptz,
    confirmed_at timestamptz,
    ended_at timestamptz,
    ended_by uuid,
    UNIQUE(session_id,id),
    UNIQUE(session_id,id,user_id,epoch),
    CHECK (expires_at>created_at AND expires_at<=created_at+interval '168 hours'),
    CHECK ((user_id IS NULL)=(epoch IS NULL) AND (user_id IS NULL)=(applied_at IS NULL)),
    CHECK ((status='invited')=(token_digest IS NOT NULL)),
    CHECK ((status='applied')=(check_code IS NOT NULL)),
    CHECK ((status='ended')=(ended_at IS NOT NULL)),
    CHECK (status<>'invited' OR (version=1 AND user_id IS NULL)),
    CHECK (status<>'applied' OR (version=2 AND user_id IS NOT NULL)),
    CHECK (status<>'active' OR (version=3 AND user_id IS NOT NULL AND confirmed_at IS NOT NULL)),
    CHECK (confirmed_at IS NULL OR (applied_at IS NOT NULL AND applied_at<=confirmed_at AND confirmed_at<expires_at))
);
CREATE UNIQUE INDEX work_session_member_once ON public.work_session_members(session_id,user_id,epoch) WHERE status IN ('applied','active');
CREATE INDEX work_session_member_mine ON public.work_session_members(user_id,epoch,status,session_id);
CREATE INDEX work_session_member_due ON public.work_session_members(expires_at) WHERE status IN ('invited','applied');
CREATE INDEX work_session_member_active ON public.work_session_members(session_id,status,created_at);

CREATE TABLE public.work_session_proposals (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    session_id uuid NOT NULL REFERENCES public.work_sessions(id),
    member_id uuid NOT NULL,
    proposer_id uuid NOT NULL,
    epoch bigint NOT NULL CHECK (epoch>0),
    member_version bigint NOT NULL CHECK (member_version=3),
    version bigint NOT NULL DEFAULT 1 CHECK (version=1),
    body text,
    state text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending','adopted','withdrawn','expired','revoked')),
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    closed_at timestamptz,
    FOREIGN KEY(session_id,member_id,proposer_id,epoch) REFERENCES public.work_session_members(session_id,id,user_id,epoch),
    UNIQUE (session_id,id),
    UNIQUE (session_id,id,version,proposer_id),
    CHECK (expires_at>created_at AND expires_at<=created_at+interval '24 hours'),
    CHECK ((state='pending')=(closed_at IS NULL)),
    CHECK ((state IN ('pending','adopted'))=(body IS NOT NULL)),
    CHECK (body IS NULL OR (char_length(body) BETWEEN 1 AND 4000 AND btrim(body)<>''))
);
CREATE INDEX work_session_pending ON public.work_session_proposals(session_id,created_at,id) WHERE state='pending';
CREATE INDEX work_session_proposals_by_member ON public.work_session_proposals(member_id,created_at) WHERE state='pending';
CREATE INDEX work_session_proposals_due ON public.work_session_proposals(expires_at) WHERE state='pending';

CREATE TABLE public.work_session_turns (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    session_id uuid NOT NULL REFERENCES public.work_sessions(id),
    run_id uuid NOT NULL UNIQUE REFERENCES public.runs(id) ON DELETE CASCADE,
    executor_id uuid NOT NULL,
    proposer_id uuid,
    confirmer_id uuid,
    proposal_id uuid UNIQUE,
    proposal_version bigint,
    reference_id uuid,
    resend_of uuid,
    legacy boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(session_id,id),
    FOREIGN KEY(session_id,proposal_id,proposal_version,proposer_id) REFERENCES public.work_session_proposals(session_id,id,version,proposer_id),
    FOREIGN KEY(session_id,reference_id) REFERENCES public.work_session_proposals(session_id,id),
    FOREIGN KEY(session_id,resend_of) REFERENCES public.work_session_turns(session_id,id),
    CHECK ((proposal_id IS NULL)=(proposer_id IS NULL) AND (proposal_id IS NULL)=(confirmer_id IS NULL) AND (proposal_id IS NULL)=(proposal_version IS NULL)),
    CHECK (confirmer_id IS NULL OR (confirmer_id=executor_id AND proposer_id<>executor_id)),
    CHECK (num_nonnulls(proposal_id,reference_id,resend_of)<=1),
    CHECK (NOT legacy OR num_nonnulls(proposal_id,reference_id,resend_of)=0),
    CHECK (resend_of IS DISTINCT FROM id)
);
CREATE INDEX work_session_turns_latest ON public.work_session_turns(session_id,created_at DESC,id DESC);

CREATE TABLE public.work_session_streams (
    user_id uuid NOT NULL,
    epoch bigint NOT NULL CHECK(epoch>0),
    last_seq bigint NOT NULL CHECK(last_seq>0),
    lost_through bigint NOT NULL DEFAULT 0 CHECK(lost_through>=0 AND lost_through<=last_seq),
    PRIMARY KEY(user_id,epoch)
);
CREATE TABLE public.work_session_events (
    user_id uuid NOT NULL,
    epoch bigint NOT NULL,
    seq bigint NOT NULL CHECK(seq>0),
    session_id uuid NOT NULL REFERENCES public.work_sessions(id),
    member_id uuid,
    kind text NOT NULL CHECK(kind IN ('created','changed','joined','applied','proposed','turn','activity','finished')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(user_id,epoch,seq),
    FOREIGN KEY(user_id,epoch) REFERENCES public.work_session_streams(user_id,epoch),
    FOREIGN KEY(session_id,member_id) REFERENCES public.work_session_members(session_id,id)
);
CREATE INDEX work_session_events_scope ON public.work_session_events(user_id,epoch,session_id,seq);
CREATE INDEX work_session_events_due ON public.work_session_events(created_at);

CREATE FUNCTION public.work_session_reserve() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    spaces CONSTANT text := U&'\0009\000A\000B\000C\000D\0020\0085\00A0\1680\2000\2001\2002\2003\2004\2005\2006\2007\2008\2009\200A\2028\2029\202F\205F\3000';
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.reserved THEN
            INSERT INTO public.work_session_roots(owner_id,root_context_id,session_id)
                VALUES(NEW.owner_id,NEW.root_context_id,NEW.id);
            IF EXISTS (SELECT 1 FROM public.a2a_context_mappings
                       WHERE user_id=NEW.owner_id AND COALESCE(NULLIF(btrim(root_context_id,spaces),''),
                             btrim(protocol_context_id,spaces))=NEW.root_context_id) THEN
                RAISE EXCEPTION 'work session root already in use' USING ERRCODE='23514',CONSTRAINT='work_session_root_guard';
            END IF;
        END IF;
    ELSIF TG_OP='DELETE' OR
        (OLD.id,OLD.owner_id,OLD.owner_epoch,OLD.agent_id,OLD.root_context_id,OLD.reserved,OLD.created_at)
        IS DISTINCT FROM
        (NEW.id,NEW.owner_id,NEW.owner_epoch,NEW.agent_id,NEW.root_context_id,NEW.reserved,NEW.created_at) THEN
        RAISE EXCEPTION 'immutable work session identity' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_session_reserve BEFORE INSERT OR UPDATE OR DELETE ON public.work_sessions
FOR EACH ROW EXECUTE FUNCTION public.work_session_reserve();

CREATE FUNCTION public.work_session_protect() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_TABLE_NAME='work_session_turns' AND TG_OP='DELETE' THEN
        IF NOT EXISTS (SELECT FROM public.runs WHERE id=OLD.run_id) THEN RETURN OLD; END IF;
    END IF;
    RAISE EXCEPTION 'immutable work session evidence' USING ERRCODE='23514',CONSTRAINT='work_session_root_guard';
END;
$$;
CREATE TRIGGER work_session_root_immutable BEFORE UPDATE OR DELETE ON public.work_session_roots
FOR EACH ROW EXECUTE FUNCTION public.work_session_protect();
CREATE TRIGGER work_session_turn_immutable BEFORE UPDATE OR DELETE ON public.work_session_turns
FOR EACH ROW EXECUTE FUNCTION public.work_session_protect();

CREATE FUNCTION public.work_session_guard_member() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    own uuid;
BEGIN
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'immutable work session membership' USING ERRCODE='23514';
    END IF;
    SELECT owner_id INTO own FROM public.work_sessions WHERE id=NEW.session_id AND reserved;
    IF own IS NULL OR NEW.user_id=own
        OR (TG_OP='INSERT' AND NEW.status<>'invited')
        OR (TG_OP='UPDATE' AND (
            (OLD.id,OLD.role,OLD.session_id,OLD.invite_epoch,OLD.created_at,OLD.expires_at)
               IS DISTINCT FROM (NEW.id,NEW.role,NEW.session_id,NEW.invite_epoch,NEW.created_at,NEW.expires_at)
            OR NEW.version<>OLD.version+1
            OR OLD.status='ended'
            OR (OLD.status<>'invited' AND (OLD.user_id,OLD.epoch,OLD.applied_at) IS DISTINCT FROM (NEW.user_id,NEW.epoch,NEW.applied_at))
            OR (OLD.status='active' AND NEW.confirmed_at IS DISTINCT FROM OLD.confirmed_at)
            OR (NEW.status<>'ended' AND (clock_timestamp()>=NEW.expires_at OR
                NOT ((OLD.status='invited' AND NEW.status='applied') OR (OLD.status='applied' AND NEW.status='active'))))
        )) THEN
        RAISE EXCEPTION 'invalid work session membership transition' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_session_member_guard BEFORE INSERT OR UPDATE OR DELETE ON public.work_session_members
FOR EACH ROW EXECUTE FUNCTION public.work_session_guard_member();

CREATE FUNCTION public.work_session_guard_proposal() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_OP='DELETE' OR (TG_OP='INSERT' AND NEW.state<>'pending') OR
       (TG_OP='UPDATE' AND (
          (OLD.id,OLD.session_id,OLD.member_id,OLD.member_version,OLD.proposer_id,OLD.epoch,OLD.version)
            IS DISTINCT FROM (NEW.id,NEW.session_id,NEW.member_id,NEW.member_version,NEW.proposer_id,NEW.epoch,NEW.version)
          OR OLD.state<>'pending' OR NEW.created_at>OLD.created_at OR NEW.expires_at>OLD.expires_at
          OR (NEW.body IS NOT NULL AND NEW.body IS DISTINCT FROM OLD.body))) THEN
        RAISE EXCEPTION 'immutable work session proposal' USING ERRCODE='23514';
    END IF;
    IF (TG_OP='INSERT' OR NEW.state='adopted') AND NOT EXISTS (
        SELECT FROM public.work_session_members m
        JOIN public.work_accounts a ON a.user_id=m.user_id AND a.epoch=m.epoch AND a.eligible
        WHERE m.id=NEW.member_id AND m.session_id=NEW.session_id AND m.role='proposer'
          AND m.status='active' AND m.version=NEW.member_version AND clock_timestamp()<NEW.expires_at
    ) THEN
        RAISE EXCEPTION 'work session proposal no longer available' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_session_proposal_guard BEFORE INSERT OR UPDATE OR DELETE ON public.work_session_proposals
FOR EACH ROW EXECUTE FUNCTION public.work_session_guard_proposal();

CREATE FUNCTION public.work_session_map_root() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    spaces CONSTANT text := U&'\0009\000A\000B\000C\000D\0020\0085\00A0\1680\2000\2001\2002\2003\2004\2005\2006\2007\2008\2009\200A\2028\2029\202F\205F\3000';
    session_key text;
BEGIN
    IF TG_OP<>'INSERT' AND (
        EXISTS (SELECT FROM public.work_session_roots WHERE owner_id=OLD.user_id AND root_context_id=OLD.root_context_id AND session_id IS NOT NULL)
    ) THEN
        IF TG_OP='DELETE' AND NOT EXISTS (SELECT FROM public.runs WHERE id=OLD.run_id) THEN RETURN OLD; END IF;
        IF TG_OP='DELETE' OR
           (OLD.run_id,OLD.user_id,OLD.agent_id,OLD.root_context_id,OLD.protocol_context_id,OLD.parent_run_id,OLD.caller_agent_id,OLD.target_agent_id,OLD.source)
             IS DISTINCT FROM
           (NEW.run_id,NEW.user_id,NEW.agent_id,NEW.root_context_id,NEW.protocol_context_id,NEW.parent_run_id,NEW.caller_agent_id,NEW.target_agent_id,NEW.source) THEN
            RAISE EXCEPTION 'immutable work session mapping' USING ERRCODE='23514',CONSTRAINT='work_session_root_guard';
        END IF;
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    session_key:=COALESCE(NULLIF(btrim(NEW.root_context_id,spaces),''),btrim(NEW.protocol_context_id,spaces));
    IF session_key LIKE 'work-%' THEN
        INSERT INTO public.work_session_roots(owner_id,root_context_id)
            VALUES(NEW.user_id,session_key) ON CONFLICT DO NOTHING;
        IF session_key<>NEW.root_context_id AND EXISTS (
            SELECT FROM public.work_session_roots WHERE owner_id=NEW.user_id AND root_context_id=session_key AND session_id IS NOT NULL
        ) THEN
            RAISE EXCEPTION 'reserved work session key' USING ERRCODE='23514',CONSTRAINT='work_session_root_guard';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_session_map_root BEFORE INSERT OR UPDATE OR DELETE ON public.a2a_context_mappings
FOR EACH ROW EXECUTE FUNCTION public.work_session_map_root();

CREATE FUNCTION public.work_session_protect_delegation() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF EXISTS (SELECT FROM public.a2a_context_mappings m JOIN public.work_session_roots x
               ON x.owner_id=m.user_id AND x.root_context_id=m.root_context_id
               WHERE m.run_id IN (OLD.child_run_id,OLD.parent_run_id) AND x.session_id IS NOT NULL)
       AND EXISTS (SELECT FROM public.runs WHERE id=OLD.child_run_id)
       AND EXISTS (SELECT FROM public.runs WHERE id=OLD.parent_run_id) THEN
        RAISE EXCEPTION 'immutable work session delegation' USING ERRCODE='23514',CONSTRAINT='work_session_root_guard';
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_session_delegation_immutable BEFORE UPDATE OR DELETE ON public.run_delegations
FOR EACH ROW EXECUTE FUNCTION public.work_session_protect_delegation();

CREATE FUNCTION public.work_session_check_lineage() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    rid uuid;
    sid uuid;
    expected uuid;
    valid boolean;
    delegated boolean;
    blocked boolean;
    mapped public.a2a_context_mappings;
BEGIN
    IF TG_TABLE_NAME='run_delegations' THEN
        rid:=NEW.child_run_id;
        SELECT x.session_id INTO expected FROM public.a2a_context_mappings p
        JOIN public.work_session_roots x ON x.owner_id=p.user_id AND x.root_context_id=p.root_context_id
        WHERE p.run_id=NEW.parent_run_id;
    ELSIF TG_TABLE_NAME='work_session_turns' THEN
        rid:=NEW.run_id;
        SELECT id INTO expected FROM public.work_sessions WHERE id=NEW.session_id AND reserved;
    ELSE
        rid:=NEW.run_id;
    END IF;

    IF TG_TABLE_NAME='run_interaction_policies' THEN
        PERFORM 1 FROM public.runs WHERE id=rid FOR NO KEY UPDATE;
    END IF;
    SELECT * INTO mapped FROM public.a2a_context_mappings WHERE run_id=rid;
    IF mapped.root_context_id LIKE 'work-%' THEN
        PERFORM 1 FROM public.runs WHERE id=rid FOR NO KEY UPDATE;
    END IF;
    SELECT session_id INTO sid FROM public.work_session_roots
        WHERE owner_id=mapped.user_id AND root_context_id=mapped.root_context_id;
    IF expected IS NOT NULL AND sid IS DISTINCT FROM expected THEN
        RAISE EXCEPTION 'work session root mismatch' USING ERRCODE='23514',CONSTRAINT='work_session_root_guard';
    END IF;
    IF TG_TABLE_NAME='work_session_turns' THEN
        IF NOT EXISTS (
            SELECT FROM public.work_sessions s JOIN public.runs r ON r.id=rid
            WHERE s.id=NEW.session_id AND r.user_id=s.owner_id AND r.agent_id=s.agent_id
                AND NEW.executor_id=s.owner_id AND s.root_context_id=mapped.root_context_id
                AND mapped.user_id=s.owner_id AND mapped.agent_id=s.agent_id
                AND (NOT NEW.legacy OR NOT s.reserved)
                AND (NEW.legacy OR r.replay_of_run_id IS NULL)
        ) THEN
            RAISE EXCEPTION 'work session turn mismatch' USING ERRCODE='23514',CONSTRAINT='work_session_root_guard';
        END IF;
        IF NEW.proposal_id IS NOT NULL AND NOT EXISTS (
            SELECT FROM public.work_session_proposals p JOIN public.runs r ON r.id=rid
            WHERE p.id=NEW.proposal_id AND p.state='adopted' AND p.body=r.input->>'message'
              AND p.proposer_id=NEW.proposer_id AND p.version=NEW.proposal_version AND p.session_id=NEW.session_id
        ) THEN
            RAISE EXCEPTION 'work session adoption mismatch' USING ERRCODE='23514';
        END IF;
    END IF;
    IF sid IS NULL THEN RETURN NULL; END IF;

    WITH RECURSIVE ancestry AS (
        SELECT mapped.run_id AS run_id,ARRAY[mapped.run_id] AS path
        UNION ALL
        SELECT d.parent_run_id,p.path||d.parent_run_id
        FROM ancestry p
        JOIN public.run_delegations d ON d.child_run_id=p.run_id
        JOIN public.a2a_context_mappings m ON m.run_id=p.run_id
        JOIN public.runs r ON r.id=m.run_id AND r.user_id=m.user_id AND r.agent_id=m.agent_id
        JOIN public.runs parent ON parent.id=d.parent_run_id AND parent.agent_id=d.caller_agent_id
        WHERE m.user_id=mapped.user_id AND m.root_context_id=mapped.root_context_id AND r.replay_of_run_id IS NULL
          AND m.source='agent_delegation' AND m.parent_run_id=d.parent_run_id AND m.caller_agent_id=d.caller_agent_id
          AND parent.user_id=m.user_id AND (m.target_agent_id IS NULL OR m.target_agent_id=m.agent_id)
          AND NOT d.parent_run_id=ANY(p.path) AND cardinality(p.path)<=64
    )
    SELECT EXISTS (
        SELECT FROM ancestry p
        JOIN public.work_session_turns t ON t.run_id=p.run_id AND t.session_id=sid AND NOT t.legacy
        JOIN public.work_sessions s ON s.id=t.session_id AND s.reserved
        JOIN public.a2a_context_mappings m ON m.run_id=p.run_id AND m.root_context_id=s.root_context_id
        JOIN public.runs r ON r.id=m.run_id AND r.user_id=s.owner_id AND r.agent_id=s.agent_id
        WHERE t.executor_id=s.owner_id AND m.agent_id=s.agent_id AND m.user_id=s.owner_id
            AND m.source='a2a_protocol' AND m.parent_run_id IS NULL AND m.caller_agent_id IS NULL
            AND (m.target_agent_id IS NULL OR m.target_agent_id=m.agent_id)
            AND r.replay_of_run_id IS NULL AND NOT EXISTS (SELECT FROM public.run_delegations WHERE child_run_id=r.id)
    ) INTO valid;
    IF NOT valid THEN
        RAISE EXCEPTION 'work session requires a verified turn or descendant' USING ERRCODE='23514',CONSTRAINT='work_session_root_guard';
    END IF;
    delegated:=mapped.source='agent_delegation';
    IF delegated AND to_regclass('public.run_authorization_basis') IS NOT NULL THEN
        SELECT EXISTS(SELECT FROM public.run_authorization_basis WHERE run_id=rid AND basis='grant') INTO blocked;
        IF blocked THEN
            RAISE EXCEPTION 'work session cannot delegate an invitation' USING ERRCODE='23514',CONSTRAINT='work_session_root_guard';
        END IF;
    END IF;
    IF to_regclass('public.run_interaction_policies') IS NOT NULL THEN
        SELECT EXISTS(SELECT FROM public.run_interaction_policies WHERE run_id=rid AND can_wait) INTO blocked;
        IF blocked THEN
            RAISE EXCEPTION 'work session cannot accept private responses' USING ERRCODE='23514',CONSTRAINT='work_session_root_guard';
        END IF;
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER work_session_root_guard AFTER INSERT OR UPDATE ON public.a2a_context_mappings
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.work_session_check_lineage();
CREATE CONSTRAINT TRIGGER work_session_delegation_guard AFTER INSERT OR UPDATE ON public.run_delegations
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.work_session_check_lineage();
CREATE CONSTRAINT TRIGGER work_session_turn_guard AFTER INSERT ON public.work_session_turns
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.work_session_check_lineage();

DO $$
BEGIN
    IF to_regclass('public.run_interaction_policies') IS NOT NULL THEN
        CREATE CONSTRAINT TRIGGER work_session_interaction_guard AFTER INSERT ON public.run_interaction_policies
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.can_wait)
            EXECUTE FUNCTION public.work_session_check_lineage();
    END IF;
END;
$$;

CREATE FUNCTION public.work_session_private_root(uid uuid, root text) RETURNS boolean
LANGUAGE plpgsql STABLE SET search_path=pg_catalog,public AS $$
BEGIN
    IF to_regclass('public.workflow_private_children') IS NOT NULL THEN
        IF EXISTS(SELECT FROM public.workflow_private_children x
                  JOIN public.a2a_context_mappings m ON m.run_id=x.run_id
                  WHERE m.user_id=uid AND m.root_context_id=root) THEN RETURN true; END IF;
    END IF;
    IF to_regclass('public.run_interaction_policies') IS NULL THEN RETURN false; END IF;
    RETURN EXISTS(SELECT FROM public.a2a_context_mappings m
                  JOIN public.run_interaction_policies p ON p.run_id=m.run_id AND p.can_wait
                  WHERE m.user_id=uid AND m.root_context_id=root);
END;
$$;

CREATE FUNCTION public.work_session_account_end() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    UPDATE public.work_session_members m
        SET status='ended',version=version+1,token_digest=NULL,check_code=NULL,ended_at=clock_timestamp()
        WHERE m.status<>'ended' AND ((m.user_id=OLD.user_id AND m.epoch=OLD.epoch)
            OR EXISTS(SELECT FROM public.work_sessions s WHERE s.id=m.session_id AND s.owner_id=OLD.user_id AND s.owner_epoch=OLD.epoch));
    UPDATE public.work_session_proposals p
        SET state='revoked',closed_at=clock_timestamp(),body=NULL
        WHERE p.state='pending' AND ((p.proposer_id=OLD.user_id AND p.epoch=OLD.epoch)
            OR EXISTS(SELECT FROM public.work_sessions s WHERE s.id=p.session_id AND s.owner_id=OLD.user_id AND s.owner_epoch=OLD.epoch));
    RETURN NULL;
END;
$$;
CREATE TRIGGER work_session_account_end AFTER UPDATE ON public.work_accounts
FOR EACH ROW WHEN (OLD.eligible AND (NOT NEW.eligible OR OLD.epoch<>NEW.epoch))
EXECUTE FUNCTION public.work_session_account_end();

CREATE FUNCTION public.work_session_adopt_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF NOT EXISTS (SELECT FROM public.work_session_turns WHERE proposal_id=NEW.id AND session_id=NEW.session_id) THEN
        RAISE EXCEPTION 'work session adoption requires a turn' USING ERRCODE='23514';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER work_session_adoption_guard AFTER UPDATE ON public.work_session_proposals
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.state='adopted')
EXECUTE FUNCTION public.work_session_adopt_guard();

CREATE FUNCTION public.work_session_register_mapping() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    generation bigint;
    sid uuid;
BEGIN
    IF EXISTS(SELECT FROM public.work_session_turns WHERE run_id=NEW.run_id)
       OR NOT EXISTS(SELECT FROM public.work_mode WHERE singleton AND ready AND verified
            AND mode='on' AND extensions->>'sessions'='on') THEN
        RETURN NULL;
    END IF;
    IF NOT EXISTS (SELECT FROM public.a2a_context_mappings m
                   WHERE m.run_id=NEW.run_id AND m.user_id=NEW.user_id AND m.agent_id=NEW.agent_id AND m.root_context_id=NEW.root_context_id)
       OR public.work_session_private_root(NEW.user_id,NEW.root_context_id) THEN
        RETURN NULL;
    END IF;
    SELECT a.epoch INTO generation FROM public.work_accounts a
        JOIN public.runs r ON r.id=NEW.run_id AND r.user_id=a.user_id AND r.agent_id=NEW.agent_id
        WHERE a.user_id=NEW.user_id AND a.eligible;
    IF generation IS NULL THEN RETURN NULL; END IF;
    IF EXISTS (SELECT FROM public.work_session_roots x JOIN public.work_sessions s ON s.id=x.session_id
               WHERE x.owner_id=NEW.user_id AND x.root_context_id=NEW.root_context_id AND s.agent_id=NEW.agent_id) THEN
        RETURN NULL;
    END IF;
    INSERT INTO public.work_sessions(owner_id,owner_epoch,agent_id,root_context_id,reserved,title)
        VALUES(NEW.user_id,generation,NEW.agent_id,NEW.root_context_id,false,'Conversation')
        ON CONFLICT(owner_id,agent_id,root_context_id) DO UPDATE SET updated_at=clock_timestamp()
        WHERE NOT work_sessions.reserved AND work_sessions.owner_epoch=generation
        RETURNING id INTO sid;
    IF sid IS NOT NULL THEN
        INSERT INTO public.work_session_turns(session_id,run_id,executor_id,legacy)
            VALUES(sid,NEW.run_id,NEW.user_id,true);
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER work_session_register_mapping AFTER INSERT ON public.a2a_context_mappings
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.work_session_register_mapping();

CREATE FUNCTION public.work_session_publish(sid uuid, action text, owner_only boolean) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    recipient record;
    number bigint;
BEGIN
    IF NOT EXISTS (SELECT FROM public.work_mode WHERE singleton AND ready AND verified
        AND mode IN ('on','drain') AND extensions->>'sessions' IN ('on','finishing')) THEN RETURN; END IF;
    FOR recipient IN
        SELECT viewer.uid,viewer.generation,viewer.member_id FROM (
            SELECT s.owner_id AS uid,s.owner_epoch AS generation,NULL::uuid AS member_id
                FROM public.work_sessions s WHERE s.id=sid
            UNION ALL
            SELECT m.user_id,m.epoch,m.id FROM public.work_session_members m
                JOIN public.work_sessions s ON s.id=m.session_id AND s.reserved
                JOIN public.work_accounts o ON o.user_id=s.owner_id AND o.epoch=s.owner_epoch AND o.eligible
                WHERE NOT owner_only AND m.session_id=sid AND m.status='active'
        ) AS viewer JOIN public.work_accounts a ON a.user_id=viewer.uid AND a.epoch=viewer.generation AND a.eligible
        ORDER BY viewer.uid
    LOOP
        INSERT INTO public.work_session_streams(user_id,epoch,last_seq)
            VALUES(recipient.uid,recipient.generation,1)
            ON CONFLICT(user_id,epoch) DO UPDATE SET last_seq=work_session_streams.last_seq+1
            RETURNING last_seq INTO number;
        INSERT INTO public.work_session_events(user_id,epoch,seq,session_id,member_id,kind)
            VALUES(recipient.uid,recipient.generation,number,sid,recipient.member_id,action);
    END LOOP;
END;
$$;

CREATE FUNCTION public.work_session_emit() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    sid uuid;
BEGIN
    IF TG_TABLE_NAME='work_session_turns' THEN
        PERFORM public.work_session_publish(NEW.session_id,'turn',false);
    ELSIF TG_TABLE_NAME='runs' THEN
        SELECT session_id INTO sid FROM public.work_session_turns WHERE run_id=NEW.id;
        IF sid IS NOT NULL THEN PERFORM public.work_session_publish(sid,'finished',false); END IF;
    ELSE
        SELECT session_id INTO sid FROM public.work_session_turns WHERE run_id=NEW.run_id;
        IF sid IS NOT NULL THEN PERFORM public.work_session_publish(sid,'activity',false); END IF;
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER work_session_turn_event AFTER INSERT ON public.work_session_turns
FOR EACH ROW EXECUTE FUNCTION public.work_session_emit();
CREATE TRIGGER work_session_run_event AFTER UPDATE OF status ON public.runs
FOR EACH ROW WHEN (OLD.status IS DISTINCT FROM NEW.status AND NEW.status<>'running')
EXECUTE FUNCTION public.work_session_emit();
CREATE TRIGGER work_session_activity_event AFTER INSERT ON public.run_events
FOR EACH ROW WHEN (NEW.event_type IN ('run.message.delta','run.progress.changed','run.status.changed','run.tool.delta','run.child.created','run.child.completed','run.interaction.requested','run.interaction.answered','run.interaction.closed','run.interaction.delivered'))
EXECUTE FUNCTION public.work_session_emit();

REVOKE ALL ON FUNCTION public.work_session_reserve(),public.work_session_protect(),public.work_session_guard_member(),
    public.work_session_guard_proposal(),public.work_session_map_root(),public.work_session_protect_delegation(),
    public.work_session_private_root(uuid,text),public.work_session_account_end(),
    public.work_session_check_lineage(),public.work_session_adopt_guard(),public.work_session_register_mapping(),
    public.work_session_publish(uuid,text,boolean),public.work_session_emit() FROM PUBLIC;
REVOKE INSERT,UPDATE,DELETE ON public.work_sessions,public.work_session_roots,public.work_session_members,
    public.work_session_proposals,public.work_session_turns,public.work_session_streams,public.work_session_events FROM PUBLIC;
COMMIT;
