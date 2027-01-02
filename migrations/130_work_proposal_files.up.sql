BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='90s';
SET LOCAL search_path=pg_catalog,public;

CREATE TABLE public.work_proposal_uploads (
    upload_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    session_id uuid NOT NULL,
    member_id uuid NOT NULL,
    user_id uuid NOT NULL,
    epoch bigint NOT NULL CHECK(epoch>0),
    generation bigint NOT NULL,
    purpose text NOT NULL DEFAULT 'session_input' CHECK(purpose='session_input'),
    policy_version bigint NOT NULL DEFAULT 1 CHECK(policy_version=1),
    media_type text NOT NULL CHECK(media_type IN ('text/plain','image/png')),
    size_bytes bigint NOT NULL CHECK(size_bytes BETWEEN 1 AND 10485760),
    digest text NOT NULL CHECK(digest ~ '^[0-9a-f]{64}$'),
    created_at timestamptz NOT NULL CHECK(isfinite(created_at)),
    expires_at timestamptz NOT NULL,
    revision bigint NOT NULL DEFAULT 1 CHECK(revision>0),
    state text NOT NULL DEFAULT 'uploading' CHECK(state IN ('uploading','ready','proposed','closed')),
    file_ref uuid UNIQUE,
    ready_at timestamptz,
    checked_until timestamptz,
    normalized_size bigint CHECK(normalized_size BETWEEN 1 AND 10485760),
    normalized_digest text CHECK(normalized_digest ~ '^[0-9a-f]{64}$'),
    source_removed_at timestamptz,
    source_removed_bytes bigint CHECK(source_removed_bytes BETWEEN 0 AND size_bytes),
    source_removed_chunks int CHECK(source_removed_chunks BETWEEN 0 AND 10),
    closed_at timestamptz,
    FOREIGN KEY(session_id,member_id,user_id,epoch) REFERENCES public.work_session_members(session_id,id,user_id,epoch),
    FOREIGN KEY(session_id,generation) REFERENCES public.work_fixed_audiences(session_id,generation),
    UNIQUE(upload_id,session_id,generation),
    UNIQUE(upload_id,file_ref,session_id,generation),
    CHECK(expires_at>created_at AND isfinite(expires_at)),
    CHECK(state<>'uploading' OR expires_at<=created_at+interval '30 minutes'),
    CHECK(state<>'ready' OR expires_at<=ready_at+interval '30 minutes'),
    CHECK(state<>'proposed' OR expires_at<=ready_at+interval '24 hours 30 minutes'),
    CHECK((state='closed')=(closed_at IS NOT NULL)),
    CHECK((state='uploading')=(source_removed_at IS NULL)),
    CHECK(num_nonnulls(source_removed_at,source_removed_bytes,source_removed_chunks) IN (0,3)),
    CHECK(num_nonnulls(file_ref,ready_at,checked_until,normalized_size,normalized_digest) IN (0,5)),
    CHECK(state NOT IN ('ready','proposed') OR file_ref IS NOT NULL),
    CHECK(ready_at IS NULL OR (ready_at>=created_at AND ready_at<created_at+interval '30 minutes'
        AND checked_until>ready_at AND checked_until<=ready_at+interval '8 days' AND source_removed_bytes=size_bytes)),
    CHECK(closed_at>=created_at AND isfinite(closed_at))
);
CREATE INDEX work_proposal_uploads_due ON public.work_proposal_uploads(expires_at,upload_id) WHERE state<>'closed';
CREATE INDEX work_proposal_uploads_root ON public.work_proposal_uploads(session_id,generation,member_id) WHERE state<>'closed';
CREATE INDEX work_proposal_uploads_by_user ON public.work_proposal_uploads(user_id,epoch,upload_id) WHERE state IN ('uploading','ready');

CREATE TABLE public.work_proposal_chunks (
    upload_id uuid NOT NULL REFERENCES public.work_proposal_uploads(upload_id),
    chunk_index integer NOT NULL CHECK(chunk_index BETWEEN 0 AND 9),
    content bytea NOT NULL CHECK(octet_length(content) BETWEEN 1 AND 1048576),
    digest text NOT NULL CHECK(digest=encode(sha256(content),'hex')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK(isfinite(created_at)),
    PRIMARY KEY(upload_id,chunk_index)
);

CREATE TABLE public.work_proposal_files (
    proposal_id uuid NOT NULL,
    session_id uuid NOT NULL,
    generation bigint NOT NULL,
    kind text NOT NULL DEFAULT 'files' CHECK(kind='files'),
    ordinal integer NOT NULL CHECK(ordinal BETWEEN 1 AND 3),
    upload_id uuid NOT NULL UNIQUE,
    file_ref uuid NOT NULL UNIQUE,
    media_type text NOT NULL CHECK(media_type IN ('text/plain','image/png')),
    size_bytes bigint NOT NULL CHECK(size_bytes BETWEEN 1 AND 10485760),
    digest text NOT NULL CHECK(digest ~ '^[0-9a-f]{64}$'),
    checked_until timestamptz NOT NULL CHECK(isfinite(checked_until)),
    PRIMARY KEY(proposal_id,ordinal),
    FOREIGN KEY(session_id,proposal_id,generation,kind) REFERENCES public.work_session_proposal_scopes(session_id,proposal_id,generation,kind),
    FOREIGN KEY(upload_id,file_ref,session_id,generation) REFERENCES public.work_proposal_uploads(upload_id,file_ref,session_id,generation)
);

CREATE TABLE public.work_material_uses (
    input_ref uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    session_id uuid NOT NULL,
    generation bigint NOT NULL,
    account_id uuid NOT NULL,
    epoch bigint NOT NULL CHECK(epoch>0),
    upload_id uuid,
    file_ref uuid,
    run_id uuid,
    ordinal integer CHECK(ordinal BETWEEN 0 AND 3),
    kind text NOT NULL CHECK(kind IN ('upload','input','copy')),
    purpose text NOT NULL DEFAULT 'session_input' CHECK(purpose='session_input'),
    policy_version bigint NOT NULL DEFAULT 1 CHECK(policy_version=1),
    media_type text NOT NULL CHECK(media_type IN ('text/plain','image/png')),
    charged_bytes bigint NOT NULL CHECK(charged_bytes BETWEEN 1 AND 10485760),
    digest text NOT NULL CHECK(digest ~ '^[0-9a-f]{64}$'),
    content bytea,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK(isfinite(created_at)),
    expires_at timestamptz NOT NULL,
    checked_until timestamptz,
    released_at timestamptz,
    removed_bytes bigint CHECK(removed_bytes BETWEEN 0 AND charged_bytes),
    FOREIGN KEY(session_id,generation) REFERENCES public.work_fixed_audiences(session_id,generation),
    FOREIGN KEY(upload_id,session_id,generation) REFERENCES public.work_proposal_uploads(upload_id,session_id,generation),
    FOREIGN KEY(upload_id,file_ref,session_id,generation) REFERENCES public.work_proposal_uploads(upload_id,file_ref,session_id,generation)
        DEFERRABLE INITIALLY DEFERRED,
    FOREIGN KEY(session_id,run_id,generation) REFERENCES public.work_session_executions(session_id,run_id,generation),
    UNIQUE(run_id,kind,ordinal),
    CHECK(expires_at>created_at AND isfinite(expires_at)),
    CHECK(checked_until>=expires_at AND isfinite(checked_until)),
    CHECK((kind='upload')=(run_id IS NULL) AND (kind='upload')=(ordinal IS NULL)),
    CHECK(kind='upload' AND upload_id IS NOT NULL OR
          kind='input' AND ordinal=0 AND media_type='text/plain' AND upload_id IS NULL AND file_ref IS NULL OR
          kind IN ('input','copy') AND ordinal>0 AND upload_id IS NOT NULL AND file_ref IS NOT NULL),
    CHECK(kind='upload' OR checked_until IS NOT NULL AND
          expires_at<=created_at+CASE WHEN kind='copy' THEN interval '7 days' ELSE interval '24 hours' END),
    CHECK((released_at IS NULL)=(removed_bytes IS NULL)),
    CHECK(released_at>=created_at AND isfinite(released_at)),
    CHECK(released_at IS NULL OR content IS NULL),
    CHECK(kind='upload' AND file_ref IS NULL OR released_at IS NOT NULL OR content IS NOT NULL),
    CHECK(content IS NULL OR (octet_length(content)=charged_bytes AND encode(sha256(content),'hex')=digest))
);
CREATE UNIQUE INDEX work_material_upload_unique ON public.work_material_uses(upload_id) WHERE kind='upload';
CREATE UNIQUE INDEX work_material_file_unique ON public.work_material_uses(file_ref,kind) WHERE file_ref IS NOT NULL;
CREATE INDEX work_material_uses_account ON public.work_material_uses(account_id) INCLUDE(charged_bytes) WHERE released_at IS NULL;
CREATE INDEX work_material_uses_scope ON public.work_material_uses(session_id,generation) WHERE released_at IS NULL;
CREATE INDEX work_material_uses_due ON public.work_material_uses(expires_at,input_ref) WHERE released_at IS NULL;
CREATE INDEX work_material_uses_sources ON public.work_material_uses(upload_id) WHERE released_at IS NULL;

CREATE TABLE public.work_input_claims (
    run_id uuid PRIMARY KEY REFERENCES public.work_session_executions(run_id),
    attempt_id uuid UNIQUE,
    lease_id uuid,
    fencing_token bigint CHECK(fencing_token>0),
    bound_at timestamptz,
    withheld_at timestamptz,
    verified_at timestamptz,
    CHECK(num_nonnulls(attempt_id,lease_id,fencing_token,bound_at) IN (0,4)),
    CHECK(isfinite(bound_at) AND isfinite(withheld_at) AND isfinite(verified_at)),
    CHECK(verified_at IS NULL OR (bound_at IS NOT NULL AND verified_at>=bound_at)),
    CHECK(withheld_at>=bound_at)
);
CREATE INDEX work_input_claims_waiting ON public.work_input_claims(run_id) WHERE verified_at IS NULL AND withheld_at IS NULL;

CREATE TABLE public.work_input_ranges (
    input_ref uuid NOT NULL REFERENCES public.work_material_uses(input_ref),
    attempt_id uuid NOT NULL REFERENCES public.work_input_claims(attempt_id),
    lease_id uuid NOT NULL,
    fencing_token bigint NOT NULL CHECK(fencing_token>0),
    byte_offset bigint NOT NULL CHECK(byte_offset BETWEEN 0 AND 9437184 AND byte_offset%1048576=0),
    byte_length integer NOT NULL CHECK(byte_length BETWEEN 1 AND 1048576),
    digest text NOT NULL CHECK(digest ~ '^[0-9a-f]{64}$'),
    authorized_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK(isfinite(authorized_at)),
    acknowledged_at timestamptz,
    PRIMARY KEY(input_ref,byte_offset),
    CHECK(isfinite(acknowledged_at) AND acknowledged_at>=authorized_at)
);
CREATE INDEX work_input_ranges_attempt ON public.work_input_ranges(attempt_id,authorized_at);
CREATE INDEX work_input_ranges_uncertain ON public.work_input_ranges(attempt_id) WHERE acknowledged_at IS NULL;

CREATE FUNCTION public.work_material_quota(actor uuid, cost bigint, replacing uuid) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    limits public.work_file_limits;
    counts bigint;
    bytes bigint;
    mine_count bigint;
    mine_bytes bigint;
BEGIN
    SELECT * INTO STRICT limits FROM public.work_file_limits WHERE singleton FOR UPDATE;
    SELECT count(*),coalesce(sum(charged_bytes),0),count(*) FILTER(WHERE account_id=actor),
        coalesce(sum(charged_bytes) FILTER(WHERE account_id=actor),0)
        INTO counts,bytes,mine_count,mine_bytes
        FROM public.work_material_uses WHERE released_at IS NULL AND input_ref IS DISTINCT FROM replacing;
    SELECT counts+count(*),bytes+coalesce(sum(reserved_bytes),0) INTO counts,bytes FROM public.work_file_erasure WHERE completed_at IS NULL;
    SELECT mine_count+count(*),mine_bytes+coalesce(sum(f.byte_size),0) INTO mine_count,mine_bytes
        FROM public.work_files f JOIN public.work_terms t ON t.id=f.lead_term WHERE f.released_at IS NULL AND t.user_id=actor;
    IF counts>=limits.deployment_objects OR bytes+cost>limits.deployment_bytes OR
       mine_count>=limits.account_objects OR mine_bytes+cost>limits.account_bytes THEN
        RAISE EXCEPTION 'material storage reservation unavailable' USING ERRCODE='P1162';
    END IF;
END;
$$;
CREATE FUNCTION public.work_material_legacy_quota() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    actor uuid;
BEGIN
    SELECT user_id INTO STRICT actor FROM public.work_terms WHERE id=NEW.lead_term AND item_id=NEW.item_id;
    PERFORM public.work_material_quota(actor,NEW.byte_size,NULL);
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_proposal_legacy_quota BEFORE INSERT ON public.work_files
FOR EACH ROW EXECUTE FUNCTION public.work_material_legacy_quota();

CREATE FUNCTION public.work_material_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_OP='DELETE' OR TG_OP='UPDATE' AND (
        OLD.released_at IS NOT NULL OR
        (NEW.input_ref,NEW.session_id,NEW.generation,NEW.account_id,NEW.epoch,NEW.upload_id,NEW.run_id,NEW.ordinal,NEW.kind,
         NEW.media_type,NEW.created_at) IS DISTINCT FROM
        (OLD.input_ref,OLD.session_id,OLD.generation,OLD.account_id,OLD.epoch,OLD.upload_id,OLD.run_id,OLD.ordinal,OLD.kind,
         OLD.media_type,OLD.created_at) OR
        (OLD.kind<>'upload' OR OLD.file_ref IS NOT NULL) AND
        (NEW.file_ref,NEW.digest,NEW.charged_bytes,NEW.checked_until) IS DISTINCT FROM
        (OLD.file_ref,OLD.digest,OLD.charged_bytes,OLD.checked_until) OR
        OLD.content IS NOT NULL AND NEW.released_at IS NULL AND NEW.content IS DISTINCT FROM OLD.content OR
        OLD.kind<>'upload' AND NEW.expires_at>OLD.expires_at OR
        NEW.released_at IS NOT NULL AND (NEW.removed_bytes IS DISTINCT FROM coalesce(octet_length(OLD.content),0) OR NEW.content IS NOT NULL)
    ) THEN
        RAISE EXCEPTION 'immutable material evidence' USING ERRCODE='23514';
    END IF;
    IF TG_OP='INSERT' THEN
        IF NEW.released_at IS NOT NULL OR NEW.expires_at<=clock_timestamp() OR NEW.kind='upload' AND NOT EXISTS(
            SELECT FROM public.work_proposal_uploads u WHERE u.upload_id=NEW.upload_id AND u.state='uploading'
            AND u.user_id=NEW.account_id AND u.epoch=NEW.epoch AND u.size_bytes=NEW.charged_bytes
            AND u.digest=NEW.digest AND u.media_type=NEW.media_type AND u.expires_at=NEW.expires_at
        ) OR NEW.kind<>'upload' AND NOT EXISTS(
            SELECT FROM public.work_session_executions e JOIN public.work_sessions s ON s.id=e.session_id
            JOIN public.work_session_turns t ON t.id=e.turn_id JOIN public.runs r ON r.id=e.run_id
            WHERE e.run_id=NEW.run_id AND e.kind='files' AND e.generation=NEW.generation AND e.revoked_at IS NULL
            AND s.id=NEW.session_id AND s.owner_id=NEW.account_id AND s.owner_epoch=NEW.epoch
            AND r.status='running' AND e.attempt_id IS NULL
            AND (NEW.ordinal=0 AND NEW.content=convert_to(r.input->>'message','UTF8') OR EXISTS(
                SELECT FROM public.work_proposal_files f WHERE f.proposal_id=t.proposal_id
                AND f.ordinal=NEW.ordinal AND f.file_ref=NEW.file_ref AND f.upload_id=NEW.upload_id
                AND f.media_type=NEW.media_type AND f.size_bytes=NEW.charged_bytes AND f.digest=NEW.digest AND f.checked_until=NEW.checked_until))
        ) THEN
            RAISE EXCEPTION 'invalid material origin' USING ERRCODE='23514';
        END IF;
        PERFORM public.work_material_quota(NEW.account_id,NEW.charged_bytes,NULL);
    ELSIF OLD.file_ref IS NULL AND NEW.file_ref IS NOT NULL THEN
        PERFORM public.work_material_quota(NEW.account_id,NEW.charged_bytes,OLD.input_ref);
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_material_guard BEFORE INSERT OR UPDATE OR DELETE ON public.work_material_uses
FOR EACH ROW EXECUTE FUNCTION public.work_material_guard();

CREATE FUNCTION public.work_proposal_upload_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    pieces integer;
    amount bigint;
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.state<>'uploading' OR NEW.revision<>1 OR NEW.file_ref IS NOT NULL OR NEW.expires_at<=clock_timestamp() OR NOT EXISTS(
            SELECT FROM public.work_session_scopes x JOIN public.work_session_members m ON m.session_id=x.session_id
            JOIN public.work_accounts a ON a.user_id=m.user_id AND a.epoch=m.epoch AND a.eligible AND NOT a.erased
            WHERE x.session_id=NEW.session_id AND x.generation=NEW.generation AND x.state='sealed' AND x.allow_files AND x.closed_at IS NULL
            AND m.id=NEW.member_id AND m.user_id=NEW.user_id AND m.epoch=NEW.epoch AND m.status='active' AND m.role='proposer'
            FOR UPDATE OF x
        ) THEN
            RAISE EXCEPTION 'invalid material reservation' USING ERRCODE='23514';
        END IF;
        RETURN NEW;
    END IF;
    IF TG_OP='DELETE' OR OLD.state='closed' OR NEW.revision<>OLD.revision+1 OR
       (NEW.upload_id,NEW.session_id,NEW.generation,NEW.member_id,NEW.user_id,NEW.epoch,NEW.media_type,NEW.size_bytes,NEW.digest,
        NEW.created_at,NEW.source_removed_at,NEW.source_removed_bytes,NEW.source_removed_chunks) IS DISTINCT FROM
       (OLD.upload_id,OLD.session_id,OLD.generation,OLD.member_id,OLD.user_id,OLD.epoch,OLD.media_type,OLD.size_bytes,OLD.digest,
        OLD.created_at,OLD.source_removed_at,OLD.source_removed_bytes,OLD.source_removed_chunks) OR
       NEW.state<>'closed' AND (clock_timestamp()>=OLD.expires_at OR NOT (
            OLD.state='uploading' AND NEW.state IN ('ready','uploading') OR OLD.state='ready' AND NEW.state='proposed')) OR
       NEW.state<>'ready' AND (NEW.file_ref,NEW.ready_at,NEW.checked_until,NEW.normalized_size,NEW.normalized_digest)
           IS DISTINCT FROM (OLD.file_ref,OLD.ready_at,OLD.checked_until,OLD.normalized_size,OLD.normalized_digest) OR
       NEW.state IN ('uploading','closed') AND NEW.expires_at<>OLD.expires_at THEN
        RAISE EXCEPTION 'invalid material transition' USING ERRCODE='23514';
    END IF;
    IF OLD.state='uploading' AND NEW.state<>'uploading' THEN
        SELECT count(*),coalesce(sum(octet_length(content)),0) INTO pieces,amount
            FROM public.work_proposal_chunks WHERE upload_id=NEW.upload_id;
        IF NEW.state='ready' AND (amount<>NEW.size_bytes OR pieces<>(amount+1048575)/1048576 OR
            (SELECT encode(sha256(string_agg(content,''::bytea ORDER BY chunk_index)),'hex') FROM public.work_proposal_chunks
                WHERE upload_id=NEW.upload_id) IS DISTINCT FROM NEW.digest OR
            NOT EXISTS(SELECT FROM public.work_material_uses WHERE upload_id=NEW.upload_id AND kind='upload'
                 AND released_at IS NULL AND file_ref=NEW.file_ref AND charged_bytes=NEW.normalized_size
                 AND digest=NEW.normalized_digest AND content IS NOT NULL AND checked_until=NEW.checked_until)
        ) THEN
            RAISE EXCEPTION 'unchecked material' USING ERRCODE='23514';
        END IF;
        DELETE FROM public.work_proposal_chunks WHERE upload_id=NEW.upload_id;
        NEW.source_removed_at:=clock_timestamp();
        NEW.source_removed_bytes:=amount;
        NEW.source_removed_chunks:=pieces;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_proposal_upload_guard BEFORE INSERT OR UPDATE OR DELETE ON public.work_proposal_uploads
FOR EACH ROW EXECUTE FUNCTION public.work_proposal_upload_guard();

CREATE FUNCTION public.work_proposal_charge() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        INSERT INTO public.work_material_uses(session_id,generation,account_id,epoch,upload_id,kind,media_type,charged_bytes,
            digest,created_at,expires_at) VALUES(NEW.session_id,NEW.generation,NEW.user_id,NEW.epoch,NEW.upload_id,'upload',NEW.media_type,
            NEW.size_bytes,NEW.digest,NEW.created_at,NEW.expires_at);
    ELSIF NEW.state='closed' THEN
        UPDATE public.work_material_uses SET released_at=clock_timestamp(),removed_bytes=coalesce(octet_length(content),0),content=NULL
            WHERE upload_id=NEW.upload_id AND kind='upload' AND released_at IS NULL;
        IF NOT FOUND THEN RAISE EXCEPTION 'material reservation missing' USING ERRCODE='23514'; END IF;
    ELSIF NEW.state IN ('ready','proposed') THEN
        UPDATE public.work_material_uses SET expires_at=NEW.expires_at WHERE upload_id=NEW.upload_id AND kind='upload' AND released_at IS NULL;
        IF NOT FOUND THEN RAISE EXCEPTION 'material reservation missing' USING ERRCODE='23514'; END IF;
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER work_proposal_charge AFTER INSERT OR UPDATE ON public.work_proposal_uploads
FOR EACH ROW EXECUTE FUNCTION public.work_proposal_charge();

CREATE FUNCTION public.work_proposal_chunk_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_OP='DELETE' AND pg_trigger_depth()>1 THEN RETURN OLD; END IF;
    IF TG_OP<>'INSERT' OR NOT EXISTS(
        SELECT FROM public.work_proposal_uploads WHERE upload_id=NEW.upload_id AND state='uploading' AND expires_at>clock_timestamp()
          AND octet_length(NEW.content)=least(1048576,size_bytes-NEW.chunk_index*1048576) FOR UPDATE
    ) THEN
        RAISE EXCEPTION 'invalid material range' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_proposal_chunk_guard BEFORE INSERT OR UPDATE OR DELETE ON public.work_proposal_chunks
FOR EACH ROW EXECUTE FUNCTION public.work_proposal_chunk_guard();

CREATE FUNCTION public.work_proposal_file_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_OP<>'INSERT' OR NOT EXISTS(
        SELECT FROM public.work_proposal_uploads u JOIN public.work_session_proposals p ON p.session_id=u.session_id
            AND p.member_id=u.member_id AND p.proposer_id=u.user_id AND p.epoch=u.epoch
        WHERE p.id=NEW.proposal_id AND p.state='pending' AND u.state='proposed' AND u.expires_at=p.expires_at
            AND u.upload_id=NEW.upload_id AND u.file_ref=NEW.file_ref AND u.media_type=NEW.media_type
            AND u.normalized_size=NEW.size_bytes AND u.normalized_digest=NEW.digest AND u.checked_until=NEW.checked_until
            AND u.checked_until>=u.expires_at
    ) THEN
        RAISE EXCEPTION 'invalid proposal source' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_proposal_file_guard BEFORE INSERT OR UPDATE OR DELETE ON public.work_proposal_files
FOR EACH ROW EXECUTE FUNCTION public.work_proposal_file_guard();

CREATE FUNCTION public.work_proposal_complete_check() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    count_files integer;
    last_index integer;
    total_raw bigint;
    total_normalized bigint;
BEGIN
    SELECT count(*),max(f.ordinal),sum(u.size_bytes),sum(f.size_bytes)
        INTO count_files,last_index,total_raw,total_normalized
        FROM public.work_proposal_files f JOIN public.work_proposal_uploads u USING(upload_id)
        WHERE f.proposal_id=NEW.proposal_id;
    IF count_files NOT BETWEEN 1 AND 3 OR count_files<>last_index OR total_raw>10485760 OR total_normalized>10485760 THEN
        RAISE EXCEPTION 'incomplete proposal selection' USING ERRCODE='23514';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER work_proposal_complete_check AFTER INSERT ON public.work_session_proposal_scopes
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.kind='files') EXECUTE FUNCTION public.work_proposal_complete_check();
CREATE CONSTRAINT TRIGGER work_proposal_file_check AFTER INSERT ON public.work_proposal_files
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.work_proposal_complete_check();

CREATE FUNCTION public.work_material_claim_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_OP='DELETE' OR TG_OP='INSERT' AND (
        num_nonnulls(NEW.bound_at,NEW.verified_at,NEW.withheld_at)>0
        OR NOT EXISTS(SELECT FROM public.work_session_executions WHERE run_id=NEW.run_id AND kind='files' AND attempt_id IS NULL))
       OR TG_OP='UPDATE' AND (
        OLD.withheld_at IS NOT NULL OR NEW.run_id<>OLD.run_id
        OR OLD.attempt_id IS NOT NULL AND (NEW.attempt_id,NEW.bound_at) IS DISTINCT FROM (OLD.attempt_id,OLD.bound_at)
        OR NEW.fencing_token<OLD.fencing_token OR OLD.verified_at IS NOT NULL AND NEW.verified_at IS DISTINCT FROM OLD.verified_at
        OR NEW.withheld_at IS NULL AND NOT EXISTS(
            SELECT FROM public.work_session_executions e WHERE e.run_id=NEW.run_id AND e.revoked_at IS NULL
                AND e.attempt_id=NEW.attempt_id AND e.lease_id=NEW.lease_id AND e.fencing_token=NEW.fencing_token)
       ) THEN
        RAISE EXCEPTION 'invalid readonly claim' USING ERRCODE='23514';
    END IF;
    IF NEW.verified_at IS NOT NULL AND OLD.verified_at IS NULL AND EXISTS(
        SELECT FROM public.work_material_uses u WHERE u.run_id=NEW.run_id AND u.kind='input' AND
           (u.released_at IS NOT NULL OR u.expires_at<=clock_timestamp() OR u.charged_bytes<>(
             SELECT coalesce(sum(r.byte_length),0) FROM public.work_input_ranges r
             WHERE r.input_ref=u.input_ref AND r.attempt_id=NEW.attempt_id AND r.acknowledged_at IS NOT NULL))
    ) THEN
        RAISE EXCEPTION 'unconfirmed input range' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_material_claim_guard BEFORE INSERT OR UPDATE OR DELETE ON public.work_input_claims
FOR EACH ROW EXECUTE FUNCTION public.work_material_claim_guard();

CREATE FUNCTION public.work_material_range_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    material public.work_material_uses;
BEGIN
    IF TG_OP='DELETE' OR TG_OP='UPDATE' AND (OLD.acknowledged_at IS NOT NULL OR NEW.acknowledged_at IS NULL OR
        (NEW.input_ref,NEW.attempt_id,NEW.lease_id,NEW.fencing_token,NEW.byte_offset,NEW.byte_length,NEW.digest,NEW.authorized_at)
        IS DISTINCT FROM
        (OLD.input_ref,OLD.attempt_id,OLD.lease_id,OLD.fencing_token,OLD.byte_offset,OLD.byte_length,OLD.digest,OLD.authorized_at)) THEN
        RAISE EXCEPTION 'immutable input range' USING ERRCODE='23514';
    END IF;
    SELECT u.* INTO material FROM public.work_material_uses u JOIN public.work_input_claims c ON c.run_id=u.run_id
        JOIN public.work_session_executions e ON e.run_id=u.run_id
        JOIN public.work_session_scopes x ON x.session_id=u.session_id AND x.generation=u.generation
        WHERE u.input_ref=NEW.input_ref AND u.kind='input' AND u.released_at IS NULL AND u.expires_at>clock_timestamp()
            AND c.attempt_id=NEW.attempt_id AND c.verified_at IS NULL AND c.withheld_at IS NULL
            AND e.revoked_at IS NULL AND e.started_at IS NOT NULL AND e.attempt_id=c.attempt_id AND x.closed_at IS NULL
            AND (TG_OP='UPDATE' OR c.lease_id=NEW.lease_id AND c.fencing_token=NEW.fencing_token)
            FOR UPDATE OF x,c;
    IF NOT FOUND OR NEW.byte_length<>least(1048576,material.charged_bytes-NEW.byte_offset)
       OR NEW.digest<>encode(sha256(substring(material.content FROM NEW.byte_offset::integer+1 FOR NEW.byte_length)),'hex')
       OR TG_OP='INSERT' AND (NEW.acknowledged_at IS NOT NULL OR EXISTS(
            SELECT FROM public.work_material_uses u WHERE u.run_id=material.run_id AND u.kind='input'
            AND u.ordinal<=material.ordinal AND (
                SELECT coalesce(sum(byte_length),0) FROM public.work_input_ranges r WHERE r.input_ref=u.input_ref
                AND r.attempt_id=NEW.attempt_id AND r.acknowledged_at IS NOT NULL
            )<>CASE WHEN u.ordinal=material.ordinal THEN NEW.byte_offset ELSE u.charged_bytes END
       )) THEN
        RAISE EXCEPTION 'input range not authorized' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_material_range_guard BEFORE INSERT OR UPDATE OR DELETE ON public.work_input_ranges
FOR EACH ROW EXECUTE FUNCTION public.work_material_range_guard();

CREATE FUNCTION public.work_proposal_adoption_check() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    amount integer;
BEGIN
    SELECT count(*) INTO amount FROM public.work_proposal_files f JOIN public.work_session_turns t
        ON t.proposal_id=f.proposal_id AND t.id=NEW.turn_id JOIN public.work_proposal_uploads u ON u.upload_id=f.upload_id
        WHERE u.state='closed';
    IF amount NOT BETWEEN 1 AND 3 OR
       NOT EXISTS(SELECT FROM public.work_input_claims WHERE run_id=NEW.run_id AND attempt_id IS NULL) OR
       (SELECT count(*) FROM public.work_material_uses WHERE run_id=NEW.run_id AND kind='input' AND released_at IS NULL)<>amount+1 OR
       (SELECT count(*) FROM public.work_material_uses WHERE run_id=NEW.run_id AND kind='copy' AND released_at IS NULL)<>amount THEN
        RAISE EXCEPTION 'incomplete material adoption' USING ERRCODE='23514';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER work_proposal_adoption_check AFTER INSERT ON public.work_session_executions
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.kind='files') EXECUTE FUNCTION public.work_proposal_adoption_check();

CREATE FUNCTION public.work_proposal_end() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    UPDATE public.work_proposal_uploads u SET state='closed',revision=u.revision+1,closed_at=clock_timestamp()
        FROM public.work_proposal_files f WHERE f.proposal_id=NEW.id AND f.upload_id=u.upload_id AND u.state='proposed';
    RETURN NULL;
END;
$$;
CREATE TRIGGER work_proposal_end AFTER UPDATE ON public.work_session_proposals
FOR EACH ROW WHEN (NEW.state NOT IN ('pending','adopted')) EXECUTE FUNCTION public.work_proposal_end();

CREATE FUNCTION public.work_material_end() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    rid uuid;
BEGIN
    IF TG_TABLE_NAME='runs' THEN
        rid:=NEW.id;
        IF NOT EXISTS(SELECT FROM public.work_input_claims WHERE run_id=rid) THEN RETURN NULL; END IF;
    ELSE
        rid:=NEW.run_id;
    END IF;
    UPDATE public.work_input_claims SET withheld_at=clock_timestamp() WHERE run_id=rid AND withheld_at IS NULL AND verified_at IS NULL;
    UPDATE public.work_material_uses SET released_at=clock_timestamp(),removed_bytes=octet_length(content),content=NULL
        WHERE run_id=rid AND kind='input' AND released_at IS NULL;
    RETURN NULL;
END;
$$;
CREATE TRIGGER work_material_terminal AFTER UPDATE OF status ON public.runs
FOR EACH ROW WHEN (OLD.status='running' AND NEW.status<>'running') EXECUTE FUNCTION public.work_material_end();
CREATE TRIGGER work_material_withhold AFTER UPDATE OF revoked_at ON public.work_session_executions
FOR EACH ROW WHEN (NEW.kind='files' AND NEW.revoked_at IS NOT NULL AND OLD.revoked_at IS NULL) EXECUTE FUNCTION public.work_material_end();

CREATE FUNCTION public.work_material_fence() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    sid uuid;
    who uuid;
    close_copies boolean:=false;
BEGIN
    IF TG_TABLE_NAME='work_session_scopes' THEN
        IF NEW.generation=OLD.generation AND NEW.closed_at IS NOT DISTINCT FROM OLD.closed_at THEN RETURN NULL; END IF;
        sid:=NEW.session_id;
        close_copies:=NEW.closed_at IS NOT NULL;
    ELSIF TG_TABLE_NAME='work_next_members' THEN
        IF TG_OP='UPDATE' AND NEW.generation=OLD.generation THEN RETURN NULL; END IF;
        who:=NEW.user_id;
    ELSIF TG_TABLE_NAME='work_accounts' THEN
        IF (NEW.epoch,NEW.pilot,NEW.eligible,NEW.erased) IS NOT DISTINCT FROM (OLD.epoch,OLD.pilot,OLD.eligible,OLD.erased) THEN RETURN NULL; END IF;
        who:=NEW.user_id;
        close_copies:=OLD.epoch<>NEW.epoch OR NOT NEW.eligible OR NEW.erased;
    ELSIF TG_TABLE_NAME='work_next_policies' THEN
        IF NEW.generation=OLD.generation OR NEW.feature NOT IN ('desk','snapshots','fresh_sessions','proposal_files') THEN RETURN NULL; END IF;
        close_copies:=NEW.mode='disabled';
    ELSIF TG_TABLE_NAME='work_next_control' THEN
        IF NEW.generation=OLD.generation THEN RETURN NULL; END IF;
    ELSE
        IF (NEW.incarnation,NEW.verified,NEW.mode,NEW.ready,NEW.extensions->'sessions',NEW.extensions->'files',NEW.pilot_users)
           IS NOT DISTINCT FROM (OLD.incarnation,OLD.verified,OLD.mode,OLD.ready,OLD.extensions->'sessions',OLD.extensions->'files',OLD.pilot_users) THEN
            RETURN NULL;
        END IF;
        close_copies:=NEW.incarnation<>OLD.incarnation OR NOT NEW.verified OR NEW.mode IN ('off','blocked');
    END IF;
    UPDATE public.work_proposal_uploads u SET state='closed',revision=u.revision+1,closed_at=clock_timestamp()
        FROM public.work_sessions s WHERE s.id=u.session_id AND u.state<>'closed'
        AND (sid IS NULL OR sid=s.id) AND (who IS NULL OR s.owner_id=who OR who=u.user_id OR EXISTS(
            SELECT FROM public.work_session_members m WHERE m.session_id=s.id AND m.user_id=who AND m.status='active'));
    IF close_copies THEN
        UPDATE public.work_material_uses c SET released_at=clock_timestamp(),removed_bytes=octet_length(content),content=NULL
            FROM public.work_proposal_uploads u WHERE c.kind='copy' AND c.released_at IS NULL AND u.upload_id=c.upload_id
              AND (sid IS NULL OR c.session_id=sid) AND (who IS NULL OR c.account_id=who OR u.user_id=who);
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER work_material_scope_fence AFTER UPDATE ON public.work_session_scopes
FOR EACH ROW EXECUTE FUNCTION public.work_material_fence();
CREATE TRIGGER work_material_mode_fence AFTER UPDATE ON public.work_mode
FOR EACH ROW EXECUTE FUNCTION public.work_material_fence();
CREATE TRIGGER work_material_account_fence AFTER UPDATE OF epoch,eligible,pilot,erased ON public.work_accounts
FOR EACH ROW EXECUTE FUNCTION public.work_material_fence();
CREATE TRIGGER work_material_member_fence AFTER INSERT OR UPDATE ON public.work_next_members
FOR EACH ROW EXECUTE FUNCTION public.work_material_fence();
CREATE TRIGGER work_material_control_fence AFTER UPDATE ON public.work_next_control
FOR EACH ROW EXECUTE FUNCTION public.work_material_fence();
CREATE TRIGGER work_material_policy_fence AFTER UPDATE ON public.work_next_policies
FOR EACH ROW EXECUTE FUNCTION public.work_material_fence();

REVOKE ALL ON public.work_proposal_uploads,public.work_proposal_chunks,public.work_proposal_files,
    public.work_material_uses,public.work_input_claims,public.work_input_ranges FROM PUBLIC;
REVOKE ALL ON FUNCTION public.work_material_quota(uuid,bigint,uuid),public.work_material_legacy_quota(),
    public.work_material_guard(),public.work_proposal_upload_guard(),public.work_proposal_charge(),
    public.work_proposal_chunk_guard(),public.work_proposal_file_guard(),public.work_proposal_complete_check(),
    public.work_material_claim_guard(),public.work_material_range_guard(),public.work_proposal_adoption_check(),
    public.work_proposal_end(),public.work_material_end(),public.work_material_fence() FROM PUBLIC;
COMMIT;
