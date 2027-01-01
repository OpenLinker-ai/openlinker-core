BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';
SET LOCAL search_path = pg_catalog, public;

CREATE TABLE public.work_file_limits (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    deployment_bytes bigint NOT NULL DEFAULT 4294967296 CHECK (deployment_bytes > 0),
    account_bytes bigint NOT NULL DEFAULT 134217728 CHECK (account_bytes > 0),
    item_bytes bigint NOT NULL DEFAULT 134217728 CHECK (item_bytes > 0),
    deployment_objects bigint NOT NULL DEFAULT 65536 CHECK (deployment_objects > 0),
    account_objects bigint NOT NULL DEFAULT 4096 CHECK (account_objects > 0),
    item_objects bigint NOT NULL DEFAULT 1024 CHECK (item_objects > 0)
);
INSERT INTO public.work_file_limits(singleton) VALUES (true);

CREATE TABLE public.work_file_erasure (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    locator uuid UNIQUE,
    reserved_bytes bigint NOT NULL CHECK (reserved_bytes BETWEEN 1 AND 10485760),
    next_at timestamptz NOT NULL,
    attempts bigint NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    requested_at timestamptz,
    completed_at timestamptz,
    removed_bytes bigint CHECK (removed_bytes BETWEEN 0 AND reserved_bytes),
    removed_chunks bigint CHECK (removed_chunks BETWEEN 0 AND 10),
    CHECK ((locator IS NULL) = (completed_at IS NOT NULL)),
    CHECK ((removed_bytes IS NULL) = (completed_at IS NULL)),
    CHECK ((removed_chunks IS NULL) = (completed_at IS NULL)),
    CHECK (completed_at IS NULL OR (requested_at IS NOT NULL AND completed_at >= requested_at))
);
CREATE INDEX work_file_erasure_due ON public.work_file_erasure(next_at,id) WHERE completed_at IS NULL;

CREATE TABLE public.work_files (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    item_id uuid NOT NULL,
    lead_term uuid NOT NULL,
    target_version bigint NOT NULL CHECK (target_version > 0),
    criterion_id text NOT NULL CHECK (char_length(criterion_id) BETWEEN 1 AND 128),
    name text NOT NULL CHECK (char_length(name) BETWEEN 1 AND 120 AND btrim(name) NOT IN ('','.','..')
        AND name !~ '[[:cntrl:]/]' AND strpos(name,chr(92))=0),
    media_type text NOT NULL CHECK (media_type IN ('text/plain','image/png')),
    byte_size bigint NOT NULL CHECK (byte_size BETWEEN 1 AND 10485760),
    sha256 text NOT NULL CHECK (sha256 ~ '^[a-f0-9]{64}$'),
    object_id uuid NOT NULL UNIQUE DEFAULT gen_random_uuid(),
    upload_generation bigint NOT NULL DEFAULT 1 CHECK (upload_generation > 0),
    version bigint NOT NULL DEFAULT 1 CHECK (version > 0),
    status text NOT NULL DEFAULT 'reserved' CHECK (status IN ('reserved','uploaded','scanning','ready','bound','canceled','rejected','expired')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    upload_until timestamptz NOT NULL,
    scan_until timestamptz,
    scanned_at timestamptz,
    ready_until timestamptz,
    expires_at timestamptz NOT NULL,
    closed_at timestamptz,
    scan_version bigint NOT NULL DEFAULT 0 CHECK (scan_version >= 0),
    scan_claim uuid,
    claim_until timestamptz,
    availability text NOT NULL DEFAULT 'pending' CHECK (availability IN ('pending','available','unknown','missing','revoked','expired')),
    availability_version bigint NOT NULL DEFAULT 1 CHECK (availability_version > 0),
    unavailable_at timestamptz,
    fact_order bigint,
    released_at timestamptz,
    UNIQUE(item_id,id,version,criterion_id),
    FOREIGN KEY(item_id,lead_term) REFERENCES public.work_terms(item_id,id) ON DELETE CASCADE,
    CHECK (created_at < upload_until AND upload_until <= LEAST(created_at+interval '1 hour',expires_at)),
    CHECK (scan_until IS NULL OR (scan_until > created_at AND scan_until <= LEAST(upload_until+interval '15 minutes',expires_at))),
    CHECK (status <> 'scanning' OR scan_until IS NOT NULL),
    CHECK ((claim_until IS NULL) = (scan_claim IS NULL)),
    CHECK (scan_claim IS NULL OR (status='scanning' AND claim_until <= scan_until)),
    CHECK ((scanned_at IS NULL) = (ready_until IS NULL)),
    CHECK ((scan_version=0) = (scanned_at IS NULL)),
    CHECK (scanned_at IS NULL OR (scan_until IS NOT NULL AND scanned_at < scan_until AND scanned_at < ready_until
        AND ready_until <= LEAST(scanned_at+interval '24 hours',expires_at))),
    CHECK (status NOT IN ('ready','bound') OR (scanned_at IS NOT NULL AND availability<>'pending')),
    CHECK (status NOT IN ('reserved','uploaded','scanning') OR (availability='pending' AND scanned_at IS NULL)),
    CHECK ((closed_at IS NOT NULL) = (status IN ('rejected','expired','canceled'))),
    CHECK ((unavailable_at IS NOT NULL) = (availability IN ('unknown','missing','revoked','expired'))),
    CHECK (released_at IS NULL OR closed_at IS NOT NULL OR availability IN ('missing','revoked','expired'))
);
CREATE INDEX work_files_pending ON public.work_files(item_id,target_version,lead_term,id) WHERE closed_at IS NULL AND status<>'bound';
CREATE INDEX work_files_lead ON public.work_files(lead_term,item_id) WHERE released_at IS NULL;
CREATE INDEX work_files_storage ON public.work_files(item_id,id) WHERE released_at IS NULL;
CREATE INDEX work_files_scan ON public.work_files(scan_until,id) WHERE status='scanning';
CREATE INDEX work_files_expiry ON public.work_files(expires_at,id) WHERE released_at IS NULL;
CREATE INDEX work_files_closed ON public.work_files(closed_at,id) WHERE closed_at IS NOT NULL;

CREATE TABLE public.work_file_chunks (
    object_id uuid NOT NULL REFERENCES public.work_file_erasure(locator),
    upload_generation bigint NOT NULL CHECK (upload_generation > 0),
    chunk_index bigint NOT NULL CHECK (chunk_index BETWEEN 0 AND 9),
    content bytea NOT NULL CHECK (octet_length(content) BETWEEN 1 AND 1048576),
    chunk_sha256 text GENERATED ALWAYS AS (encode(sha256(content),'hex')) STORED,
    PRIMARY KEY(object_id,upload_generation,chunk_index)
);
ALTER TABLE public.work_file_chunks ALTER COLUMN content SET STORAGE EXTERNAL;

CREATE TABLE public.work_delivery_files (
    item_id uuid NOT NULL,
    delivery_id uuid NOT NULL,
    file_id uuid PRIMARY KEY,
    version bigint NOT NULL,
    criterion_id text NOT NULL,
    ordinal bigint NOT NULL CHECK (ordinal BETWEEN 0 AND 4),
    UNIQUE(delivery_id,ordinal),
    FOREIGN KEY(item_id,delivery_id) REFERENCES public.work_deliveries(item_id,id) ON DELETE CASCADE,
    FOREIGN KEY(item_id,file_id,version,criterion_id) REFERENCES public.work_files(item_id,id,version,criterion_id) ON DELETE CASCADE
);
CREATE INDEX work_delivery_files_item ON public.work_delivery_files(item_id,delivery_id,file_id);

CREATE FUNCTION public.work_guard_file_requirements() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    rules jsonb:=NEW.extensions->'file_requirements';
    rule jsonb;
    seen text[]:='{}';
    total bigint:=0;
BEGIN
    IF NEW.cleared_at IS NOT NULL OR NEW.body_until<=clock_timestamp() THEN
        RETURN NEW;
    END IF;
    IF TG_OP='UPDATE' AND OLD.published_at IS NOT NULL AND rules IS DISTINCT FROM OLD.extensions->'file_requirements' THEN
        RAISE EXCEPTION 'published file requirements are immutable';
    END IF;
    IF rules IS NULL THEN RETURN NEW; END IF;
    IF jsonb_typeof(rules)<>'array' OR jsonb_array_length(rules)>5 THEN
        RAISE EXCEPTION 'invalid file requirements';
    END IF;
    FOR rule IN SELECT value FROM jsonb_array_elements(rules) LOOP
        IF jsonb_typeof(rule)<>'object' OR NOT (rule ?& ARRAY['criterion_id','min_count'])
            OR rule-ARRAY['criterion_id','min_count']<>'{}'::jsonb
            OR jsonb_typeof(rule->'criterion_id')<>'string' OR jsonb_typeof(rule->'min_count')<>'number'
            OR rule->>'min_count' !~ '^[1-5]$' OR rule->>'criterion_id'=ANY(seen)
            OR NOT EXISTS (SELECT 1 FROM jsonb_array_elements(NEW.brief->'criteria') k WHERE k->>'id'=rule->>'criterion_id')
        THEN RAISE EXCEPTION 'invalid file requirement'; END IF;
        total:=total+(rule->>'min_count')::bigint;
        seen:=array_append(seen,rule->>'criterion_id');
    END LOOP;
    IF total>5 THEN RAISE EXCEPTION 'too many file requirements'; END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER work_guard_file_requirements BEFORE INSERT OR UPDATE OF extensions ON public.work_items
FOR EACH ROW EXECUTE FUNCTION public.work_guard_file_requirements();

CREATE FUNCTION public.work_reserve_file() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    limits public.work_file_limits;
    actor uuid;
    total_bytes bigint;
    total_count bigint;
    item_bytes bigint;
    item_count bigint;
    actor_bytes bigint;
    actor_count bigint;
    target_bytes bigint;
    target_count bigint;
BEGIN
    IF NEW.status<>'reserved' OR NEW.version<>1 OR NEW.upload_generation<>1 OR NEW.scan_until IS NOT NULL
        OR NEW.availability_version<>1 OR NEW.fact_order IS NOT NULL
    THEN RAISE EXCEPTION 'file must be reserved before upload'; END IF;
    SELECT t.user_id INTO STRICT actor
    FROM public.work_items i JOIN public.work_terms t ON (t.item_id,t.id)=(i.id,NEW.lead_term)
        JOIN public.work_accounts a ON (a.user_id,a.epoch)=(t.user_id,t.epoch)
    WHERE i.id=NEW.item_id AND i.state='working' AND i.frozen_at IS NULL AND i.next_version=NEW.target_version
        AND t.slot='L' AND t.ended_at IS NULL AND a.eligible
        AND EXISTS (SELECT 1 FROM jsonb_array_elements(i.brief->'criteria') k WHERE k->>'id'=NEW.criterion_id)
    FOR UPDATE OF i;
    SELECT * INTO STRICT limits FROM public.work_file_limits WHERE singleton FOR UPDATE;
    SELECT coalesce(sum(reserved_bytes),0),count(*) INTO total_bytes,total_count
    FROM public.work_file_erasure WHERE completed_at IS NULL;
    SELECT coalesce(sum(f.byte_size) FILTER(WHERE f.item_id=NEW.item_id),0),
        count(*) FILTER(WHERE f.item_id=NEW.item_id),
        coalesce(sum(f.byte_size) FILTER(WHERE t.user_id=actor),0),
        count(*) FILTER(WHERE t.user_id=actor),
        coalesce(sum(f.byte_size) FILTER(WHERE f.item_id=NEW.item_id AND f.target_version=NEW.target_version AND f.closed_at IS NULL),0),
        count(*) FILTER(WHERE f.item_id=NEW.item_id AND f.target_version=NEW.target_version AND f.closed_at IS NULL)
    INTO item_bytes,item_count,actor_bytes,actor_count,target_bytes,target_count
    FROM public.work_files f JOIN public.work_terms t ON t.id=f.lead_term
    WHERE f.released_at IS NULL AND (f.item_id=NEW.item_id OR t.user_id=actor);
    IF target_count>=5 OR target_bytes+NEW.byte_size>26214400 THEN
        RAISE EXCEPTION 'file selection exceeds version limit' USING ERRCODE='P1161';
    END IF;
    IF total_bytes+NEW.byte_size>limits.deployment_bytes OR total_count>=limits.deployment_objects
        OR item_bytes+NEW.byte_size>limits.item_bytes OR item_count>=limits.item_objects
        OR actor_bytes+NEW.byte_size>limits.account_bytes OR actor_count>=limits.account_objects
    THEN RAISE EXCEPTION 'file storage reservation unavailable' USING ERRCODE='P1162'; END IF;
    INSERT INTO public.work_file_erasure(locator,reserved_bytes,next_at) VALUES (NEW.object_id,NEW.byte_size,NEW.upload_until);
    RETURN NEW;
END;
$$;

CREATE TRIGGER work_reserve_file BEFORE INSERT ON public.work_files
FOR EACH ROW EXECUTE FUNCTION public.work_reserve_file();

CREATE FUNCTION public.work_guard_file_chunk() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    f public.work_files;
BEGIN
    IF TG_OP='DELETE' THEN
        IF NOT EXISTS (SELECT 1 FROM public.work_file_erasure WHERE locator=OLD.object_id AND requested_at IS NOT NULL)
            OR EXISTS (SELECT 1 FROM public.work_files WHERE object_id=OLD.object_id
                AND closed_at IS NULL AND availability NOT IN ('missing','revoked','expired'))
        THEN RAISE EXCEPTION 'file content is still protected'; END IF;
        RETURN OLD;
    END IF;
    IF TG_OP='UPDATE' THEN RAISE EXCEPTION 'file content is immutable'; END IF;
    SELECT * INTO STRICT f FROM public.work_files WHERE object_id=NEW.object_id FOR UPDATE;
    IF f.status<>'reserved' OR f.upload_generation<>NEW.upload_generation OR f.upload_until<=clock_timestamp()
        OR NEW.chunk_index<0 OR NEW.chunk_index>9
        OR NEW.chunk_index<>(SELECT count(*) FROM public.work_file_chunks WHERE object_id=NEW.object_id)
        OR octet_length(NEW.content)<>least(1048576,f.byte_size-NEW.chunk_index*1048576)
    THEN RAISE EXCEPTION 'file chunk not admitted' USING ERRCODE='P1163'; END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_guard_file_chunk BEFORE INSERT OR UPDATE OR DELETE ON public.work_file_chunks
FOR EACH ROW EXECUTE FUNCTION public.work_guard_file_chunk();

CREATE FUNCTION public.work_guard_file_state() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    cutoff timestamptz;
    stamp timestamptz:=clock_timestamp();
BEGIN
    IF TG_OP='DELETE' THEN
        IF NOT (OLD.closed_at IS NOT NULL AND OLD.released_at IS NOT NULL) AND EXISTS(
            SELECT 1 FROM public.work_items i WHERE i.id=OLD.item_id AND i.cleared_at IS NULL
            AND (i.body_until IS NULL OR i.body_until>stamp)
        ) THEN RAISE EXCEPTION 'file evidence is still retained'; END IF;
        UPDATE public.work_file_erasure SET next_at=stamp,requested_at=coalesce(requested_at,stamp)
        WHERE locator=OLD.object_id AND requested_at IS NULL;
        RETURN OLD;
    END IF;
    IF (NEW.id,NEW.item_id,NEW.lead_term,NEW.target_version,NEW.criterion_id,NEW.name,NEW.media_type,NEW.byte_size,
        NEW.sha256,NEW.object_id,NEW.upload_generation,NEW.created_at,NEW.upload_until,NEW.expires_at)
        IS DISTINCT FROM
        (OLD.id,OLD.item_id,OLD.lead_term,OLD.target_version,OLD.criterion_id,OLD.name,OLD.media_type,OLD.byte_size,
        OLD.sha256,OLD.object_id,OLD.upload_generation,OLD.created_at,OLD.upload_until,OLD.expires_at)
    THEN RAISE EXCEPTION 'immutable file identity'; END IF;
    IF NEW.status<>OLD.status AND NOT (
        (OLD.status='reserved' AND NEW.status='uploaded') OR
        (OLD.status='uploaded' AND NEW.status='scanning') OR
        (OLD.status='scanning' AND NEW.status='ready') OR
        (OLD.status='ready' AND NEW.status='bound') OR
        (OLD.status IN ('reserved','uploaded','scanning','ready') AND NEW.status IN ('canceled','rejected','expired'))
    ) THEN RAISE EXCEPTION 'invalid file transition'; END IF;
    IF NEW.version<>OLD.version+(NEW.status<>OLD.status AND NEW.status<>'bound')::int
        OR (NEW.scan_until IS DISTINCT FROM OLD.scan_until AND NOT (OLD.status='uploaded' AND NEW.status='scanning'))
        OR ((NEW.scanned_at,NEW.ready_until,NEW.scan_version) IS DISTINCT FROM (OLD.scanned_at,OLD.ready_until,OLD.scan_version)
            AND NOT (OLD.status='scanning' AND NEW.status='ready'))
        OR (OLD.closed_at IS NOT NULL AND NEW.closed_at IS DISTINCT FROM OLD.closed_at)
        OR (NEW.released_at IS DISTINCT FROM OLD.released_at AND
            (OLD.released_at IS NOT NULL OR EXISTS (SELECT 1 FROM public.work_file_erasure WHERE locator=OLD.object_id)))
    THEN RAISE EXCEPTION 'immutable file version'; END IF;
    IF NEW.status='uploaded' AND OLD.status='reserved' THEN
        IF (
            SELECT count(*)<>(OLD.byte_size+1048575)/1048576 OR sum(octet_length(content))<>OLD.byte_size
            FROM public.work_file_chunks WHERE object_id=OLD.object_id AND upload_generation=OLD.upload_generation
        ) THEN RAISE EXCEPTION 'incomplete file upload'; END IF;
    END IF;
    IF NEW.status='scanning' AND OLD.status='uploaded' AND
        (NEW.scan_until>stamp+interval '15 minutes' OR NEW.scan_until<=stamp OR OLD.upload_until<=stamp)
    THEN RAISE EXCEPTION 'file upload expired' USING ERRCODE='P1163'; END IF;
    IF NEW.status='ready' AND OLD.status='scanning' AND (NEW.availability<>'available' OR NEW.scanned_at>stamp
        OR NEW.scan_version<>1 OR NEW.scanned_at<OLD.created_at OR OLD.scan_until<=stamp)
    THEN RAISE EXCEPTION 'invalid scanner verdict' USING ERRCODE='P1163'; END IF;
    IF NEW.status='bound' AND OLD.status='ready' AND
        (OLD.availability<>'available' OR NEW.availability<>'available' OR OLD.ready_until<=stamp OR OLD.expires_at<=stamp)
    THEN RAISE EXCEPTION 'file no longer ready' USING ERRCODE='P1163'; END IF;
    IF NEW.availability<>OLD.availability THEN
        IF NOT ((OLD.status='scanning' AND NEW.status='ready' AND NEW.availability='available') OR
            (OLD.status IN ('ready','bound') AND OLD.availability IN ('available','unknown')
             AND NEW.availability IN ('available','unknown','missing','revoked','expired')))
        THEN RAISE EXCEPTION 'invalid file availability transition'; END IF;
        NEW.availability_version:=OLD.availability_version+1;
        NEW.unavailable_at:=CASE WHEN NEW.availability='available' THEN NULL
            WHEN NEW.availability='expired' THEN OLD.expires_at ELSE stamp END;
        NEW.fact_order:=CASE WHEN NEW.availability IN ('missing','revoked') THEN pg_current_xact_id()::text::bigint
            WHEN NEW.availability='expired' THEN 0 ELSE NULL END;
        IF NEW.availability='expired' AND stamp<OLD.expires_at THEN
            RAISE EXCEPTION 'file has not expired';
        END IF;
    ELSIF (NEW.availability_version,NEW.unavailable_at,NEW.fact_order) IS DISTINCT FROM
        (OLD.availability_version,OLD.unavailable_at,OLD.fact_order)
    THEN RAISE EXCEPTION 'immutable availability observation'; END IF;
    IF NEW.released_at IS NULL AND (NEW.status<>OLD.status OR NEW.availability<>OLD.availability) THEN
        cutoff:=CASE WHEN NEW.closed_at IS NOT NULL OR NEW.availability IN ('missing','revoked','expired') THEN stamp
            WHEN NEW.status='bound' THEN NEW.expires_at WHEN NEW.status='ready' THEN NEW.ready_until
            WHEN NEW.status='scanning' THEN NEW.scan_until ELSE NEW.upload_until END;
        UPDATE public.work_file_erasure SET next_at=cutoff,
            requested_at=CASE WHEN cutoff<=stamp THEN coalesce(requested_at,stamp) ELSE requested_at END
        WHERE locator=NEW.object_id;
        IF NOT FOUND THEN RAISE EXCEPTION 'missing file storage reservation'; END IF;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER work_guard_file_state BEFORE UPDATE OR DELETE ON public.work_files
FOR EACH ROW EXECUTE FUNCTION public.work_guard_file_state();

CREATE FUNCTION public.work_check_file_binding() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    delivery public.work_deliveries;
    file_row public.work_files;
    header public.work_items;
    requirement jsonb;
    entries bigint;
    binding uuid;
BEGIN
    IF TG_TABLE_NAME='work_files' THEN
        SELECT * INTO file_row FROM public.work_files WHERE id=NEW.id;
        IF FOUND AND file_row.status='bound' AND NOT EXISTS (
            SELECT 1 FROM public.work_delivery_files WHERE file_id=file_row.id)
        THEN RAISE EXCEPTION 'bound file has no delivery'; END IF;
        RETURN NULL;
    ELSIF TG_TABLE_NAME='work_deliveries' THEN
        binding:=NEW.id;
    ELSE
        binding:=CASE WHEN TG_OP='DELETE' THEN OLD.delivery_id ELSE NEW.delivery_id END;
    END IF;
    SELECT * INTO delivery FROM public.work_deliveries WHERE id=binding;
    IF NOT FOUND THEN RETURN NULL; END IF;
    SELECT * INTO STRICT header FROM public.work_items WHERE id=delivery.item_id;
    IF header.cleared_at IS NOT NULL OR header.body_until<=clock_timestamp() THEN RETURN NULL; END IF;
    IF TG_TABLE_NAME='work_deliveries' AND TG_OP='UPDATE' THEN
        IF NEW.files IS DISTINCT FROM OLD.files THEN RAISE EXCEPTION 'immutable delivery file manifest'; END IF;
    END IF;
    FOR requirement IN SELECT value FROM jsonb_array_elements(header.extensions->'file_requirements') LOOP
        IF (SELECT count(*) FROM public.work_delivery_files
            WHERE delivery_id=binding AND criterion_id=requirement->>'criterion_id') < (requirement->>'min_count')::bigint
        THEN RAISE EXCEPTION 'file requirement not met'; END IF;
    END LOOP;
    SELECT count(*) INTO entries FROM public.work_delivery_files WHERE delivery_id=binding;
    IF entries>5 OR jsonb_array_length(coalesce(delivery.files,'[]'))<>entries THEN
        RAISE EXCEPTION 'file manifest count mismatch';
    END IF;
    IF entries=0 THEN RETURN NULL; END IF;
    IF (SELECT sum(f.byte_size) FROM public.work_delivery_files l JOIN public.work_files f ON f.id=l.file_id
        WHERE l.delivery_id=binding)>26214400 OR EXISTS (
        SELECT 1 FROM public.work_delivery_files l JOIN public.work_files f ON f.id=l.file_id
        CROSS JOIN LATERAL (SELECT delivery.files->(l.ordinal::int) AS entry) m
        WHERE l.delivery_id=binding AND (
            f.status<>'bound' OR f.target_version<>delivery.version OR f.lead_term<>delivery.lead_term
            OR f.expires_at<greatest(delivery.created_at+interval '168 hours',header.due_at+interval '24 hours')
            OR f.scanned_at>delivery.created_at OR f.ready_until<=delivery.created_at
            OR (m.entry->>'expires_at')::timestamptz IS DISTINCT FROM f.expires_at
            OR (m.entry-'expires_at') IS DISTINCT FROM jsonb_build_object('file_id',f.id,'version',f.version,
                'criterion_id',f.criterion_id,'name',f.name,'media_type',f.media_type,'size',f.byte_size,
                'sha256',f.sha256,'chunk_count',(f.byte_size+1048575)/1048576)
        )
    ) THEN RAISE EXCEPTION 'delivery file manifest mismatch'; END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER work_delivery_files_required AFTER INSERT OR UPDATE OF files ON public.work_deliveries
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.work_check_file_binding();
CREATE CONSTRAINT TRIGGER work_file_manifest_complete AFTER INSERT OR DELETE ON public.work_delivery_files
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.work_check_file_binding();
CREATE CONSTRAINT TRIGGER work_file_bound_once AFTER UPDATE OF status ON public.work_files
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.status='bound') EXECUTE FUNCTION public.work_check_file_binding();

CREATE FUNCTION public.work_guard_file_link() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_OP='UPDATE' OR EXISTS (SELECT 1 FROM public.work_items WHERE id=OLD.item_id AND cleared_at IS NULL
        AND (body_until IS NULL OR body_until>clock_timestamp()))
    THEN RAISE EXCEPTION 'immutable delivery file binding'; END IF;
    RETURN OLD;
END;
$$;
CREATE TRIGGER work_guard_file_link BEFORE UPDATE OR DELETE ON public.work_delivery_files
FOR EACH ROW EXECUTE FUNCTION public.work_guard_file_link();

REVOKE ALL ON public.work_files,public.work_delivery_files,public.work_file_chunks,public.work_file_erasure,public.work_file_limits FROM PUBLIC;
REVOKE ALL ON FUNCTION public.work_guard_file_requirements(),public.work_reserve_file(),public.work_guard_file_chunk(),
    public.work_guard_file_state(),public.work_check_file_binding(),public.work_guard_file_link() FROM PUBLIC;
COMMIT;
