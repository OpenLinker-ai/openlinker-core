BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='90s';
SET LOCAL search_path=pg_catalog,public;

CREATE TABLE public.runtime_artifact_sources (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    deployment uuid NOT NULL,
    incarnation bigint NOT NULL CHECK (incarnation>0),
    run_id uuid NOT NULL REFERENCES public.work_session_turns(run_id) ON DELETE CASCADE,
    attempt_id uuid NOT NULL,
    source_artifact_id text CHECK (char_length(source_artifact_id) BETWEEN 1 AND 200 AND
        source_artifact_id=btrim(source_artifact_id) AND source_artifact_id<>'default'),
    artifact_id uuid REFERENCES public.run_artifacts(id) ON DELETE CASCADE,
    name text NOT NULL CHECK (char_length(name) BETWEEN 1 AND 200),
    mode text NOT NULL CHECK (mode IN ('unverified','response','final_only','stream_only','both')),
    state text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending','incomplete','invalid_shape','too_large','conflict','ok')),
    reason text NOT NULL DEFAULT 'pending' CHECK (reason IN ('pending','incomplete','invalid_shape','too_large','conflict','ok',
        'unverified_source','missing_id','not_shared','missing_tail','source_changed')),
    revision bigint NOT NULL DEFAULT 1 CHECK (revision>0),
    expected_tail bigint CHECK (expected_tail>=0),
    projected_through bigint CHECK (projected_through>=0 AND projected_through=expected_tail),
    part_count bigint NOT NULL DEFAULT 0 CHECK (part_count>=0),
    stream_tail bigint CHECK (stream_tail>0 AND stream_tail<=expected_tail),
    digest bytea CHECK (octet_length(digest)=32),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (run_id,attempt_id) REFERENCES public.run_attempts(run_id,id) ON DELETE CASCADE,
    UNIQUE (deployment,run_id,attempt_id,source_artifact_id),
    CHECK ((state='ok')=(projected_through IS NOT NULL)),
    CHECK (state NOT IN ('pending','ok') OR expected_tail IS NULL OR
        (source_artifact_id IS NOT NULL AND artifact_id IS NOT NULL AND part_count>0 AND digest IS NOT NULL
        AND mode IN ('final_only','stream_only','both') AND (mode='final_only')=(stream_tail IS NULL))),
    CHECK (state<>'ok' OR expected_tail IS NOT NULL)
);
CREATE INDEX runtime_artifact_sources_attempt ON public.runtime_artifact_sources(run_id,attempt_id,id);
CREATE INDEX runtime_artifact_sources_original ON public.runtime_artifact_sources(artifact_id) WHERE artifact_id IS NOT NULL;
CREATE INDEX runtime_artifact_sources_pending ON public.runtime_artifact_sources(created_at,id)
    WHERE state='pending' AND expected_tail IS NOT NULL;

CREATE TABLE public.runtime_artifact_parts (
    source_id uuid NOT NULL REFERENCES public.runtime_artifact_sources(id) ON DELETE CASCADE,
    origin text NOT NULL CHECK (origin IN ('stream','final')),
    generation bigint NOT NULL DEFAULT 1 CHECK (generation>0),
    sequence bigint NOT NULL CHECK (sequence>0),
    event_id uuid UNIQUE REFERENCES public.run_events(id) ON DELETE CASCADE,
    append boolean NOT NULL,
    last_chunk boolean NOT NULL,
    digest bytea NOT NULL CHECK (octet_length(digest)=32),
    fingerprint bytea NOT NULL CHECK (octet_length(fingerprint)=32),
    reason text NOT NULL CHECK (reason IN ('ok','invalid_shape','too_large','conflict','missing_id','not_shared','missing_tail')),
    PRIMARY KEY (source_id,origin,generation,sequence),
    UNIQUE (source_id,origin,sequence),
    CHECK ((origin='stream')=(event_id IS NOT NULL)),
    CHECK (origin='stream' OR (generation=1 AND NOT append AND last_chunk))
);

CREATE TABLE public.runtime_artifact_publications (
    source_id uuid PRIMARY KEY REFERENCES public.runtime_artifact_sources(id) ON DELETE CASCADE,
    revision bigint NOT NULL CHECK (revision>0),
    body text NOT NULL,
    size_bytes integer NOT NULL CHECK (size_bytes BETWEEN 1 AND 4194304 AND size_bytes=octet_length(body)),
    digest bytea NOT NULL CHECK (digest=sha256(convert_to(body,'UTF8'))),
    published_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE public.runtime_artifact_corrections (
    source_id uuid PRIMARY KEY REFERENCES public.runtime_artifact_sources(id) ON DELETE CASCADE,
    revision bigint NOT NULL CHECK (revision>1),
    reason text NOT NULL CHECK (reason IN ('conflict','source_changed')),
    corrected_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE FUNCTION public.runtime_artifact_close(source uuid, cause text) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE changed bigint;
BEGIN
    UPDATE public.runtime_artifact_sources SET state='conflict',reason=cause,revision=revision+1,projected_through=NULL
    WHERE id=source AND state IN ('pending','ok') RETURNING revision INTO changed;
    IF FOUND THEN
        DELETE FROM public.runtime_artifact_publications WHERE source_id=source;
        INSERT INTO public.runtime_artifact_corrections(source_id,revision,reason) VALUES(source,changed,cause);
    END IF;
END;
$$;

CREATE FUNCTION public.runtime_artifact_revoke() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_TABLE_NAME='run_artifacts' THEN
        PERFORM public.runtime_artifact_close(id,'source_changed')
            FROM public.runtime_artifact_sources WHERE artifact_id=OLD.id AND state IN ('pending','ok') ORDER BY id;
    ELSIF TG_TABLE_NAME='work_mode' THEN
        PERFORM public.runtime_artifact_close(id,'source_changed') FROM public.runtime_artifact_sources
            WHERE state IN ('pending','ok') AND (deployment,incarnation) IS DISTINCT FROM (NEW.deployment,NEW.incarnation) ORDER BY id;
    ELSIF TG_TABLE_NAME='runtime_artifact_parts' THEN
        PERFORM public.runtime_artifact_close(id,'source_changed') FROM public.runtime_artifact_sources
            WHERE id=OLD.source_id AND (TG_OP='DELETE' OR expected_tail IS NOT NULL);
    ELSE
        UPDATE public.runtime_artifact_sources SET state='incomplete',reason='incomplete',expected_tail=NEW.final_client_event_seq
            WHERE run_id=NEW.run_id AND attempt_id=NEW.id AND state='pending';
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER runtime_artifact_changed AFTER UPDATE ON public.run_artifacts
FOR EACH ROW WHEN (OLD IS DISTINCT FROM NEW) EXECUTE FUNCTION public.runtime_artifact_revoke();
CREATE TRIGGER runtime_artifact_recovered AFTER UPDATE OF deployment,incarnation ON public.work_mode
FOR EACH ROW WHEN (OLD.deployment IS DISTINCT FROM NEW.deployment OR OLD.incarnation IS DISTINCT FROM NEW.incarnation)
EXECUTE FUNCTION public.runtime_artifact_revoke();
CREATE TRIGGER runtime_artifact_evidence_changed AFTER UPDATE OR DELETE ON public.runtime_artifact_parts
FOR EACH ROW EXECUTE FUNCTION public.runtime_artifact_revoke();
CREATE TRIGGER runtime_artifact_attempt_ended AFTER UPDATE OF finished_at,outcome ON public.run_attempts
FOR EACH ROW WHEN (NEW.finished_at IS NOT NULL AND NEW.outcome IS DISTINCT FROM 'success')
EXECUTE FUNCTION public.runtime_artifact_revoke();

REVOKE ALL ON TABLE public.runtime_artifact_sources,public.runtime_artifact_parts,
    public.runtime_artifact_publications,public.runtime_artifact_corrections FROM PUBLIC;
REVOKE ALL ON FUNCTION public.runtime_artifact_close(uuid,text),public.runtime_artifact_revoke() FROM PUBLIC;
COMMIT;
