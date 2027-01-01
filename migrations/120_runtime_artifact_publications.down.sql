BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='90s';
SET LOCAL search_path=pg_catalog,public;
LOCK TABLE public.work_mode,public.run_attempts,public.run_artifacts,public.runtime_artifact_sources,
    public.runtime_artifact_parts,public.runtime_artifact_publications,public.runtime_artifact_corrections
    IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT FROM public.runtime_artifact_sources)
        OR EXISTS (SELECT FROM public.runtime_artifact_parts)
        OR EXISTS (SELECT FROM public.runtime_artifact_publications)
        OR EXISTS (SELECT FROM public.runtime_artifact_corrections)
    THEN
        RAISE EXCEPTION 'runtime artifact evidence or publications remain';
    END IF;
END;
$$;
DROP TRIGGER runtime_artifact_attempt_ended ON public.run_attempts;
DROP TRIGGER runtime_artifact_evidence_changed ON public.runtime_artifact_parts;
DROP TRIGGER runtime_artifact_recovered ON public.work_mode;
DROP TRIGGER runtime_artifact_changed ON public.run_artifacts;
DROP FUNCTION public.runtime_artifact_revoke();
DROP FUNCTION public.runtime_artifact_close(uuid,text);
DROP TABLE public.runtime_artifact_corrections;
DROP TABLE public.runtime_artifact_publications;
DROP TABLE public.runtime_artifact_parts;
DROP TABLE public.runtime_artifact_sources;
COMMIT;
