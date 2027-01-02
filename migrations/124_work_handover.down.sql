BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '90s';
SET LOCAL search_path = pg_catalog, public;
LOCK TABLE public.work_terms,public.work_handover_fences IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT FROM public.work_handover_fences) THEN
        RAISE EXCEPTION 'work handover history exists' USING ERRCODE='55000';
    END IF;
END
$$;
DROP TRIGGER work_handover_fence_change ON public.work_terms;
DROP FUNCTION public.work_handover_fence_change();
DROP TABLE public.work_handover_fences;

COMMIT;
