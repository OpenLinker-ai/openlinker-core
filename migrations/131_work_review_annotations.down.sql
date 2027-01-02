BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='60s';
SET LOCAL search_path=pg_catalog,public;
LOCK TABLE public.work_review_anchors,public.work_review_mappings IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT FROM public.work_review_anchors) OR EXISTS (SELECT FROM public.work_review_mappings) THEN
        RAISE EXCEPTION 'review anchor and mapping history require forward migration' USING ERRCODE='55000';
    END IF;
END
$$;
DROP TRIGGER work_review_clear_locations ON public.work_deliveries;
DROP TABLE public.work_review_mappings,public.work_review_anchors;
DROP FUNCTION public.work_review_mapping_guard(),public.work_review_anchor_guard(),public.work_review_clear_locations();
COMMIT;
