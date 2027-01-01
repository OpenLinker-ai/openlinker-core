BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='90s';
SET LOCAL search_path=pg_catalog,public;
LOCK TABLE public.work_mode,public.interaction_requests,public.interaction_receipt_control,
    public.interaction_receipts IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT FROM public.interaction_requests)
       OR EXISTS (SELECT FROM public.interaction_receipts)
       OR NOT EXISTS (SELECT FROM public.interaction_receipt_control c
            JOIN public.work_mode w USING(deployment) WHERE c.singleton AND w.singleton AND NOT c.drain_pending) THEN
        RAISE EXCEPTION 'cannot remove interaction receipt boundaries with live or historical requests' USING ERRCODE='55000';
    END IF;
END;
$$;
DROP TRIGGER interaction_advance_control ON public.work_mode;
DROP TRIGGER interaction_verify_receipt ON public.interaction_requests;
DROP TRIGGER interaction_capture_receipt ON public.interaction_requests;
DROP TRIGGER interaction_guard_request ON public.interaction_requests;
DROP TABLE public.interaction_receipts,public.interaction_receipt_control;
DROP FUNCTION public.interaction_advance_control(),public.interaction_guard_control(),public.interaction_verify_receipt(),public.interaction_capture_receipt(),
    public.interaction_guard_receipt(),public.interaction_guard_request();
DROP INDEX public.interaction_requests_waiting,public.interaction_request_actor_kind;
ALTER TABLE public.interaction_requests DROP CONSTRAINT interaction_request_answer_retention,
    ADD CONSTRAINT interaction_requests_check6 CHECK ((decision IS NOT DISTINCT FROM 'answer') = (answer IS NOT NULL));
COMMIT;
