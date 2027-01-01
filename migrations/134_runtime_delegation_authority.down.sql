BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='90s';
SET LOCAL search_path=pg_catalog,public;
LOCK TABLE public.runtime_delegation_policy,public.runtime_delegation_pilots,public.runtime_delegation_targets,public.runtime_delegation_authorizations,
    public.runtime_delegation_approved_slots,public.runtime_delegation_operations IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF to_regclass('public.runtime_delegation_queue') IS NOT NULL
        OR EXISTS(SELECT FROM public.runtime_delegation_policy)
        OR EXISTS(SELECT FROM public.runtime_delegation_authorizations)
        OR EXISTS(SELECT FROM public.runtime_delegation_operations) THEN
        RAISE EXCEPTION 'runtime delegation authority is in use' USING ERRCODE='55000';
    END IF;
END $$;

DROP TRIGGER runtime_delegation_close_previous ON public.work_mode;
DROP FUNCTION public.runtime_delegation_close_previous();
DROP TABLE public.runtime_delegation_operations;
DROP TABLE public.runtime_delegation_approved_slots;
DROP TABLE public.runtime_delegation_authorizations;
DROP TABLE public.runtime_delegation_targets;
DROP TABLE public.runtime_delegation_pilots;
DROP TABLE public.runtime_delegation_policy;
DROP FUNCTION public.runtime_delegation_target_limit();
DROP FUNCTION public.runtime_delegation_generation();

COMMIT;
