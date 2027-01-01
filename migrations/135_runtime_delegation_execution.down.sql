BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='90s';
SET LOCAL search_path=pg_catalog,public;
LOCK TABLE public.runtime_delegation_authorizations,public.runtime_delegation_queue,public.runtime_delegation_batches,public.runtime_delegation_capacity,
    public.runtime_delegation_slots,public.runtime_delegation_waiters,public.runtime_delegation_events,public.runtime_delegation_joins IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS(SELECT FROM public.runtime_delegation_queue)
        OR EXISTS(SELECT FROM public.runtime_delegation_waiters)
        OR EXISTS(SELECT FROM public.runtime_delegation_batches)
        OR EXISTS(SELECT FROM public.runtime_delegation_capacity)
        OR EXISTS(SELECT FROM public.runtime_delegation_joins)
        OR EXISTS(SELECT FROM public.runtime_delegation_authorizations WHERE parent_run_id IS NOT NULL) THEN
        RAISE EXCEPTION 'runtime delegation execution history is present' USING ERRCODE='55000';
    END IF;
END $$;

DROP TRIGGER runtime_delegation_close_parent ON public.runs;
DROP FUNCTION public.runtime_delegation_close_parent();
DROP TRIGGER runtime_delegation_seal_group ON public.runtime_delegation_authorizations;
DROP FUNCTION public.runtime_delegation_seal_group();
DROP TRIGGER runtime_delegation_slot_changed ON public.runtime_delegation_slots;
DROP FUNCTION public.runtime_delegation_record_slot();
DROP TABLE public.runtime_delegation_joins;
DROP TABLE public.runtime_delegation_events;
DROP TABLE public.runtime_delegation_slots;
DROP TABLE public.runtime_delegation_capacity;
DROP TABLE public.runtime_delegation_waiters;
DROP TABLE public.runtime_delegation_batches;
DROP TABLE public.runtime_delegation_queue;

COMMIT;
