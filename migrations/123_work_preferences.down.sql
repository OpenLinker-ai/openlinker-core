BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '90s';
SET LOCAL search_path = pg_catalog, public;
LOCK TABLE public.work_inbox_entries,public.work_next_policies,public.work_preference_policy,public.work_next_notices,
    public.work_next_reminders IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT FROM public.work_preference_policy WHERE version>1)
       OR EXISTS (SELECT FROM public.work_inbox_entries WHERE preference_policy>1 OR requested_until IS NOT NULL)
       OR EXISTS (SELECT FROM public.work_next_notices)
       OR EXISTS (SELECT FROM public.work_next_reminders) THEN
        RAISE EXCEPTION 'work preference history exists' USING ERRCODE='55000';
    END IF;
END
$$;
DROP TRIGGER work_preference_enable ON public.work_next_policies;
DROP FUNCTION public.work_preference_enable();
DROP TRIGGER work_preference_switch ON public.work_preference_policy;
DROP FUNCTION public.work_preference_switch();
DROP TRIGGER work_preference_insert ON public.work_inbox_entries;
DROP FUNCTION public.work_preference_insert();
DROP TABLE public.work_next_notices;
DROP TABLE public.work_next_reminders;
DROP INDEX public.work_inbox_entries_delayed;
ALTER TABLE public.work_inbox_entries DROP CONSTRAINT work_preference_snooze_check,
    DROP COLUMN requested_until, DROP COLUMN preference_policy;
DROP TABLE public.work_preference_policy;

COMMIT;
