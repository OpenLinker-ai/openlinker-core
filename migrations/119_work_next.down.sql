BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='90s';
SET LOCAL search_path=pg_catalog,public;
LOCK TABLE public.work_mode,public.work_next_control,public.work_next_policies,public.work_next_members,
    public.work_next_instances,public.work_next_operations,public.work_next_previews IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT FROM public.work_next_control WHERE initialized OR generation<>1)
        OR EXISTS (SELECT FROM public.work_next_policies WHERE generation<>1 OR mode<>'disabled')
        OR EXISTS (SELECT FROM public.work_next_members)
        OR EXISTS (SELECT FROM public.work_next_instances)
        OR EXISTS (SELECT FROM public.work_next_operations)
        OR EXISTS (SELECT FROM public.work_next_previews)
    THEN
        RAISE EXCEPTION 'collaboration policies, identities or receipts require forward migration';
    END IF;
END;
$$;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM public.work_next_metric_windows) OR EXISTS (SELECT 1 FROM public.work_next_metric_events) THEN
        RAISE EXCEPTION 'metric registrations or facts remain';
    END IF;
END;
$$;
DROP TRIGGER work_next_metric_remove ON public.work_items;
DROP TRIGGER work_next_metric_trim ON public.work_items;
DROP TABLE public.work_next_metric_events;
DROP TABLE public.work_next_metric_windows;
DROP FUNCTION public.work_next_metric_trim(),public.work_next_metric_discard(),public.work_next_metric_guard();
LOCK TABLE public.work_next_admin_changes IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS(SELECT FROM public.work_next_admin_changes) THEN
        RAISE EXCEPTION 'governance evidence requires forward migration' USING ERRCODE='55000';
    END IF;
END;
$$;
DROP TABLE public.work_next_admin_changes;
DROP FUNCTION public.work_next_admin_guard();
DROP TRIGGER work_next_account_fence ON public.work_accounts;
DROP TRIGGER work_next_mode_fence ON public.work_mode;
DROP TABLE public.work_next_previews,public.work_next_operations,public.work_next_instances,
    public.work_next_members,public.work_next_policies,public.work_next_control;
DROP FUNCTION public.work_next_advance(),public.work_next_fence();
COMMIT;
