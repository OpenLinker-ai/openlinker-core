BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';
LOCK TABLE public.work_metric_publications,public.work_metric_waits IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM public.work_metric_publications) THEN
        RAISE EXCEPTION 'collaboration metrics history requires forward migration';
    END IF;
END;
$$;
DROP TRIGGER work_metric_clear ON public.work_items;
DROP TRIGGER work_metric_pilot_exception ON public.work_accounts;
DROP TRIGGER work_metric_pilot_list ON public.work_mode;
DROP FUNCTION public.work_metric_clear(),public.work_metric_pilot_change();
DROP TABLE public.work_metric_waits,public.work_metric_publications;
ALTER TABLE public.work_inbox_state DROP COLUMN pilot_generation;

LOCK TABLE public.work_inbox_state,public.work_inbox_users,public.work_inbox_seats,
    public.work_inbox_entries,public.work_outbox,public.work_notices,public.work_archives,
    public.work_inbox_snapshots,public.work_inbox_segments,public.work_inbox_pages IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM public.work_inbox_users)
        OR EXISTS (SELECT 1 FROM public.work_inbox_seats)
        OR EXISTS (SELECT 1 FROM public.work_inbox_snapshots)
        OR EXISTS (SELECT 1 FROM public.work_inbox_state WHERE generation > 1)
    THEN RAISE EXCEPTION 'collaboration inbox history requires forward migration'; END IF;
END;
$$;
DROP TABLE public.work_inbox_pages,public.work_inbox_segments,public.work_inbox_snapshots,
    public.work_archives,public.work_notices,public.work_outbox,public.work_inbox_entries,
    public.work_inbox_seats,public.work_inbox_users,public.work_inbox_state;
COMMIT;
