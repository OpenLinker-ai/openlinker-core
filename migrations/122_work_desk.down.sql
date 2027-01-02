BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '90s';
SET LOCAL search_path = pg_catalog, public;
LOCK TABLE public.work_inbox_entries,public.work_desk_occurrences,public.work_desk_changes,public.work_desk_preferences,
    public.work_desk_refs,public.work_desk_page_sessions,public.work_desk_pages IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT FROM public.work_desk_occurrences)
       OR EXISTS (SELECT FROM public.work_desk_changes)
       OR EXISTS (SELECT FROM public.work_desk_preferences)
       OR EXISTS (SELECT FROM public.work_desk_refs)
       OR EXISTS (SELECT FROM public.work_desk_page_sessions) THEN
        RAISE EXCEPTION 'work desk history exists' USING ERRCODE='55000';
    END IF;
END
$$;
DROP TRIGGER work_desk_occurrence_change ON public.work_inbox_entries;
DROP FUNCTION public.work_desk_occurrence_change();
DROP TRIGGER work_desk_mode_change ON public.work_mode;
DROP FUNCTION public.work_desk_mode_change();
DROP TABLE public.work_desk_pages;
DROP TABLE public.work_desk_page_sessions;
DROP TABLE public.work_desk_preferences;
DROP TABLE public.work_desk_refs;
DROP TABLE public.work_desk_changes;
DROP TABLE public.work_desk_occurrences;

COMMIT;
