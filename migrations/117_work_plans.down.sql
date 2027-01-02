BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '90s';
SET LOCAL search_path = pg_catalog, public;
LOCK TABLE public.work_plans, public.work_plan_connections, public.work_rosters, public.work_plan_principals IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM public.work_plans)
        OR EXISTS (SELECT 1 FROM public.work_rosters)
        OR EXISTS (SELECT 1 FROM public.work_plan_connections)
        OR EXISTS (SELECT 1 FROM public.work_plan_principals) THEN
        RAISE EXCEPTION 'preserve plan and roster history and recover forward';
    END IF;
END;
$$;
DROP TRIGGER work_plan_retire_account ON public.users;
DROP FUNCTION public.work_plan_retire_account();
DROP TABLE public.work_roster_reports,public.work_roster_events,public.work_roster_members,public.work_rosters;
DROP TABLE public.work_plan_occurrences,public.work_plan_periods,public.work_plan_jobs,public.work_plan_deliveries,public.work_plan_bindings,public.work_plan_objects,public.work_plan_connections;
DROP TABLE public.work_plan_rules,public.work_plans,public.work_plan_principals;
COMMIT;
