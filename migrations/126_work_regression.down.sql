BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';
SET LOCAL search_path = pg_catalog,public;
LOCK TABLE public.work_check_groups,public.work_check_previews,public.work_regression_manifests,public.work_regression_budgets,
    public.work_regression_custody,public.work_regression_runs,public.work_dispatch_permits IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS(SELECT FROM work_regression_custody)
       OR EXISTS(SELECT FROM work_regression_manifests)
       OR EXISTS(SELECT FROM work_regression_budgets)
       OR EXISTS(SELECT FROM work_check_groups WHERE required)
       OR EXISTS(SELECT FROM work_check_previews WHERE purpose='regression') THEN
        RAISE EXCEPTION 'regression custody or evidence requires forward recovery' USING ERRCODE='55000';
    END IF;
END
$$;
DROP TABLE public.work_dispatch_permits,public.work_regression_runs,public.work_regression_custody,
    public.work_regression_budgets,public.work_regression_manifests;

COMMIT;
