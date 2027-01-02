BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';
SET LOCAL search_path = pg_catalog,public;
LOCK TABLE public.work_check_links,public.work_check_connections,public.work_connection_grants,public.work_check_policies,
    public.work_check_groups,public.work_check_targets,public.work_check_observations,public.work_check_receipts,
    public.work_target_contacts,public.work_check_previews IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS(SELECT FROM work_check_groups)
       OR EXISTS(SELECT FROM work_check_policies)
       OR EXISTS(SELECT FROM work_check_links)
       OR EXISTS(SELECT FROM work_check_connections)
       OR EXISTS(SELECT FROM work_check_previews) THEN
        RAISE EXCEPTION 'check tracking state requires forward recovery' USING ERRCODE='55000';
    END IF;
END
$$;
DROP TABLE public.work_check_previews,public.work_target_contacts,public.work_check_receipts,
    public.work_check_observations,public.work_check_targets,public.work_check_groups,
    public.work_check_policies,public.work_connection_grants,public.work_check_connections,public.work_check_links;

COMMIT;
