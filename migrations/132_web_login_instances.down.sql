BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '90s';
SET LOCAL search_path = pg_catalog, public;
LOCK TABLE public.web_login_instances,public.login_revocations,public.web_login_handoffs IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT FROM public.web_login_instances) OR EXISTS (SELECT FROM public.login_revocations)
       OR EXISTS (SELECT FROM public.web_login_handoffs)
    THEN RAISE EXCEPTION 'web login history requires forward migration'; END IF;
END;
$$;
DROP TRIGGER web_login_recovery ON public.work_mode;
DROP TRIGGER web_login_account_epoch ON public.work_accounts;
DROP TRIGGER web_login_user_version ON public.users;
DROP TRIGGER web_login_transition ON public.web_login_instances;
DROP FUNCTION public.web_login_retire(),public.web_login_transition();
DROP TABLE public.web_login_handoffs,public.login_revocations,public.web_login_instances;
COMMIT;
