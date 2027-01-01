BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';
LOCK TABLE public.runs, public.run_attempts IN SHARE ROW EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM public.run_authorization_basis b
        JOIN public.runs r ON r.id=b.run_id WHERE b.basis='grant' AND r.status='running'
    ) THEN
        RAISE EXCEPTION 'drain active collaboration runs before rollback';
    END IF;
END;
$$;
DELETE FROM public.runtime_schema_contracts WHERE schema_version=110;
UPDATE public.runtime_schema_contracts SET is_current=true WHERE schema_version=100;
DROP TRIGGER enforce_collaboration_claim ON public.run_attempts;
DROP FUNCTION public.enforce_collaboration_claim();
DROP TRIGGER close_disabled_invitation_origins ON public.agent_owner_settings;
DROP TRIGGER close_browser_agent_origins ON public.runtime_agent_execution_profiles;
DROP TRIGGER close_disabled_agent_origins ON public.agents;
DROP TRIGGER close_grant_run_origins ON public.collaboration_grants;
DROP FUNCTION public.drop_restricted_run_origins();
DROP TRIGGER sync_openlinker_run_origin ON public.runs;
DROP FUNCTION public.sync_openlinker_run_origin();
DROP TRIGGER record_openlinker_run_creation ON public.runs;
DROP FUNCTION public.record_openlinker_run_creation();
DROP FUNCTION public.capture_openlinker_run_origin(public.runs,jsonb);
DROP TABLE public.work_run_origins;
DROP FUNCTION public.guard_work_run_origin();
DROP TABLE public.run_authorization_basis;
DROP FUNCTION public.guard_run_authorization_basis();
DROP TABLE public.cli_login_grant_snapshots;
DROP TABLE public.user_token_collaboration_grants;
DROP TABLE public.collaboration_rate_limits;
DROP TABLE public.collaboration_grants;
ALTER TABLE public.agent_owner_settings
    DROP CONSTRAINT agent_invitation_confirmation,
    DROP COLUMN invitations_enabled,
    DROP COLUMN risks_confirmed_by,
    DROP COLUMN risks_confirmed_at;
COMMIT;
