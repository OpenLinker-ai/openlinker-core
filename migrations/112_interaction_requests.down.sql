BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '30s';
LOCK TABLE public.interaction_policies, public.run_interaction_policies, public.interaction_attempt_policies, public.interaction_requests IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM public.interaction_policies)
       OR EXISTS (SELECT 1 FROM public.run_interaction_policies)
       OR EXISTS (SELECT 1 FROM public.interaction_attempt_policies)
       OR EXISTS (SELECT 1 FROM public.interaction_requests) THEN
        RAISE EXCEPTION 'cannot remove interaction policy or request evidence';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM public.runtime_schema_contracts WHERE schema_version=112 AND is_current) THEN
        RAISE EXCEPTION 'interaction runtime schema is not current';
    END IF;
END;
$$;
DELETE FROM public.runtime_schema_contracts WHERE schema_version = 112;
UPDATE public.runtime_schema_contracts SET is_current = true WHERE schema_version = (SELECT max(schema_version) FROM public.runtime_schema_contracts);
DROP TRIGGER interaction_mcp_guard ON public.run_mcp_tool_calls;
DROP FUNCTION public.interaction_guard_mcp();
DROP TRIGGER interaction_run_closed ON public.runs;
DROP FUNCTION public.interaction_close_run();
DROP TRIGGER interaction_attempt_guard ON public.run_attempts;
DROP FUNCTION public.interaction_require_attempt();
DROP TRIGGER interaction_run_guard ON public.runs;
DROP FUNCTION public.interaction_require_policy();
DROP TABLE public.interaction_requests;
DROP TABLE public.interaction_attempt_policies;
DROP TABLE public.run_interaction_policies;
DROP TABLE public.interaction_policies;
DROP FUNCTION public.interaction_immutable_snapshot();
COMMIT;
