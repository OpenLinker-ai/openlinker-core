BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '90s';
SET LOCAL search_path = pg_catalog,public;
LOCK TABLE public.work_flows,public.work_flow_interrupts,public.workflow_private_runs,public.workflow_private_children,
    public.work_flow_incidents,public.workflow_stage_incidents IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS(SELECT FROM public.work_flows) OR EXISTS(SELECT FROM public.work_flow_interrupts)
       OR EXISTS(SELECT FROM public.workflow_private_runs) OR EXISTS(SELECT FROM public.workflow_private_children)
       OR EXISTS(SELECT FROM public.work_flow_incidents) OR EXISTS(SELECT FROM public.workflow_stage_incidents) THEN
        RAISE EXCEPTION 'cannot discard work flow, privacy or stop evidence';
    END IF;
END;
$$;
DROP TRIGGER work_private_root ON public.a2a_context_mappings;
DROP TRIGGER work_private_replay ON public.runs;
DROP TRIGGER work_private_effect ON public.run_effect_outbox;
DROP TRIGGER work_private_webhook ON public.webhook_deliveries;
DROP TRIGGER work_private_delivery ON public.run_deliveries;
DROP TRIGGER work_private_callback ON public.task_callback_subscriptions;
DROP TRIGGER work_private_mcp ON public.run_mcp_tool_calls;
DROP TRIGGER work_private_delegation ON public.run_delegations;
DROP TRIGGER work_private_accept ON public.run_attempts;
DROP TRIGGER work_private_attempt ON public.run_attempts;
DROP TRIGGER work_private_child ON public.workflow_step_launches;
DROP TRIGGER work_guard_flow_delivery ON public.work_deliveries;
DROP TRIGGER work_flow_mode_end ON public.work_mode;
DROP TRIGGER work_flow_account_end ON public.work_invalidations;
DROP TABLE public.work_stops;
DROP TABLE public.work_launches;
DROP TABLE public.work_gates;
DROP TABLE public.work_stages;
DROP TABLE public.work_flows;
DROP TABLE public.work_flow_interrupts;
DROP TABLE public.work_flow_incidents;
DROP TABLE public.workflow_stage_incidents;
DROP TABLE public.workflow_private_children;
DROP TABLE public.workflow_private_runs;
DROP FUNCTION public.work_private_route();
DROP FUNCTION public.work_private_start();
DROP FUNCTION public.work_private_revoke();
DROP FUNCTION public.work_guard_flow_delivery();
DROP FUNCTION public.work_flow_mode_end();
DROP FUNCTION public.work_flow_account_end();
DROP FUNCTION public.work_guard_launch();
DROP FUNCTION public.work_target_policy(public.agents);
DROP FUNCTION public.work_guard_gate();
DROP FUNCTION public.work_guard_stage();
COMMIT;
