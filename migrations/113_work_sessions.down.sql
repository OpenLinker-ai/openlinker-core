BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='60s';
LOCK TABLE public.work_sessions, public.work_session_roots IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT FROM public.work_sessions) OR EXISTS (SELECT FROM public.work_session_roots WHERE session_id IS NOT NULL) THEN
        RAISE EXCEPTION 'cannot discard work session reservations or history';
    END IF;
END;
$$;
DROP TRIGGER work_session_activity_event ON public.run_events;
DROP TRIGGER work_session_run_event ON public.runs;
DROP TRIGGER work_session_turn_event ON public.work_session_turns;
DROP FUNCTION public.work_session_emit();
DROP FUNCTION public.work_session_publish(uuid,text,boolean);
DROP TRIGGER work_session_register_mapping ON public.a2a_context_mappings;
DROP FUNCTION public.work_session_register_mapping();
DROP TRIGGER work_session_adoption_guard ON public.work_session_proposals;
DROP FUNCTION public.work_session_adopt_guard();
DROP TRIGGER work_session_account_end ON public.work_accounts;
DROP FUNCTION public.work_session_account_end();
DROP FUNCTION public.work_session_private_root(uuid,text);
DO $$
BEGIN
    IF to_regclass('public.run_interaction_policies') IS NOT NULL THEN
        DROP TRIGGER IF EXISTS work_session_interaction_guard ON public.run_interaction_policies;
    END IF;
END;
$$;
DROP TRIGGER work_session_turn_guard ON public.work_session_turns;
DROP TRIGGER work_session_delegation_guard ON public.run_delegations;
DROP TRIGGER work_session_root_guard ON public.a2a_context_mappings;
DROP FUNCTION public.work_session_check_lineage();
DROP TRIGGER work_session_delegation_immutable ON public.run_delegations;
DROP FUNCTION public.work_session_protect_delegation();
DROP TRIGGER work_session_map_root ON public.a2a_context_mappings;
DROP FUNCTION public.work_session_map_root();
DROP TRIGGER work_session_proposal_guard ON public.work_session_proposals;
DROP FUNCTION public.work_session_guard_proposal();
DROP TRIGGER work_session_member_guard ON public.work_session_members;
DROP FUNCTION public.work_session_guard_member();
DROP TRIGGER work_session_turn_immutable ON public.work_session_turns;
DROP TRIGGER work_session_root_immutable ON public.work_session_roots;
DROP FUNCTION public.work_session_protect();
DROP TRIGGER work_session_reserve ON public.work_sessions;
DROP FUNCTION public.work_session_reserve();
DROP TABLE public.work_session_events;
DROP TABLE public.work_session_streams;
DROP TABLE public.work_session_turns;
DROP TABLE public.work_session_proposals;
DROP TABLE public.work_session_members;
DROP TABLE public.work_session_roots;
DROP TABLE public.work_sessions;
COMMIT;
