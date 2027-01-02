BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='90s';
SET LOCAL search_path=pg_catalog,public;
LOCK TABLE public.runtime_native_bindings,public.work_session_scopes,public.work_fixed_audiences,public.work_session_proposal_scopes,
    public.work_session_previews,public.work_session_executions IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS(SELECT FROM public.runtime_native_bindings)
       OR EXISTS(SELECT FROM public.work_session_scopes)
       OR EXISTS(SELECT FROM public.work_fixed_audiences)
       OR EXISTS(SELECT FROM public.work_session_proposal_scopes)
       OR EXISTS(SELECT FROM public.work_session_previews)
       OR EXISTS(SELECT FROM public.work_session_executions) THEN
        RAISE EXCEPTION 'work session scope not empty';
    END IF;
END;
$$;
DROP TRIGGER work_scope_mode_fence ON public.work_mode;
DROP TRIGGER work_scope_control_fence ON public.work_next_control;
DROP TRIGGER work_scope_policy_fence ON public.work_next_policies;
DROP TRIGGER work_scope_member_fence ON public.work_next_members;
DROP TRIGGER work_scope_account_fence ON public.work_accounts;
DROP TRIGGER work_scope_child_check ON public.run_delegations;
DROP TRIGGER work_scope_turn_check ON public.work_session_turns;
DROP TRIGGER work_scope_proposal_close ON public.work_session_proposals;
DROP TRIGGER work_scope_proposal_check ON public.work_session_proposals;
DROP TRIGGER work_scope_archive ON public.work_sessions;
DROP TRIGGER work_scope_member_generation ON public.work_session_members;
DROP TRIGGER work_scope_member_guard ON public.work_session_members;
DROP TABLE public.work_session_executions,public.work_session_previews,public.work_session_proposal_scopes,
    public.work_fixed_audiences,public.work_session_scopes;
DROP FUNCTION public.work_fixed_members(uuid),public.work_scope_guard(),public.work_scope_member(),
    public.work_scope_change(),public.work_scope_archive(),public.work_scope_proposal_check(),public.work_scope_proposal_close(),
    public.work_scope_preview_guard(),public.work_scope_execution_guard(),public.work_scope_turn_check(),public.work_scope_fence();
DROP TABLE public.runtime_native_bindings;
DROP FUNCTION public.runtime_native_guard(),public.runtime_native_matches(text[],text);
COMMIT;
