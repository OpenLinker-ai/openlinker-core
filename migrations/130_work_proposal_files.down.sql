BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='90s';
SET LOCAL search_path=pg_catalog,public;
LOCK TABLE public.work_proposal_uploads,public.work_proposal_chunks,public.work_proposal_files,
    public.work_material_uses,public.work_input_claims,public.work_input_ranges IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS(SELECT FROM public.work_proposal_uploads) OR EXISTS(SELECT FROM public.work_proposal_chunks)
       OR EXISTS(SELECT FROM public.work_proposal_files) OR EXISTS(SELECT FROM public.work_material_uses)
       OR EXISTS(SELECT FROM public.work_input_claims) OR EXISTS(SELECT FROM public.work_input_ranges)
       OR EXISTS(SELECT FROM public.work_session_proposal_scopes WHERE kind='files')
       OR EXISTS(SELECT FROM public.work_session_executions WHERE kind='files') THEN
        RAISE EXCEPTION 'work proposal material not empty';
    END IF;
END;
$$;
DROP TRIGGER work_material_policy_fence ON public.work_next_policies;
DROP TRIGGER work_material_control_fence ON public.work_next_control;
DROP TRIGGER work_material_member_fence ON public.work_next_members;
DROP TRIGGER work_material_account_fence ON public.work_accounts;
DROP TRIGGER work_material_mode_fence ON public.work_mode;
DROP TRIGGER work_material_scope_fence ON public.work_session_scopes;
DROP TRIGGER work_material_withhold ON public.work_session_executions;
DROP TRIGGER work_material_terminal ON public.runs;
DROP TRIGGER work_proposal_end ON public.work_session_proposals;
DROP TRIGGER work_proposal_adoption_check ON public.work_session_executions;
DROP TRIGGER work_proposal_complete_check ON public.work_session_proposal_scopes;
DROP TRIGGER work_proposal_legacy_quota ON public.work_files;
DROP TABLE public.work_input_ranges,public.work_input_claims,public.work_material_uses,
    public.work_proposal_files,public.work_proposal_chunks,public.work_proposal_uploads;
DROP FUNCTION public.work_material_quota(uuid,bigint,uuid),public.work_material_legacy_quota(),
    public.work_material_guard(),public.work_proposal_upload_guard(),public.work_proposal_charge(),
    public.work_proposal_chunk_guard(),public.work_proposal_file_guard(),public.work_proposal_complete_check(),
    public.work_material_claim_guard(),public.work_material_range_guard(),public.work_proposal_adoption_check(),
    public.work_proposal_end(),public.work_material_end(),public.work_material_fence();
COMMIT;
