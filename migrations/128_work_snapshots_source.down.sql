BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='60s';
SET LOCAL search_path=pg_catalog,public;
LOCK TABLE public.work_source_policy,public.work_source_rights,public.work_source_declarations,
    public.work_share_invitations,public.work_share_applications,public.work_share_previews,
    public.work_share_snapshots,public.work_share_recipients IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM public.work_source_policy WHERE singleton AND NOT allowed AND generation=1)
       OR EXISTS (SELECT FROM public.work_source_rights)
       OR EXISTS (SELECT FROM public.work_source_declarations)
       OR EXISTS (SELECT FROM public.work_share_invitations)
       OR EXISTS (SELECT FROM public.work_share_applications)
       OR EXISTS (SELECT FROM public.work_share_previews)
       OR EXISTS (SELECT FROM public.work_share_snapshots)
       OR EXISTS (SELECT FROM public.work_share_recipients) THEN
        RAISE EXCEPTION 'snapshot authority and disclosure history require forward migration' USING ERRCODE='55000';
    END IF;
END
$$;
DROP TRIGGER work_source_edit ON public.runs;
DROP TABLE public.work_share_recipients,public.work_share_snapshots,public.work_share_previews,
    public.work_share_applications,public.work_share_invitations,public.work_source_declarations,
    public.work_source_rights,public.work_source_policy;
DROP FUNCTION public.work_share_freeze(),public.work_share_transition(),public.work_source_edit(),
    public.work_source_policy_guard(),public.work_source_origin_guard();
COMMIT;
