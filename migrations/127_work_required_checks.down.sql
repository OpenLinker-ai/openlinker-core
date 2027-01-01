BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';
SET LOCAL search_path = pg_catalog, public;
LOCK TABLE public.work_required_items,public.work_required_previews,public.work_required_eligibilities,public.work_proof_guards,
    public.work_proof_sources,public.work_proof_dependencies,public.work_proof_losses,public.work_protected_assemblies,
    public.work_delivery_attestations,public.work_required_ballots IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS(SELECT 1 FROM public.work_required_items) OR EXISTS(SELECT 1 FROM public.work_required_previews)
        OR EXISTS(SELECT 1 FROM public.work_required_eligibilities) OR EXISTS(SELECT 1 FROM public.work_proof_guards)
        OR EXISTS(SELECT 1 FROM public.work_proof_sources) OR EXISTS(SELECT 1 FROM public.work_proof_dependencies)
        OR EXISTS(SELECT 1 FROM public.work_proof_losses) OR EXISTS(SELECT 1 FROM public.work_protected_assemblies)
        OR EXISTS(SELECT 1 FROM public.work_delivery_attestations) OR EXISTS(SELECT 1 FROM public.work_required_ballots)
    THEN RAISE EXCEPTION 'required checks need a forward migration'; END IF;
END;
$$;
DROP TRIGGER work_required_inclusion_revision ON public.inclusions;
DROP TRIGGER work_required_assembly_revision ON public.assembly_drafts;
DROP TRIGGER work_required_vote ON public.review_votes;
DROP TRIGGER work_required_decision ON public.work_decisions;
DROP TRIGGER work_required_delivery ON public.work_deliveries;
DROP TRIGGER work_required_assembly ON public.assembly_drafts;
DROP TRIGGER work_required_lead ON public.work_terms;
DROP FUNCTION public.work_required_assembly_version(),public.work_validate_required_write();
DROP TABLE public.work_required_ballots,public.work_delivery_attestations,public.work_protected_assemblies,
    public.work_proof_losses,public.work_proof_dependencies,public.work_proof_sources,public.work_proof_guards,
    public.work_required_eligibilities,public.work_required_previews,public.work_required_items;
COMMIT;
