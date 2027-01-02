BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='90s';
LOCK TABLE public.users,public.work_mode,public.work_items,public.work_accounts IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS(SELECT 1 FROM public.work_items)
      OR EXISTS(SELECT 1 FROM public.work_invalidations)
      OR EXISTS(SELECT 1 FROM public.work_creations)
      OR EXISTS(SELECT 1 FROM public.work_operations)
      OR EXISTS(SELECT 1 FROM public.work_deletion_jobs)
      OR EXISTS(SELECT 1 FROM public.work_run_origins)
      OR EXISTS(SELECT 1 FROM public.work_mode WHERE mode<>'off' OR mode_epoch<>1 OR incarnation<>1 OR NOT verified)
    THEN RAISE EXCEPTION 'collaboration history requires forward migration'; END IF;
END;
$$;
DROP TRIGGER work_sync_user ON public.users;
ALTER TABLE public.work_items DROP CONSTRAINT work_items_accepted_delivery;
DROP TABLE public.work_deletion_jobs,public.work_snapshots,public.work_usage,public.work_limits,public.work_operations,
  public.work_events,public.round_results,public.review_votes,public.round_members,public.review_rounds,
  public.work_decisions,public.work_reviews,public.work_sources,public.work_recipients,public.work_deliveries,
  public.work_previews,public.work_blockers,public.work_offers,public.work_terms,public.work_creations,
  public.work_items,public.work_invalidations,public.work_accounts,public.work_mode;
DROP FUNCTION public.work_check_item(),public.work_mode_guard(),public.work_sync_user(),public.work_guard_account();
ALTER TABLE public.work_run_origins DROP COLUMN source_id;
COMMIT;
