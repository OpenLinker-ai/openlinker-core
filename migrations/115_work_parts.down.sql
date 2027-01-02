BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';
SET LOCAL search_path = pg_catalog, public;
LOCK TABLE public.work_parts,public.part_children,public.assembly_drafts,public.work_comments IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM public.work_parts)
       OR EXISTS (SELECT 1 FROM public.part_children)
       OR EXISTS (SELECT 1 FROM public.assembly_drafts)
       OR EXISTS (SELECT 1 FROM public.work_comments) THEN
        RAISE EXCEPTION 'cannot discard collaboration history, permissions or independent child items';
    END IF;
END;
$$;
DROP TABLE public.work_comment_mentions,public.work_comments;
DROP TABLE public.part_delivery_authors,public.inclusions;
DROP TABLE public.assembly_selections,public.assembly_drafts;
DROP TABLE public.part_candidates,public.part_links;
DROP TABLE public.part_children,public.work_parts;
DROP FUNCTION public.part_check_consumption(),public.part_check_link();
COMMIT;
