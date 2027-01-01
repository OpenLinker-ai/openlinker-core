BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='60s';
LOCK TABLE public.work_items,public.work_deliveries,public.work_files,public.work_file_chunks,
    public.work_delivery_files,public.work_file_erasure,public.work_file_limits IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM public.work_files) OR EXISTS (SELECT 1 FROM public.work_file_chunks)
        OR EXISTS (SELECT 1 FROM public.work_file_erasure) OR EXISTS (SELECT 1 FROM public.work_delivery_files)
        OR EXISTS (SELECT 1 FROM public.work_items WHERE jsonb_array_length(extensions->'file_requirements')>0)
        OR EXISTS (SELECT 1 FROM public.work_deliveries WHERE jsonb_array_length(files)>0)
    THEN RAISE EXCEPTION 'refusing to remove file requirements, evidence or deletion receipts'; END IF;
END;
$$;
DROP TRIGGER work_delivery_files_required ON public.work_deliveries;
DROP TRIGGER work_guard_file_requirements ON public.work_items;
DROP TABLE public.work_delivery_files;
DROP TABLE public.work_file_chunks;
DROP TABLE public.work_files;
DROP TABLE public.work_file_erasure;
DROP TABLE public.work_file_limits;
DROP FUNCTION public.work_guard_file_link();
DROP FUNCTION public.work_check_file_binding();
DROP FUNCTION public.work_guard_file_state();
DROP FUNCTION public.work_guard_file_chunk();
DROP FUNCTION public.work_reserve_file();
DROP FUNCTION public.work_guard_file_requirements();
COMMIT;
