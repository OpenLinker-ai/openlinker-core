DO $$
DECLARE
    scope uuid:=current_setting('metrics.scope')::uuid;
    items uuid[];
    people uuid[];
BEGIN
    SELECT array_agg(id) INTO items FROM public.work_items WHERE item_code LIKE scope::text||'-%';
    SELECT array_agg(user_id) INTO people FROM public.work_terms WHERE item_id=ANY(items);
    DELETE FROM public.work_flows WHERE item_id=ANY(items);
    DELETE FROM public.work_items WHERE id=ANY(items);
    DELETE FROM public.work_invalidations WHERE user_id=ANY(people);
    DELETE FROM public.work_inbox_users WHERE user_id=ANY(people);
    DELETE FROM public.work_accounts WHERE user_id=ANY(people);
    DELETE FROM public.work_deletion_jobs WHERE id=scope;
    DELETE FROM public.work_file_erasure WHERE id=scope;
END;
$$;

