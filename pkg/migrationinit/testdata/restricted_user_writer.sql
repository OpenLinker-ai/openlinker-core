BEGIN;
CREATE ROLE ol_v3_users_writer NOLOGIN;
GRANT USAGE ON SCHEMA public TO ol_v3_users_writer;
GRANT SELECT,INSERT,UPDATE,DELETE ON public.users TO ol_v3_users_writer;
SET LOCAL ROLE ol_v3_users_writer;
DO $$
BEGIN
    IF has_table_privilege('public.work_accounts','SELECT') OR has_table_privilege('public.work_accounts','UPDATE') OR has_table_privilege('public.work_mode','SELECT') THEN
        RAISE EXCEPTION 'shared role unexpectedly has direct collaboration access';
    END IF;
END;
$$;
INSERT INTO public.users(id,email,password_hash,display_name)
VALUES ('ed03bb4a-a8c9-4f26-af67-08467eaaffeb','restricted@example.invalid','fixture','Role writer');
UPDATE public.users SET display_name='New name',password_hash='updated',token_version=token_version+1 WHERE email='restricted@example.invalid';
RESET ROLE;
GRANT SELECT,UPDATE(singleton) ON public.registry_projection_settings TO ol_v3_users_writer;
GRANT SELECT ON public.skill_packages,public.agents TO ol_v3_users_writer;
SET LOCAL ROLE ol_v3_users_writer;
UPDATE public.users SET disabled_at=NOW() WHERE email='restricted@example.invalid';
UPDATE public.users SET disabled_at=NULL,display_name='Renamed writer' WHERE email='restricted@example.invalid';
RESET ROLE;
DO $$
BEGIN
    IF (SELECT count(*) FROM public.work_accounts WHERE user_id='ed03bb4a-a8c9-4f26-af67-08467eaaffeb' AND eligible AND epoch=2 AND NOT erased) <> 1
       OR (SELECT count(*) FROM public.work_invalidations WHERE user_id='ed03bb4a-a8c9-4f26-af67-08467eaaffeb' AND epoch=1 AND reason='disabled') <> 1 THEN
        RAISE EXCEPTION 'suspend and re-enable failed to advance epoch';
    END IF;
END;
$$;
SET LOCAL ROLE ol_v3_users_writer;
DELETE FROM public.users WHERE email='restricted@example.invalid';
DO $$
BEGIN
    BEGIN
        INSERT INTO public.users(id,email,password_hash,display_name)
        VALUES ('ed03bb4a-a8c9-4f26-af67-08467eaaffeb','restricted@example.invalid','fixture','Reused');
        RAISE EXCEPTION 'retired identity reinserted';
    EXCEPTION WHEN raise_exception THEN
        IF SQLERRM <> 'retired account identity' THEN
            RAISE;
        END IF;
    END;
END;
$$;
RESET ROLE;
DO $$
BEGIN
    IF (SELECT count(*) FROM public.work_accounts WHERE user_id='ed03bb4a-a8c9-4f26-af67-08467eaaffeb' AND NOT eligible AND epoch=3 AND erased) <> 1 THEN
        RAISE EXCEPTION 'deleted account tombstone is invalid';
    END IF;
END;
$$;
ROLLBACK;
