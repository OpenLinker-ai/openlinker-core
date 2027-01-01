DO $$
DECLARE
    i uuid:=gen_random_uuid();
    who uuid:=gen_random_uuid();
    previous bigint;
    active bigint;
BEGIN
    SELECT pilot_generation INTO STRICT previous FROM public.work_inbox_state WHERE singleton;
    INSERT INTO public.work_accounts(user_id,eligible) VALUES(who,true);
    UPDATE public.work_accounts SET display_revision=display_revision+1 WHERE user_id=who;
    IF (SELECT pilot_generation FROM public.work_inbox_state)<>previous THEN RAISE EXCEPTION 'non-pilot change'; END IF;
    UPDATE public.work_accounts SET pilot=false,eligible=false WHERE user_id=who;
    SELECT pilot_generation INTO STRICT active FROM public.work_inbox_state;
    IF active<=previous THEN RAISE EXCEPTION 'missing opt-out'; END IF;
    UPDATE public.work_mode SET pilot_users=ARRAY[who] WHERE singleton;
    SELECT pilot_generation INTO STRICT previous FROM public.work_inbox_state;
    IF previous<=active THEN RAISE EXCEPTION 'missing list switch'; END IF;
    UPDATE public.work_accounts SET pilot=true,eligible=true WHERE user_id=who;
    IF (SELECT pilot_generation FROM public.work_inbox_state)<>previous THEN RAISE EXCEPTION 'double opt-in'; END IF;
    INSERT INTO public.work_items(id,item_code,owner_id,state,mode,policy,published_at)
        VALUES(i,i::text,who,'open','request','independent',clock_timestamp());
    IF EXISTS(SELECT FROM public.work_metric_publications) THEN RAISE EXCEPTION 'backfilled'; END IF;
    INSERT INTO public.work_metric_publications(item_id,pilot_generation,pilot_scope,features)
        VALUES(i,previous,'list','{items,parts,files:finishing}');
    BEGIN
        INSERT INTO public.work_metric_publications(item_id,pilot_generation,pilot_scope,features)
            VALUES(i,previous,'all','{items}');
        RAISE EXCEPTION 'publication overwritten';
    EXCEPTION WHEN unique_violation THEN NULL;
    END;
    BEGIN
        UPDATE public.work_metric_publications SET features=ARRAY['items','private'] WHERE item_id=i;
        RAISE EXCEPTION 'unsafe feature';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        UPDATE public.work_metric_publications SET features=ARRAY['items',NULL] WHERE item_id=i;
        RAISE EXCEPTION 'null feature';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO public.work_metric_waits(item_id,kind,samples_us) VALUES(i,'prepare',array_fill(0::bigint,ARRAY[129]));
        RAISE EXCEPTION 'sample limit bypass';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO public.work_metric_waits(item_id,kind,samples_us) VALUES(i,'prepare',ARRAY[-1]);
        RAISE EXCEPTION 'negative duration';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO public.work_metric_waits(item_id,kind,samples_us) VALUES(i,'accepted',ARRAY[0]);
        RAISE EXCEPTION 'notification logged as action';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    INSERT INTO public.work_metric_waits(item_id,kind,samples_us) VALUES(i,'prepare',ARRAY[0,7]);
    UPDATE public.work_items SET cleared_at=clock_timestamp() WHERE id=i;
    IF EXISTS(SELECT FROM public.work_metric_publications) OR EXISTS(SELECT FROM public.work_metric_waits) THEN
        RAISE EXCEPTION 'B failed';
    END IF;
    DELETE FROM public.work_items WHERE id=i;
    i:=gen_random_uuid();
    INSERT INTO public.work_items(id,item_code,owner_id,state,mode,policy,published_at)
        VALUES(i,i::text,who,'open','request','independent',clock_timestamp());
    INSERT INTO public.work_metric_publications(item_id,pilot_generation,pilot_scope,features)
        VALUES(i,previous,'all','{items}');
    INSERT INTO public.work_metric_waits(item_id,kind,samples_us) VALUES(i,'review',ARRAY[0]);
    DELETE FROM public.work_items WHERE id=i;
    IF EXISTS(SELECT FROM public.work_metric_publications) OR EXISTS(SELECT FROM public.work_metric_waits) THEN
        RAISE EXCEPTION 'H failed';
    END IF;
END;
$$;

