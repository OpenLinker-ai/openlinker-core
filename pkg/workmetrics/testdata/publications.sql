DO $$
DECLARE
    scope uuid:=current_setting('metrics.scope')::uuid;
    p timestamptz:=current_setting('metrics.stamp')::timestamptz;
    d interval:=interval '24 hours';
    published timestamptz;
    submitted timestamptz;
    decided timestamptz;
    i uuid;
    own uuid;
    owner_seat uuid;
    lead_seat uuid;
    first_lead uuid;
    last_lead uuid;
    reviewer uuid;
    second_reviewer uuid;
    reviewer_user uuid;
    delivery uuid;
    review uuid;
    round_id uuid;
    vote_id uuid;
    result text;
    draft uuid;
    part uuid;
    flow uuid;
    stage uuid;
    launch uuid;
    entry uuid;
    instant timestamptz:=transaction_timestamp();
BEGIN
    FOR n IN 1..13 LOOP
        i:=gen_random_uuid();
        own:=gen_random_uuid();
        published:=p+CASE n WHEN 12 THEN 10 WHEN 13 THEN 12 ELSE 0 END*d;
        INSERT INTO public.work_items(id,item_code,owner_id,published_at,created_at,state,mode,policy,review_mode,reviewer_count,brief)
        VALUES(i,scope::text||'-'||n,own,published,published,'open',
            CASE WHEN n=6 THEN 'self' ELSE 'request' END,
            CASE WHEN n=6 THEN 'assignable' ELSE 'independent' END,
            CASE WHEN n IN (7,8) THEN 'unanimous' ELSE 'single' END,
            CASE WHEN n IN (7,8) THEN 2 ELSE 1 END,'{"title":"synthetic-private"}');
        INSERT INTO public.work_terms(item_id,slot,user_id,epoch,term_code,person_ref,started_at,from_seq)
        VALUES(i,'O',own,1,gen_random_uuid()::text,gen_random_uuid()::text,published,1)
        RETURNING id INTO owner_seat;
        IF n<>9 THEN
            INSERT INTO public.work_metric_publications(item_id,pilot_generation,pilot_scope,features)
            VALUES(i,CASE WHEN n IN (7,8) THEN 42 ELSE 41 END,'list',
                CASE WHEN n IN (7,8) THEN ARRAY['items','consensus'] ELSE ARRAY['items','parts'] END);
        END IF;
        IF n=4 THEN
            INSERT INTO public.work_invalidations(user_id,epoch,effective_at,fact_order,reason)
            VALUES(own,1,p+7*d,1,'disabled');
        ELSIF n=5 THEN
            UPDATE public.work_items SET state='canceled',closure='canceled',closed_at=p+4*d WHERE id=i;
        ELSIF n IN (10,11) THEN
            INSERT INTO public.work_metric_waits(item_id,kind,samples_us) VALUES(i,'answer',ARRAY[7000000]);
            UPDATE public.work_items SET state='canceled',closure='governance_closed',closed_at=p+d,
                body_until=p+d,hold_until=p+CASE WHEN n=10 THEN 365 ELSE 10 END*d WHERE id=i;
        END IF;
        CONTINUE WHEN n NOT IN (1,2,3,6,7,8);
        INSERT INTO public.work_terms(item_id,slot,user_id,epoch,term_code,person_ref,started_at,from_seq)
        VALUES(i,'L',CASE WHEN n=6 THEN own ELSE gen_random_uuid() END,1,gen_random_uuid()::text,gen_random_uuid()::text,
            CASE WHEN n=6 THEN p ELSE p+d END,2) RETURNING id INTO lead_seat;
        INSERT INTO public.work_terms(item_id,slot,user_id,epoch,term_code,person_ref,started_at,from_seq)
        VALUES(i,'R1',gen_random_uuid(),1,gen_random_uuid()::text,gen_random_uuid()::text,p+d,3) RETURNING id INTO reviewer;
        IF n IN (7,8) THEN
            INSERT INTO public.work_terms(item_id,slot,user_id,epoch,term_code,person_ref,started_at,from_seq)
            VALUES(i,'R2',gen_random_uuid(),1,gen_random_uuid()::text,gen_random_uuid()::text,p+d,4)
            RETURNING id,user_id INTO second_reviewer,reviewer_user;
        END IF;
        IF n=3 THEN
            first_lead:=lead_seat;
            UPDATE public.work_terms SET version=2,ended_at=p+3*d,reason='handoff',to_seq=5 WHERE id=first_lead;
            INSERT INTO public.work_terms(item_id,slot,user_id,epoch,term_code,person_ref,started_at,from_seq,version,ended_at,reason,to_seq)
            VALUES(i,'L',gen_random_uuid(),1,gen_random_uuid()::text,gen_random_uuid()::text,p+3*d,5,2,p+6*d,'handoff',9)
            RETURNING id INTO lead_seat;
            INSERT INTO public.work_terms(item_id,slot,user_id,epoch,term_code,person_ref,started_at,from_seq)
            VALUES(i,'L',gen_random_uuid(),1,gen_random_uuid()::text,gen_random_uuid()::text,p+6*d,9)
            RETURNING id INTO last_lead;
            INSERT INTO public.work_offers(item_id,slot,owner_term,incumbent,invite_epoch,stage,reason,created_at,expires_at,closed_at)
            VALUES(i,'L',owner_seat,first_lead,1,'revoked','handoff',p+d,p+5*d,p+2*d);
            INSERT INTO public.work_offers(item_id,slot,owner_term,incumbent,invite_epoch,stage,reason,created_at,expires_at,closed_at,
                applicant_id,applicant_epoch,accepted_term)
            SELECT i,'L',owner_seat,CASE WHEN t.id=lead_seat THEN first_lead ELSE lead_seat END,1,'accepted','handoff',
                t.started_at-d,t.started_at+d,t.started_at,t.user_id,t.epoch,t.id FROM public.work_terms t WHERE t.id IN (lead_seat,last_lead);
        END IF;
        FOR v IN 1..CASE WHEN n=6 THEN 2 ELSE 1 END LOOP
            submitted:=p+CASE WHEN n=3 OR v=2 THEN 4 ELSE 2 END*d;
            decided:=CASE WHEN n=8 THEN NULL WHEN n=2 THEN p+14*d ELSE submitted+d END;
            result:=CASE WHEN n=3 THEN 'void' WHEN n=8 THEN 'pending' WHEN n=6 AND v=1 THEN 'changes_requested' ELSE 'accepted' END;
            INSERT INTO public.work_deliveries(item_id,version,lead_term,receipt_ref,created_at,summary,contributions)
            VALUES(i,v,lead_seat,gen_random_uuid()::text,submitted,'synthetic-private',CASE WHEN n IN (1,2) THEN '[{},{}]'::jsonb END)
            RETURNING id INTO delivery;
            INSERT INTO public.work_recipients(item_id,delivery_id,term_id,slot,person_ref)
            SELECT i,delivery,id,slot,person_ref FROM public.work_terms WHERE item_id=i AND (slot<>'L' OR id=lead_seat);
            INSERT INTO public.work_reviews(item_id,delivery_id,lead_term,review_mode,reviewer_term,status,created_at,closed_at,void_reason)
            SELECT i,delivery,lead_seat,review_mode,CASE WHEN n NOT IN (7,8) THEN reviewer END,result,submitted,decided,
                CASE WHEN n=3 THEN 'withdrawn' END FROM public.work_items WHERE id=i RETURNING id INTO review;
            IF n IN (7,8) THEN
                INSERT INTO public.review_rounds(item_id,review_id,round_ref,set_ref)
                VALUES(i,review,gen_random_uuid()::text,gen_random_uuid()::text) RETURNING id INTO round_id;
                INSERT INTO public.round_members(round_id,slot,term_id,user_id,epoch)
                SELECT round_id,slot,id,user_id,epoch FROM public.work_terms WHERE id IN (reviewer,second_reviewer);
                INSERT INTO public.review_votes(round_id,seat_term,outcome,created_at)
                VALUES(round_id,reviewer,'accepted',submitted+d/2);
                IF n=7 THEN
                    INSERT INTO public.review_votes(round_id,seat_term,outcome,created_at)
                    VALUES(round_id,second_reviewer,'accepted',decided) RETURNING id INTO vote_id;
                    INSERT INTO public.round_results(round_id,verdict,decisive_vote,decided_at,decision_ref)
                    VALUES(round_id,'accepted',vote_id,decided,gen_random_uuid()::text);
                END IF;
            ELSIF n<>3 THEN
                INSERT INTO public.work_decisions(item_id,review_id,actor_term,seq,outcome,decided_at,decision_ref)
                VALUES(i,review,reviewer,11+v,result,decided,gen_random_uuid()::text);
            END IF;
            IF result='accepted' THEN
                UPDATE public.work_items SET state='accepted',closure=result,accepted_delivery_id=delivery,closed_at=decided WHERE id=i;
            ELSIF result='pending' THEN
                UPDATE public.work_items SET state='review' WHERE id=i;
            ELSE
                UPDATE public.work_items SET state='working' WHERE id=i;
            END IF;
            IF n IN (1,2) THEN
                INSERT INTO public.assembly_drafts(item_id,coordinator_term,target_version,state,created_at,edited_at,expires_at,closed_at)
                VALUES(i,lead_seat,v,'consumed',p+d,p+d,p+10*d,submitted) RETURNING id INTO draft;
                FOR a IN 1..2 LOOP
                    INSERT INTO public.work_parts(item_id,position,required,criterion_ids,requirement)
                    VALUES(i,a,true,'[1]','synthetic-private') RETURNING id INTO part;
                    INSERT INTO public.inclusions(item_id,draft_id,part_id,content_rev,author_id,author_epoch,state,created_at,agreed_at,expires_at,closed_at,retire_at)
                    VALUES(i,draft,part,1,CASE WHEN n=2 THEN own ELSE gen_random_uuid() END,1,'consumed',p+d,p+d,p+3*d,submitted,p+30*d);
                    INSERT INTO public.part_delivery_authors(item_id,delivery_id,part_id,ordinal,author_key)
                    VALUES(i,delivery,part,a,'synthetic-private-'||CASE WHEN n=2 THEN 1 ELSE a END);
                END LOOP;
            END IF;
        END LOOP;
        IF n=1 THEN
            UPDATE public.work_terms SET version=2,ended_at=p+6*d,reason='leave',to_seq=14 WHERE id=reviewer;
            INSERT INTO public.work_metric_waits(item_id,kind,samples_us,omitted)
            VALUES(i,'review',ARRAY[0,2250000],0),(i,'prepare',array_fill(10::bigint,ARRAY[128]),1);
        ELSIF n=8 THEN
            INSERT INTO public.work_accounts(user_id,eligible) SELECT user_id,true FROM public.work_terms WHERE item_id=i;
            INSERT INTO public.work_inbox_users(user_id,epoch) SELECT user_id,epoch FROM public.work_terms WHERE item_id=i;
            INSERT INTO public.work_inbox_entries(item_id,user_id,epoch,kind,slot,term_id,source_id,delivery_id,available_since)
            SELECT i,user_id,epoch,'review','R1',reviewer,review,delivery,submitted FROM public.work_terms WHERE id=reviewer;
            INSERT INTO public.work_inbox_entries(item_id,user_id,epoch,kind,slot,term_id,source_id,available_since)
            VALUES(i,own,1,'fill_seat','L',owner_seat,i,submitted);
            INSERT INTO public.work_inbox_entries(item_id,user_id,epoch,kind,slot,term_id,source_id,available_since,hard_until)
            VALUES(i,own,1,'verify_offer','L',owner_seat,gen_random_uuid(),instant-d,instant+d);
            INSERT INTO public.work_inbox_entries(item_id,user_id,epoch,kind,slot,term_id,source_id,available_since)
            VALUES(i,own,1,'answer','O',owner_seat,gen_random_uuid(),instant-d);
            INSERT INTO public.work_inbox_entries(item_id,user_id,epoch,kind,slot,term_id,source_id,delivery_id,available_since)
            VALUES(i,reviewer_user,1,'review','R2',second_reviewer,review,delivery,submitted) RETURNING id INTO entry;
            INSERT INTO public.work_inbox_entries(item_id,user_id,epoch,kind,slot,term_id,source_id,delivery_id,available_since,expires_at)
            VALUES(i,reviewer_user,1,'submitted','R2',second_reviewer,delivery,delivery,instant-d,instant+d);
            INSERT INTO public.work_outbox(entry_id,user_id,epoch,level,semantic_at,run_at,subscription_generation,platform_generation,incarnation,completed_at,outcome)
            VALUES(entry,reviewer_user,1,0,instant-2*d,instant-d,1,1,1,instant-d/2,'processed');
            INSERT INTO public.work_notices(entry_id,user_id,epoch,seq,level,kind,created_at)
            VALUES(entry,reviewer_user,1,1,0,'ordinary',instant-d/2);
            INSERT INTO public.work_flows(item_id,executor_term,session_id,incarnation,delivery_version,status)
            VALUES(i,lead_seat,gen_random_uuid(),1,1,'stopping') RETURNING id INTO flow;
            INSERT INTO public.work_stages(flow_id,ordinal,generation,workflow_id,definition_id,version,expected_current_version,input,input_ref,max_attempts,policy)
            VALUES(flow,1,1,gen_random_uuid(),gen_random_uuid(),1,1,'{}','synthetic-private',1,'synthetic-private') RETURNING id INTO stage;
            INSERT INTO public.work_launches(flow_id,deployment,ordinal,generation,stage_id)
            VALUES(flow,gen_random_uuid(),1,1,stage) RETURNING id INTO launch;
            INSERT INTO public.work_stops(launch_id,status,created_at) VALUES(launch,'unknown',instant-d);
        END IF;
    END LOOP;
    INSERT INTO public.work_deletion_jobs(id,medium,created_at) VALUES(scope,'synthetic-private',instant-2*d);
    INSERT INTO public.work_file_erasure(id,locator,reserved_bytes,next_at,requested_at)
    VALUES(scope,gen_random_uuid(),1,instant,instant-d);
END;
$$;

