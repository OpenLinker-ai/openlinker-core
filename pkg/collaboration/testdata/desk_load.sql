DO $$
BEGIN
    IF NOT EXISTS(SELECT FROM pg_temp.load_actors) OR EXISTS(
        SELECT FROM pg_temp.load_actors x LEFT JOIN public.work_accounts a ON a.user_id=x.actor AND a.eligible
        WHERE x.slot<1 OR a.user_id IS NULL
    ) THEN RAISE EXCEPTION 'expected eligible private fixture users'; END IF;
END
$$;
CREATE TEMP TABLE desk_load ON COMMIT DROP AS
SELECT x.actor,a.epoch,gen_random_uuid() AS peer,gen_random_uuid() AS agent,gen_random_uuid() AS session_id,
       gen_random_uuid() AS roster,gen_random_uuid() AS flow_id,gen_random_uuid() AS member,
       gen_random_uuid() AS stage,gen_random_uuid() AS working,statement_timestamp() AS observed
FROM pg_temp.load_actors x JOIN public.work_accounts a ON a.user_id=x.actor;
INSERT INTO public.users(id,email,display_name,password_hash)
SELECT peer,peer::text||'@example.invalid','Desk peer','synthetic' FROM pg_temp.desk_load;
INSERT INTO public.agents(id,creator_id,slug,name,description,endpoint_url,price_per_call_cents,tags,lifecycle_status,visibility,certification_status)
SELECT agent,actor,'desk-'||left(agent::text,18),'Desk worker','test','https://example.invalid',0,'{}','active','private','unreviewed'
FROM pg_temp.desk_load;
INSERT INTO public.agent_availability_snapshots(agent_id,availability_status,last_successful_run_at,last_checked_at,consecutive_failures)
SELECT agent,'healthy',observed,observed,0 FROM pg_temp.desk_load;
INSERT INTO public.agent_owner_settings(agent_id,invitations_enabled,risks_confirmed_by,risks_confirmed_at)
SELECT agent,true,actor,observed FROM pg_temp.desk_load;
INSERT INTO public.collaboration_grants(resource_id,owner_id,grantee_id,role,status,version,short_code,applied_at,created_at,expires_at)
SELECT agent,actor,peer,'caller','pending',2,'604812',observed,observed,observed+interval '120 hours' FROM pg_temp.desk_load;

INSERT INTO public.work_sessions(id,owner_id,owner_epoch,agent_id,root_context_id,reserved,title,created_at,updated_at)
SELECT session_id,actor,epoch,agent,'work-'||session_id::text,true,'Desk session',observed,observed FROM pg_temp.desk_load;
INSERT INTO public.work_session_members(id,session_id,role,invite_epoch,token_digest,created_at,expires_at)
SELECT member,session_id,'observer',invite_epoch,gen_random_uuid()::text,observed,observed+interval '120 hours'
FROM pg_temp.desk_load CROSS JOIN public.work_mode WHERE singleton;
UPDATE public.work_session_members m SET version=2,status='applied',user_id=x.peer,epoch=a.epoch,
    token_digest=NULL,check_code='912543',applied_at=x.observed
FROM pg_temp.desk_load x JOIN public.work_accounts a ON a.user_id=x.peer WHERE m.id=x.member;

INSERT INTO public.work_rosters(id,name,revision,created_at)
SELECT roster,'Desk team',2,observed FROM pg_temp.desk_load;
INSERT INTO public.work_roster_members(roster_id,user_id,account_generation,role,invited_at,joined_at)
SELECT x.roster,x.peer,COALESCE(p.generation,1),'manager',x.observed,x.observed
FROM pg_temp.desk_load x LEFT JOIN public.work_plan_principals p ON p.user_id=x.peer;
INSERT INTO public.work_roster_members(roster_id,user_id,account_generation,role,invited_at,expires_at)
SELECT x.roster,x.actor,COALESCE(p.generation,1),'invited',x.observed,x.observed+interval '120 hours'
FROM pg_temp.desk_load x LEFT JOIN public.work_plan_principals p ON p.user_id=x.actor;
INSERT INTO public.work_roster_events(roster_id,membership_id,kind,actor_member,created_at)
SELECT x.roster,m.id,CASE m.role WHEN 'manager' THEN 'create' ELSE 'invite' END,g.id,x.observed
FROM pg_temp.desk_load x JOIN public.work_roster_members m ON m.roster_id=x.roster
JOIN public.work_roster_members g ON g.roster_id=x.roster AND g.role='manager';

CREATE TEMP TABLE desk_load_items ON COMMIT DROP AS
SELECT actor,epoch,observed,CASE WHEN n=0 THEN working ELSE gen_random_uuid() END AS item,n=0 AS started
FROM pg_temp.desk_load CROSS JOIN generate_series(0,95) n;
INSERT INTO public.work_items(id,item_code,state,owner_id,mode,policy,review_mode,reviewer_count,brief_ref,brief,created_at,updated_at,published_at,due_at,draft_until)
SELECT item,item::text,CASE WHEN started THEN 'working' ELSE 'open' END,actor,
       CASE WHEN started THEN 'self' ELSE 'request' END,'independent',
       CASE WHEN started THEN 'unanimous' ELSE 'single' END,CASE WHEN started THEN 5 ELSE 1 END,
       gen_random_uuid()::text,'{"title":"Desk load"}',observed-interval '1 hour',observed-interval '1 hour',
       observed-interval '1 hour',CASE WHEN started THEN observed-interval '1 minute' END,NULL
FROM pg_temp.desk_load_items;
INSERT INTO public.work_terms(item_id,slot,user_id,epoch,term_code,person_ref,from_seq,started_at)
SELECT item,slot,actor,epoch,gen_random_uuid()::text,gen_random_uuid()::text,1,observed-interval '1 hour'
FROM pg_temp.desk_load_items CROSS JOIN unnest(ARRAY['O','L']) slot WHERE slot='O' OR started;
INSERT INTO public.work_inbox_users(user_id,epoch)
SELECT actor,epoch FROM pg_temp.desk_load ON CONFLICT DO NOTHING;
INSERT INTO public.work_inbox_seats(item_id,slot,incumbent,vacancy_generation,attention_generation,needs_attention)
SELECT item,s.slot,t.id,CASE WHEN t.id IS NULL THEN 1 ELSE 0 END,
       CASE WHEN t.id IS NULL THEN 1 ELSE 0 END,t.id IS NULL
FROM pg_temp.desk_load_items x CROSS JOIN unnest(ARRAY['L','R1','R2','R3','R4','R5']) s(slot)
LEFT JOIN public.work_terms t ON t.item_id=x.item AND t.slot=s.slot
WHERE x.started OR s.slot IN ('L','R1');
INSERT INTO public.work_inbox_entries(item_id,user_id,epoch,kind,slot,term_id,source_id,available_since,due_at)
SELECT item,x.actor,x.epoch,CASE WHEN s.incumbent IS NULL THEN 'fill_seat' ELSE 'prepare' END,s.slot,t.id,
       COALESCE(s.incumbent,item),t.started_at,i.due_at
FROM pg_temp.desk_load_items x JOIN public.work_inbox_seats s ON s.item_id=x.item
JOIN public.work_items i ON i.id=x.item
JOIN public.work_terms t ON t.item_id=x.item AND t.slot=CASE WHEN s.incumbent IS NULL THEN 'O' ELSE 'L' END;
INSERT INTO public.work_flows(id,item_id,executor_term,session_id,incarnation,delivery_version,status,next_at)
SELECT flow_id,working,t.id,session_id,m.incarnation,1,'needs_replan',observed+interval '24 hours'
FROM pg_temp.desk_load x JOIN public.work_terms t ON t.item_id=x.working AND t.slot='L'
CROSS JOIN public.work_mode m WHERE singleton;
INSERT INTO public.work_stages(id,flow_id,ordinal,generation,workflow_id,definition_id,version,expected_current_version,input,input_ref,max_attempts,policy)
SELECT stage,flow_id,1,1,gen_random_uuid(),gen_random_uuid(),1,1,'{}',gen_random_uuid()::text,1,'obsolete' FROM pg_temp.desk_load;
INSERT INTO public.work_launches(deployment,flow_id,ordinal,generation,stage_id)
SELECT m.deployment,flow_id,1,1,stage FROM pg_temp.desk_load CROSS JOIN public.work_mode m WHERE singleton;
UPDATE public.work_launches l SET state='sealed',observed_at=clock_timestamp()
FROM pg_temp.desk_load x WHERE x.stage=l.stage_id;
