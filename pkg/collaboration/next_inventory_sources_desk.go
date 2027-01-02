package collaboration

func init() {
	nextRegisterInventory(122, "W1", `work_desk_occurrences work_desk_changes work_desk_refs
		work_desk_preferences work_desk_page_sessions work_desk_pages`, `
	SELECT 'desk',CASE WHEN o.ended_at IS NULL THEN 'active' ELSE 'retained' END,o.first_seen_at,false,
	   o.deployment<>m.deployment OR o.ended_at IS NULL AND (e.id IS NULL OR e.expires_at IS NOT NULL
	     OR (o.user_id,o.epoch,o.item_id,o.slot,o.term_id,o.kind,o.source_id)
	      IS DISTINCT FROM (e.user_id,e.epoch,e.item_id,e.slot,e.term_id,e.kind,e.source_id)),0::bigint,false
	  FROM public.work_desk_occurrences o CROSS JOIN public.work_mode m LEFT JOIN public.work_inbox_entries e ON e.id=o.legacy_id
	UNION ALL
	SELECT 'desk','unknown',e.available_since,false,true,0,false
	  FROM public.work_inbox_entries e WHERE e.expires_at IS NULL AND NOT EXISTS
	    (SELECT FROM public.work_desk_occurrences o WHERE o.legacy_id=e.id AND o.ended_at IS NULL AND o.user_id=e.user_id AND o.epoch=e.epoch)
	UNION ALL
	SELECT 'desk','retained',c.recorded_at,false,c.recorded_at>t.observed_at,0,false FROM public.work_desk_changes c CROSS JOIN sampled t
	UNION ALL
	SELECT 'desk','retained',r.created_at,false,r.created_at>t.observed_at,0,false FROM public.work_desk_refs r CROSS JOIN sampled t
	UNION ALL
	SELECT 'desk',CASE WHEN p.effective_until>t.observed_at THEN 'pending' ELSE 'retained' END,p.updated_at,
	    coalesce(p.effective_until>t.observed_at,false),p.updated_at>t.observed_at OR
	    coalesce(p.effective_until>t.observed_at AND (a.user_id IS NULL OR p.epoch>a.epoch),false),0,false
	  FROM public.work_desk_preferences p CROSS JOIN sampled t LEFT JOIN public.work_accounts a ON a.user_id=p.user_id
	UNION ALL
	SELECT 'desk','retained',p.as_of,false,p.deployment<>m.deployment OR p.incarnation<>m.incarnation,0,true
	  FROM public.work_desk_page_sessions p CROSS JOIN public.work_mode m
	UNION ALL
	SELECT 'desk','retained',s.as_of,false,s.page_ref IS NULL,0,true
	  FROM public.work_desk_pages p LEFT JOIN public.work_desk_page_sessions s USING(page_ref)`)

	nextRegisterInventory(123, "PREF", `work_preference_policy work_next_reminders work_next_notices`, `
	SELECT 'desk','retained',coalesce(p.switched_at,m.updated_at),false,
	    p.singleton IS NULL OR p.version=1 AND EXISTS(SELECT FROM public.work_next_policies WHERE feature='desk' AND mode='on'),
	    0::bigint,false FROM public.work_mode m LEFT JOIN public.work_preference_policy p ON p.singleton
	UNION ALL
	SELECT 'desk','active',e.snooze_at,false,
	    e.preference_policy IS DISTINCT FROM p.version OR p.version=2 AND
	       (e.kind NOT IN ('prepare','revise','follow_up') OR e.requested_until IS NULL OR e.snooze_until>e.requested_until),
	    0,false FROM public.work_inbox_entries e CROSS JOIN sampled t LEFT JOIN public.work_preference_policy p ON p.singleton
	  WHERE e.snooze_until>t.observed_at
	UNION ALL
	SELECT 'desk','retained',r.created_at,false,r.created_at>t.observed_at OR r.requester_id=r.user_id,0,false
	  FROM public.work_next_reminders r CROSS JOIN sampled t
	UNION ALL
	SELECT 'desk','retained',n.created_at,false,n.incarnation>m.incarnation OR n.created_at>t.observed_at,0,false
	  FROM public.work_next_notices n CROSS JOIN public.work_mode m CROSS JOIN sampled t`)

	nextRegisterInventory(124, "W3", "work_handover_fences", `
	SELECT 'handover','retained',f.changed_at,false,f.changed_at>t.observed_at,0::bigint,false
	  FROM public.work_handover_fences f CROSS JOIN sampled t
	UNION ALL
	SELECT 'handover','unknown',t.started_at,false,true,0,false FROM public.work_terms t
	  LEFT JOIN public.work_handover_fences f USING(user_id,epoch) WHERE t.ended_at IS NULL AND f.user_id IS NULL`)
}
