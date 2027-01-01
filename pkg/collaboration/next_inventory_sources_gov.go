package collaboration

func init() {
	nextRegisterInventory(119, "GOV", `work_next_control work_next_policies work_next_members work_next_instances
		work_next_operations work_next_previews work_next_admin_changes work_next_metric_windows work_next_metric_events`, `
	SELECT 'governance','retained',c.updated_at,false,
	    (NOT c.initialized AND (c.synthetic OR c.all_users)) OR (c.initialized AND NOT EXISTS
	      (SELECT FROM public.work_next_instances WHERE retired_at IS NULL) AND m.verified AND EXISTS
	      (SELECT FROM public.work_next_policies WHERE mode<>'disabled')),0::bigint,
	    (NOT m.verified AND (c.synthetic OR c.all_users))
	  FROM public.work_next_control c CROSS JOIN public.work_mode m WHERE c.singleton AND m.singleton
	UNION ALL
	SELECT p.feature,CASE WHEN p.mode='on' THEN 'active' WHEN p.mode='finishing' THEN 'frozen' ELSE 'retained' END,
	    p.updated_at,false,p.required_protocol>2 OR p.mode<>'disabled' AND NOT c.initialized,0,NOT m.verified AND p.mode='on'
	  FROM public.work_next_policies p CROSS JOIN public.work_next_control c CROSS JOIN public.work_mode m
	UNION ALL
	SELECT 'governance',CASE WHEN NOT x.enabled THEN 'retained' WHEN a.eligible AND a.pilot AND NOT a.erased THEN 'active' ELSE 'frozen' END,
	    x.updated_at,false,a.user_id IS NULL,0,NOT m.verified AND x.enabled
	  FROM public.work_next_members x LEFT JOIN public.work_accounts a USING(user_id) CROSS JOIN public.work_mode m
	UNION ALL
	SELECT 'governance',CASE WHEN i.retired_at IS NOT NULL THEN 'retained'
	   WHEN i.heartbeat_at<=t.observed_at-interval '30 seconds' OR i.heartbeat_at>t.observed_at OR i.protocol<>2 THEN 'unknown' ELSE 'active' END,
	   i.started_at,false, i.retired_at IS NULL AND (
	      i.heartbeat_at<=t.observed_at-interval '30 seconds' OR i.heartbeat_at>t.observed_at OR i.protocol<>2
	      OR (SELECT count(*) FROM jsonb_each(i.features))<>10
	      OR EXISTS (SELECT FROM public.work_next_policies p WHERE i.config_version<p.config_version OR i.protocol<p.required_protocol
	       OR coalesce(i.features->>p.feature,'') NOT IN ('on','finishing','disabled')
	       OR p.mode='on' AND i.features->>p.feature<>'on')
	      OR EXISTS (SELECT FROM public.work_next_instances x WHERE x.retired_at IS NULL AND
	        (x.config_version,x.features,x.pilot_digest) IS DISTINCT FROM (i.config_version,i.features,i.pilot_digest))),
	   0,false
	  FROM public.work_next_instances i CROSS JOIN sampled t
	UNION ALL
	SELECT coalesce(o.feature,'governance'),
	     CASE WHEN o.state='open' AND o.admit_until>t.observed_at THEN 'pending' ELSE 'retained' END,
	     o.issued_at,o.state='open' AND o.admit_until>t.observed_at,
	     o.deployment<>m.deployment OR o.incarnation>m.incarnation OR a.user_id IS NULL OR o.epoch>a.epoch OR
	       (o.state='open' AND o.admit_until>t.observed_at AND (o.incarnation<>m.incarnation OR o.epoch<>a.epoch)),
	     0,o.state='open'
	  FROM public.work_next_operations o CROSS JOIN public.work_mode m CROSS JOIN sampled t LEFT JOIN public.work_accounts a ON a.user_id=o.user_id
	UNION ALL
	SELECT r.feature,CASE WHEN r.consumed_at IS NULL AND r.expires_at>t.observed_at THEN 'executable' ELSE 'retained' END,
	    r.created_at,r.consumed_at IS NULL AND r.expires_at>t.observed_at,
	    p.feature IS NULL OR r.generation>p.generation OR a.user_id IS NULL OR r.epoch>a.epoch,0,true
	  FROM public.work_next_previews r CROSS JOIN sampled t LEFT JOIN public.work_next_policies p ON p.feature=r.feature
	  LEFT JOIN public.work_accounts a ON a.user_id=r.user_id
	UNION ALL
	SELECT 'governance','retained',x.changed_at,false,x.deployment<>m.deployment OR x.incarnation>m.incarnation
	    OR x.mode_epoch>m.mode_epoch,0,false
	  FROM public.work_next_admin_changes x CROSS JOIN public.work_mode m
	UNION ALL
	SELECT 'metrics','retained',w.registered_at,false,w.deployment<>m.deployment OR w.incarnation>m.incarnation,0,false
	  FROM public.work_next_metric_windows w CROSS JOIN public.work_mode m
	UNION ALL
	SELECT 'metrics',CASE WHEN e.kind='missing' THEN 'unknown' ELSE 'retained' END,e.recorded_at,false,
	    w.id IS NULL OR e.occurred_at<w.starts_at OR e.occurred_at>=w.ends_at,0,false
	  FROM public.work_next_metric_events e LEFT JOIN public.work_next_metric_windows w ON w.id=e.window_id`)
}
