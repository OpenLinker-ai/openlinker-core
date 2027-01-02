package collaboration

func init() {
	nextRegisterInventory(125, "G1", `work_check_links work_check_connections work_connection_grants work_check_policies work_check_groups
		work_check_targets work_check_observations work_check_receipts work_target_contacts work_check_previews`, `
	SELECT 'tracking',CASE WHEN l.used_at IS NULL AND l.expires_at>t.observed_at THEN 'executable' ELSE 'retained' END,
	    l.created_at,l.used_at IS NULL AND l.expires_at>t.observed_at,l.deployment<>m.deployment OR l.incarnation>m.incarnation,
	    0::bigint,l.used_at IS NULL FROM public.work_check_links l CROSS JOIN public.work_mode m CROSS JOIN sampled t
	UNION ALL
	SELECT 'tracking',CASE WHEN x.revoked_at IS NULL AND x.expires_at>t.observed_at THEN 'active' ELSE 'retained' END,
	    x.verified_at,x.revoked_at IS NULL AND x.expires_at>t.observed_at,
	    x.deployment<>m.deployment OR x.incarnation>m.incarnation OR x.revoked_at IS NOT NULL AND x.credential_ref IS NOT NULL
	    OR x.revoked_at IS NULL AND (a.user_id IS NULL OR x.epoch>a.epoch OR x.incarnation<>m.incarnation),
	    0,x.revoked_at IS NULL OR x.credential_ref IS NOT NULL
	  FROM public.work_check_connections x CROSS JOIN public.work_mode m CROSS JOIN sampled t LEFT JOIN public.work_accounts a ON a.user_id=x.actor
	UNION ALL
	SELECT 'tracking',CASE WHEN g.revoked_at IS NULL AND g.expires_at>t.observed_at THEN 'active' ELSE 'retained' END,
	    g.verified_at,false,x.id IS NULL OR g.revoked_at IS NULL AND x.revoked_at IS NOT NULL,0,g.revoked_at IS NULL
	  FROM public.work_connection_grants g CROSS JOIN sampled t LEFT JOIN public.work_check_connections x
	    ON x.id=g.connection_ref AND x.scope_epoch=g.scope_epoch
	UNION ALL
	SELECT 'tracking','retained',p.registered_at,false,i.id IS NULL OR i.cleared_at IS NOT NULL AND p.settings<>'{}'::jsonb,
	    0,false FROM public.work_check_policies p LEFT JOIN public.work_items i ON i.id=p.item_id
	UNION ALL
	SELECT 'tracking',CASE WHEN g.ended_at IS NOT NULL THEN 'cleared' WHEN g.connection_ref IS NULL THEN 'frozen' ELSE 'active' END,
	    g.created_at,g.ended_at IS NULL,
	    p.id IS NULL OR g.ended_at IS NULL AND (i.closed_at IS NOT NULL OR i.cleared_at IS NOT NULL
	      OR g.lead_term IS NOT NULL AND (l.id IS NULL OR l.ended_at IS NOT NULL)
	      OR g.connection_ref IS NOT NULL AND x.id IS NULL),
	    0,g.connection_ref IS NOT NULL
	  FROM public.work_check_groups g LEFT JOIN public.work_check_policies p ON p.id=g.policy_ref AND p.required=g.required
	  LEFT JOIN public.work_items i ON i.id=g.item_id LEFT JOIN public.work_terms l ON l.id=g.lead_term AND l.item_id=g.item_id
	  LEFT JOIN public.work_check_connections x ON x.id=g.connection_ref
	UNION ALL
	SELECT 'tracking',CASE WHEN x.lease_until>t.observed_at THEN 'in_flight' WHEN g.ended_at IS NULL
	       AND x.covered_seq<x.dirty_seq THEN 'pending' ELSE 'retained' END,x.planned_at,
	    coalesce(x.lease_until>t.observed_at,false),
	    g.id IS NULL OR x.covered_seq>x.dirty_seq OR x.freshness='current' AND
	     (o.id IS NULL OR o.target_id<>x.id OR o.evidence_epoch<>x.evidence_epoch OR o.observed_at>t.observed_at
	       OR o.evidence_digest IS DISTINCT FROM x.evidence_digest),0,x.lease_until IS NOT NULL
	  FROM public.work_check_targets x CROSS JOIN sampled t LEFT JOIN public.work_check_groups g ON g.id=x.group_id
	  LEFT JOIN public.work_check_observations o ON o.id=x.observation_ref
	UNION ALL
	SELECT 'tracking','retained',o.observed_at,false,x.id IS NULL OR o.evidence_epoch>x.evidence_epoch
	       OR o.generation>x.generation OR o.covered_seq>x.dirty_seq,0,false
	  FROM public.work_check_observations o LEFT JOIN public.work_check_targets x ON x.id=o.target_id
	UNION ALL
	SELECT 'tracking','retained',r.accepted_at,false,r.accepted_at>t.observed_at,0,false FROM public.work_check_receipts r CROSS JOIN sampled t
	UNION ALL
	SELECT 'tracking',CASE WHEN r.remind_at IS NOT NULL THEN 'pending' ELSE 'retained' END,r.contacted_at,
	    r.remind_at IS NOT NULL,o.id IS NULL OR r.target_id<>o.target_id,0,r.remind_at IS NOT NULL
	  FROM public.work_target_contacts r LEFT JOIN public.work_check_observations o ON o.id=r.observation_ref
	UNION ALL
	SELECT p.purpose,CASE WHEN p.used_at IS NULL AND p.expires_at>t.observed_at THEN 'executable' ELSE 'retained' END,
	    p.created_at,p.used_at IS NULL AND p.expires_at>t.observed_at,p.created_at>t.observed_at,0,p.used_at IS NULL
	  FROM public.work_check_previews p CROSS JOIN sampled t`)

	nextRegisterInventory(126, "G2", `work_regression_manifests work_regression_budgets work_regression_custody
		work_regression_runs work_dispatch_permits`, `
	SELECT 'regression','retained',m.created_at,false,g.id IS NULL OR i.cleared_at IS NOT NULL AND m.payload<>'{}'::jsonb,
	    0::bigint,false FROM public.work_regression_manifests m LEFT JOIN public.work_check_groups g ON g.id=m.group_id
	  LEFT JOIN public.work_items i ON i.id=g.item_id
	UNION ALL
	SELECT 'regression',CASE WHEN b.reserved>0 THEN 'pending' ELSE 'retained' END,b.created_at,false,
	    b.used<>r.accepted OR b.reserved<>r.reserved OR b.last_seq<>r.n OR b.last_seq<>r.last_seq
	    OR b.used+b.reserved>3 OR i.id IS NULL OR i.cleared_at IS NOT NULL AND b.checkouts<>'[]'::jsonb,0,b.reserved>0
	  FROM public.work_regression_budgets b LEFT JOIN public.work_items i ON i.id=b.item_id
	  CROSS JOIN LATERAL (SELECT count(*) AS n,count(accepted_at) AS accepted,
	      count(*) FILTER (WHERE cleared_at IS NULL AND accepted_at IS NULL) AS reserved,coalesce(max(seq),0) AS last_seq
	    FROM public.work_regression_runs WHERE group_id=b.group_id) r
	UNION ALL
	SELECT 'regression',CASE WHEN c.cleared_at IS NOT NULL THEN 'cleared' WHEN r.id IS NOT NULL THEN 'retained'
	         WHEN c.receipt_ref IS NULL THEN 'unknown' ELSE 'in_flight' END,c.created_at,
	    c.cleared_at IS NULL AND r.id IS NULL,
	    c.cleared_at IS NULL AND r.id IS NULL AND c.detached_at IS NULL OR
	     c.receipt_ref IS NOT NULL AND (c.detached_at IS NULL OR c.receipt_ref='' OR EXISTS
	      (SELECT FROM public.work_regression_custody x WHERE x.receipt_ref=c.receipt_ref AND x.business_key<>c.business_key)),
	    0,c.cleared_at IS NULL AND r.id IS NULL AND c.receipt_ref IS NULL
	  FROM public.work_regression_custody c LEFT JOIN public.work_regression_runs r USING(business_key)
	UNION ALL
	SELECT 'regression',CASE WHEN r.cleared_at IS NOT NULL THEN 'cleared' WHEN r.status IN ('unknown','quarantined') THEN 'unknown'
	      WHEN r.permitted_at IS NULL THEN 'executable' ELSE 'in_flight' END,r.created_at,r.cleared_at IS NULL,
	    c.business_key IS NULL OR c.provider_ref<>r.provider_ref OR c.remote_ref IS DISTINCT FROM r.remote_ref
	      OR (c.cleared_at IS NULL)<>(r.cleared_at IS NULL) OR m.manifest_ref IS NULL OR r.incarnation>w.incarnation
	      OR (r.permitted_at IS NULL)<>(p.run_ref IS NULL) OR p.issued_at IS DISTINCT FROM r.permitted_at
	      OR r.status='verified' AND (r.accepted_at IS NULL OR r.ended_at IS NULL OR r.cleared_at IS NULL),
	    0,r.lease_until IS NOT NULL OR r.applicable OR (r.cleared_at IS NULL AND
	      (r.permitted_at IS NULL OR r.stop_requested_at IS NULL OR r.status<>'stop_requested'))
	  FROM public.work_regression_runs r CROSS JOIN public.work_mode w LEFT JOIN public.work_regression_custody c USING(business_key)
	  LEFT JOIN public.work_regression_manifests m ON m.group_id=r.group_id AND m.manifest_ref=r.manifest_ref
	  LEFT JOIN public.work_dispatch_permits p ON p.run_ref=r.id
	UNION ALL
	SELECT 'regression','retained',p.issued_at,false,r.id IS NULL OR p.seq<>r.seq OR p.group_id<>r.group_id
	    OR p.lease_generation>r.lease_generation OR p.issued_at IS DISTINCT FROM r.permitted_at,
	    0,r.lease_generation=p.lease_generation AND p.expires_at>t.observed_at AND r.cleared_at IS NULL
	  FROM public.work_dispatch_permits p CROSS JOIN sampled t LEFT JOIN public.work_regression_runs r ON r.id=p.run_ref`)
}
