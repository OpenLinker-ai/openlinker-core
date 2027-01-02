package collaboration

func init() {
	nextRegisterInventory(120, "ART", `runtime_artifact_sources runtime_artifact_parts runtime_artifact_publications runtime_artifact_corrections`, `
	SELECT 'sessions',CASE WHEN s.state='pending' AND s.expected_tail IS NOT NULL THEN 'pending'
	      WHEN s.state='pending' THEN 'active' ELSE 'retained' END,
	    s.created_at,s.state='pending' AND s.expected_tail IS NOT NULL,
	    s.deployment<>m.deployment OR s.incarnation>m.incarnation OR
	      (s.state='ok')<>(p.source_id IS NOT NULL) OR
	      (s.state='ok' AND (s.incarnation<>m.incarnation OR s.digest IS DISTINCT FROM p.digest
	        OR s.projected_through IS DISTINCT FROM s.expected_tail OR s.artifact_id IS NULL OR s.source_artifact_id IS NULL
	        OR a.run_id IS DISTINCT FROM s.run_id OR a.source_artifact_id IS DISTINCT FROM s.source_artifact_id
	        OR s.part_count<>(SELECT count(*) FROM public.runtime_artifact_parts t WHERE t.source_id=s.id))) OR
	      (s.state='conflict' AND s.revision>1 AND NOT EXISTS
	        (SELECT FROM public.runtime_artifact_corrections c WHERE c.source_id=s.id AND c.revision=s.revision)),
	    0::bigint,s.state IN ('pending','ok')
	  FROM public.runtime_artifact_sources s CROSS JOIN public.work_mode m
	  LEFT JOIN public.runtime_artifact_publications p ON p.source_id=s.id LEFT JOIN public.run_artifacts a ON a.id=s.artifact_id
	UNION ALL
	SELECT 'sessions','retained',s.created_at,false,s.id IS NULL OR (x.origin='stream' AND
	  (e.id IS NULL OR e.run_id IS DISTINCT FROM s.run_id OR e.attempt_id IS DISTINCT FROM s.attempt_id)),0,false
	  FROM public.runtime_artifact_parts x LEFT JOIN public.runtime_artifact_sources s ON s.id=x.source_id
	  LEFT JOIN public.run_events e ON e.id=x.event_id
	UNION ALL
	SELECT 'sessions','retained',p.published_at,false,s.id IS NULL OR s.state<>'ok' OR p.revision<>s.revision
	     OR p.digest<>sha256(convert_to(p.body,'UTF8')),p.size_bytes::bigint-octet_length(p.body),true
	  FROM public.runtime_artifact_publications p LEFT JOIN public.runtime_artifact_sources s ON s.id=p.source_id
	UNION ALL
	SELECT 'sessions','retained',c.corrected_at,false,s.id IS NULL OR s.revision<>c.revision OR s.state<>'conflict'
	     OR s.reason<>c.reason,0,false FROM public.runtime_artifact_corrections c LEFT JOIN public.runtime_artifact_sources s ON s.id=c.source_id`)

	nextRegisterInventory(121, "APR", `interaction_receipt_control interaction_receipts`, `
	SELECT 'interactions','retained',coalesce(c.installed_at,m.updated_at),false,
	     c.deployment IS DISTINCT FROM m.deployment OR c.installed_at>t.observed_at
	      OR c.drain_pending AND m.ready AND m.verified AND m.mode<>'blocked',0::bigint,false
	  FROM public.work_mode m CROSS JOIN sampled t LEFT JOIN public.interaction_receipt_control c ON c.singleton WHERE m.singleton
	UNION ALL
	SELECT 'interactions',CASE WHEN r.ack_state='unknown' THEN 'unknown' ELSE 'retained' END,r.decided_at,false,
	    r.deployment<>m.deployment OR i.id IS NULL OR r.actor_id<>i.actor_id OR r.kind<>i.kind
	    OR r.decided_at>t.observed_at OR r.retain_until<=t.observed_at
	    OR (i.answered_at IS NOT NULL AND (i.answered_at<>r.decided_at OR i.answered_by IS DISTINCT FROM i.actor_id))
	    OR r.decision IS DISTINCT FROM CASE WHEN i.decision='answer' THEN 'responded' WHEN i.decision IS NOT NULL THEN i.decision
	      WHEN i.status='expired' THEN 'expired' WHEN i.status IN ('aborted','canceled') THEN 'canceled' END
	    OR r.ack_state IS DISTINCT FROM CASE WHEN i.acknowledged_at IS NOT NULL THEN 'delivered'
	      WHEN i.status='answered' THEN 'pending' ELSE 'unknown' END,0,false
	  FROM public.interaction_receipts r CROSS JOIN public.work_mode m CROSS JOIN sampled t LEFT JOIN public.interaction_requests i ON i.id=r.request_ref
	UNION ALL
	SELECT 'interactions',CASE WHEN i.status IN ('pending','answered') THEN 'pending'
	       WHEN i.status='execution_unknown' THEN 'unknown' WHEN i.status='started' AND child.finished_at IS NULL
	       THEN 'in_flight' ELSE 'retained' END,
	    i.created_at,i.status IN ('pending','answered','execution_unknown') OR i.status='started' AND child.finished_at IS NULL,
	    (i.answered_at>=c.installed_at AND i.answered_at>t.observed_at-interval '720 hours' AND r.request_ref IS NULL) IS TRUE
	      OR (i.status='started' AND (i.child_run_id IS NULL OR child.id IS NULL
	        OR call.parent_run_id IS DISTINCT FROM i.run_id OR call.parent_attempt_id IS DISTINCT FROM i.attempt_id)),
	    0,(i.status IN ('pending','answered') OR i.status IN ('execution_unknown','delivered','started') AND i.closed_reason IS NULL)
	      AND (i.body->>'_control_epoch') IS DISTINCT FROM m.control_epoch::text
	  FROM public.interaction_requests i CROSS JOIN public.work_mode m CROSS JOIN sampled t
	  CROSS JOIN public.interaction_receipt_control c LEFT JOIN public.interaction_receipts r ON r.request_ref=i.id
	  LEFT JOIN public.runs child ON child.id=i.child_run_id
	  LEFT JOIN public.run_mcp_tool_calls call ON call.run_id=i.child_run_id`)
}
