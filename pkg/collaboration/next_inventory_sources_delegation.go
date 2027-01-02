package collaboration

func init() {
	nextRegisterInventory(134, "D1", `runtime_delegation_policy runtime_delegation_pilots runtime_delegation_targets
 runtime_delegation_authorizations runtime_delegation_approved_slots runtime_delegation_operations`, `
 SELECT 'delegation',CASE WHEN mode='on' THEN 'active' ELSE 'retained' END,updated_at,false,false,0::bigint,mode='on'
 FROM public.runtime_delegation_policy
 UNION ALL
 SELECT 'delegation',CASE WHEN enabled THEN 'active' ELSE 'retained' END,updated_at,false,false,0,enabled
 FROM public.runtime_delegation_pilots
 UNION ALL
 SELECT 'delegation',CASE WHEN x.readonly_verified THEN 'active' ELSE 'retained' END,x.updated_at,false,
   x.native_generation IS NOT NULL AND (b.agent_id IS NULL OR b.generation<x.native_generation),0,x.readonly_verified
 FROM public.runtime_delegation_targets x
 LEFT JOIN public.runtime_native_bindings b ON b.agent_id=x.target_agent_id AND b.operator_id=x.operator_id
 UNION ALL
 SELECT 'delegation',CASE WHEN a.state='consumed' THEN 'in_flight'
   WHEN a.state IN ('previewed','authorized') AND a.expires_at>t.observed_at THEN 'executable' ELSE 'retained' END,
   a.issued_at,a.state='consumed' OR (a.state IN ('previewed','authorized') AND a.expires_at>t.observed_at),
   a.incarnation>m.incarnation OR a.control_epoch>m.control_epoch OR s.slots<>a.slot_count
   OR s.highest<>a.slot_count OR s.charge>a.cost_cap
   OR a.parent_run_id IS NOT NULL AND r.id IS NULL
   OR a.parent_attempt_id IS NOT NULL AND NOT EXISTS(SELECT FROM public.run_attempts x
      WHERE x.run_id=a.parent_run_id AND x.id=a.parent_attempt_id),
   0,a.state IN ('previewed','authorized','consumed')
 FROM public.runtime_delegation_authorizations a CROSS JOIN public.work_mode m CROSS JOIN sampled t
 LEFT JOIN public.runs r ON r.id=a.parent_run_id
 CROSS JOIN LATERAL (SELECT count(*) AS slots,max(ordinal) AS highest,sum(cost_units) AS charge
   FROM public.runtime_delegation_approved_slots WHERE preview_ref=a.preview_ref) s
 UNION ALL
 SELECT 'delegation','frozen',coalesce(a.issued_at,t.observed_at),false,
   a.preview_ref IS NULL OR x.target_agent_id IS NULL OR x.generation<s.target_generation,0,false
 FROM public.runtime_delegation_approved_slots s CROSS JOIN sampled t
 LEFT JOIN public.runtime_delegation_authorizations a USING(preview_ref)
 LEFT JOIN public.runtime_delegation_targets x ON x.deployment_id=s.deployment_id
   AND x.parent_agent_id=s.parent_agent_id AND x.target_agent_id=s.target_agent_id
 UNION ALL
 SELECT 'delegation','retained',o.created_at,false,a.preview_ref IS NULL OR a.incarnation<>o.incarnation,0,false
 FROM public.runtime_delegation_operations o LEFT JOIN public.runtime_delegation_authorizations a
 ON a.preview_ref=o.preview_ref AND a.deployment_id=o.deployment_id AND a.actor_id=o.actor_id`)

	nextRegisterInventory(135, "D2", `runtime_delegation_queue runtime_delegation_batches runtime_delegation_capacity
 runtime_delegation_slots runtime_delegation_events runtime_delegation_joins runtime_delegation_waiters`, `
 SELECT 'delegation','retained',coalesce(q.granted_at,p.updated_at,t.observed_at),false,
   p.deployment_id IS NULL,0::bigint,false
 FROM public.runtime_delegation_queue q CROSS JOIN sampled t LEFT JOIN public.runtime_delegation_policy p USING(deployment_id)
 UNION ALL
 SELECT 'delegation',CASE WHEN w.expires_at>t.observed_at THEN 'pending' ELSE 'cleared' END,
   w.checked_at,w.expires_at>t.observed_at,b.batch_ref IS NULL OR att.id IS NULL OR att.runtime_session_id IS DISTINCT FROM a.runtime_session_id
    OR w.expires_at<=w.checked_at OR w.expires_at>w.checked_at+interval '1 second',0,w.expires_at>t.observed_at
 FROM public.runtime_delegation_waiters w CROSS JOIN sampled t
 LEFT JOIN public.runtime_delegation_batches b ON b.batch_ref=w.batch_ref
 LEFT JOIN public.runtime_session_attachments att ON att.id=w.attachment_id
 LEFT JOIN public.run_attempts a ON a.id=b.parent_attempt_id AND a.run_id=b.parent_run_id
 UNION ALL
 SELECT 'delegation',CASE WHEN b.finished_at IS NOT NULL THEN 'cleared' WHEN b.state='stopping' THEN 'unknown'
   WHEN b.state='reserved' THEN 'pending' ELSE 'in_flight' END,
   b.reserved_at,b.finished_at IS NULL,
   a.preview_ref IS NULL OR a.authorization_ref IS DISTINCT FROM b.authorization_ref
    OR a.parent_run_id IS DISTINCT FROM b.parent_run_id OR a.parent_attempt_id IS DISTINCT FROM b.parent_attempt_id
    OR s.slots<>a.slot_count OR c.groups<>1 OR c.slots<>a.slot_count
    OR b.finished_at IS NOT NULL AND (s.pending>0 OR c.open_slots>0),0,b.finished_at IS NULL
 FROM public.runtime_delegation_batches b LEFT JOIN public.runtime_delegation_authorizations a USING(preview_ref)
 CROSS JOIN LATERAL (SELECT count(*) AS slots,count(*) FILTER(WHERE finished_at IS NULL) AS pending
   FROM public.runtime_delegation_slots WHERE batch_ref=b.batch_ref) s
 CROSS JOIN LATERAL (SELECT count(*) FILTER(WHERE kind='group') AS groups,count(*) FILTER(WHERE kind='slot') AS slots,
     count(*) FILTER(WHERE kind='slot' AND (active OR released_at IS NULL)) AS open_slots
   FROM public.runtime_delegation_capacity WHERE batch_ref=b.batch_ref) c
 UNION ALL
 SELECT 'delegation',CASE WHEN u.unconfirmed THEN 'unknown' WHEN c.active THEN 'active'
    WHEN c.kind='single' AND c.released_at IS NOT NULL AND NOT EXISTS(
     SELECT FROM public.runtime_delegation_authorizations a WHERE a.parent_run_id=c.parent_run_id)
    AND (r.error_code='STOP_UNCONFIRMED' OR EXISTS(SELECT FROM public.run_attempts x WHERE x.run_id=c.child_run_id
     AND x.accepted_at IS NOT NULL AND x.outcome IN ('lease_expired','timeout','result_unknown'))
     OR EXISTS(SELECT FROM public.run_cancellations x WHERE x.run_id=c.child_run_id AND x.state<>'stopped')) THEN 'retained'
    WHEN c.released_at IS NOT NULL THEN 'cleared'
    WHEN c.kind='slot' THEN 'pending' ELSE 'retained' END,
   c.reserved_at,u.unconfirmed OR c.kind='slot' AND (c.active OR c.released_at IS NULL OR c.consumed_units+c.returned_units<>c.cost_units),
   c.kind='slot' AND (s.work_ref IS NULL OR s.child_run_id IS DISTINCT FROM c.child_run_id
     OR c.released_at IS NOT NULL AND (c.active OR c.consumed_units+c.returned_units<>c.cost_units))
    OR c.child_run_id IS NOT NULL AND d.parent_run_id IS DISTINCT FROM c.parent_run_id,0,
    u.unconfirmed OR c.kind='slot' AND (c.active OR c.released_at IS NULL)
 FROM public.runtime_delegation_capacity c LEFT JOIN public.runtime_delegation_slots s USING(work_ref)
 LEFT JOIN public.run_delegations d ON d.child_run_id=c.child_run_id
 LEFT JOIN public.runs r ON r.id=c.child_run_id
 CROSS JOIN LATERAL (SELECT c.kind='single' AND c.active AND (r.id IS NULL OR r.status<>'running'
    OR EXISTS(SELECT FROM public.run_attempts x WHERE x.run_id=c.child_run_id AND x.accepted_at IS NOT NULL
     AND x.finished_at IS NOT NULL AND x.outcome IN ('lease_expired','timeout','result_unknown'))) AS unconfirmed) u
 UNION ALL
 SELECT 'delegation',CASE WHEN s.state IN ('unknown','stop_requested') THEN 'unknown' WHEN s.finished_at IS NOT NULL THEN 'cleared'
   WHEN s.state='reserved' THEN 'pending' ELSE 'in_flight' END,
   coalesce(b.reserved_at,t.observed_at),s.finished_at IS NULL,
   b.batch_ref IS NULL OR c.work_ref IS NULL OR c.kind<>'slot' OR c.batch_ref<>s.batch_ref
    OR c.child_run_id IS DISTINCT FROM s.child_run_id OR c.cost_units IS DISTINCT FROM p.cost_units
    OR s.needs_input AND (s.state<>'reserved' OR s.fence=0 OR s.permit_until IS NOT NULL OR s.child_run_id IS NOT NULL OR c.active)
    OR s.child_run_id IS NOT NULL AND d.parent_run_id IS DISTINCT FROM b.parent_run_id
    OR s.child_attempt_id IS NOT NULL AND NOT EXISTS(SELECT FROM public.run_attempts a
       WHERE a.run_id=s.child_run_id AND a.id=s.child_attempt_id),0,s.finished_at IS NULL
 FROM public.runtime_delegation_slots s CROSS JOIN sampled t LEFT JOIN public.runtime_delegation_batches b USING(batch_ref)
 LEFT JOIN public.runtime_delegation_capacity c ON c.work_ref=s.work_ref
 LEFT JOIN public.runtime_delegation_approved_slots p ON p.preview_ref=s.preview_ref AND p.ordinal=s.ordinal
    AND p.slot=s.slot AND p.target_agent_id=s.target_agent_id
 LEFT JOIN public.run_delegations d ON d.child_run_id=s.child_run_id
 UNION ALL
 SELECT 'delegation','retained',e.occurred_at,false,b.batch_ref IS NULL,0,false
 FROM public.runtime_delegation_events e LEFT JOIN public.runtime_delegation_batches b USING(batch_ref)
 UNION ALL
 SELECT 'delegation',CASE WHEN j.settled_at IS NULL THEN 'pending' ELSE 'cleared' END,j.first_seen,
   j.settled_at IS NULL,b.batch_ref IS NULL OR (b.parent_run_id,b.parent_attempt_id)
     IS DISTINCT FROM (j.parent_run_id,j.parent_attempt_id) OR j.group_revision>b.revision,0,j.settled_at IS NULL
 FROM public.runtime_delegation_joins j LEFT JOIN public.runtime_delegation_batches b USING(batch_ref)`)
}
