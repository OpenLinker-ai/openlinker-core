package collaboration

func init() {
	nextRegisterInventory(129, "S2A", `runtime_native_bindings work_session_scopes work_fixed_audiences work_session_proposal_scopes
 work_session_previews work_session_executions`, `
 SELECT 'fresh_sessions',CASE WHEN b.enabled THEN 'active' ELSE 'retained' END,b.updated_at,false,
   a.id IS NULL OR u.id IS NULL,0::bigint,b.enabled
 FROM public.runtime_native_bindings b LEFT JOIN public.agents a ON a.id=b.agent_id
 LEFT JOIN public.users u ON u.id=b.operator_id
 UNION ALL
 SELECT 'fresh_sessions',CASE WHEN x.closed_at IS NULL THEN 'frozen' ELSE 'retained' END,x.created_at,false,
   s.id IS NULL OR b.agent_id IS NULL OR b.generation<x.native_generation OR x.incarnation>w.incarnation OR x.closed_at IS NULL AND
   (x.incarnation<>w.incarnation OR x.state='sealed' AND NOT EXISTS(SELECT FROM public.work_fixed_audiences a
      WHERE a.session_id=x.session_id AND a.generation=x.generation)),0::bigint,x.closed_at IS NULL
 FROM public.work_session_scopes x CROSS JOIN public.work_mode w LEFT JOIN public.work_sessions s ON s.id=x.session_id
 LEFT JOIN public.runtime_native_bindings b ON b.agent_id=s.agent_id
 UNION ALL
 SELECT 'fresh_sessions','retained',a.created_at,false,x.session_id IS NULL OR a.generation>x.generation,0,false
 FROM public.work_fixed_audiences a LEFT JOIN public.work_session_scopes x USING(session_id)
 UNION ALL
 SELECT CASE WHEN a.kind='files' THEN 'proposal_files' ELSE 'fresh_sessions' END,
   CASE WHEN p.state='pending' THEN 'pending' ELSE 'retained' END,coalesce(p.created_at,t.observed_at),
   p.state IS NOT DISTINCT FROM 'pending',p.id IS NULL OR b.session_id IS NULL,0,p.state IS NOT DISTINCT FROM 'pending'
 FROM public.work_session_proposal_scopes a CROSS JOIN sampled t
 LEFT JOIN public.work_session_proposals p ON p.id=a.proposal_id AND p.session_id=a.session_id
 LEFT JOIN public.work_fixed_audiences b ON b.session_id=a.session_id AND b.generation=a.generation
 UNION ALL
 SELECT CASE WHEN p.kind='files' THEN 'proposal_files' ELSE 'fresh_sessions' END,
   CASE WHEN p.consumed_at IS NULL AND p.invalidated_at IS NULL AND p.expires_at>t.observed_at THEN 'executable' ELSE 'retained' END,
   p.created_at,p.consumed_at IS NULL AND p.invalidated_at IS NULL AND p.expires_at>t.observed_at,
   p.consumed_at IS NOT NULL AND NOT EXISTS(SELECT FROM public.work_session_executions e WHERE e.preview_ref=p.preview_ref),
   0,p.consumed_at IS NULL AND p.invalidated_at IS NULL AND p.expires_at>t.observed_at
 FROM public.work_session_previews p CROSS JOIN sampled t
 UNION ALL
 SELECT CASE WHEN e.kind='files' THEN 'proposal_files' ELSE 'fresh_sessions' END,
   CASE WHEN r.status='running' AND e.revoked_at IS NOT NULL THEN 'unknown'
     WHEN r.status='running' THEN 'in_flight' ELSE 'retained' END,e.created_at,r.status IS NOT DISTINCT FROM 'running',
   r.id IS NULL OR t.id IS NULL OR b.session_id IS NULL OR p.consumed_at IS NULL
    OR e.attempt_id IS NOT NULL AND (a.id IS NULL OR a.lease_id IS DISTINCT FROM e.lease_id OR a.fencing_token IS DISTINCT FROM e.fencing_token
      OR r.latest_attempt_id IS DISTINCT FROM e.attempt_id)
    OR r.status='success' AND e.started_at IS NULL,
   0,r.status IS NOT DISTINCT FROM 'running' OR EXISTS(
     SELECT FROM public.run_cancellations c WHERE c.run_id=e.run_id AND c.state NOT IN ('stopped','too_late'))
 FROM public.work_session_executions e
 LEFT JOIN public.runs r ON r.id=e.run_id
 LEFT JOIN public.work_session_turns t ON t.run_id=e.run_id AND t.id=e.turn_id AND t.session_id=e.session_id
 LEFT JOIN public.work_fixed_audiences b ON b.session_id=e.session_id AND b.generation=e.generation
 LEFT JOIN public.work_session_previews p ON p.preview_ref=e.preview_ref AND p.session_id=e.session_id AND p.generation=e.generation
 LEFT JOIN public.run_attempts a ON a.run_id=e.run_id AND a.id=e.attempt_id`)

	nextRegisterInventory(130, "S2B", `work_proposal_uploads work_proposal_chunks work_proposal_files
 work_material_uses work_input_claims work_input_ranges`, `
 SELECT 'proposal_files',CASE WHEN u.state='closed' THEN 'cleared' ELSE 'active' END,
   u.created_at,u.state<>'closed',
   a.input_ref IS NULL OR (u.state='closed') IS DISTINCT FROM (a.released_at IS NOT NULL)
    OR u.state='uploading' AND (u.size_bytes<>a.charged_bytes OR u.digest<>a.digest OR b.amount>u.size_bytes)
    OR u.state<>'uploading' AND (u.source_removed_at IS NULL OR u.source_removed_bytes IS NULL OR u.source_removed_chunks IS NULL
     OR b.amount<>0 OR u.file_ref IS NOT NULL AND (u.source_removed_bytes<>u.size_bytes
      OR u.source_removed_chunks<>(u.size_bytes+1048575)/1048576 OR a.file_ref IS DISTINCT FROM u.file_ref
      OR u.normalized_size<>a.charged_bytes OR u.normalized_digest<>a.digest)),
   CASE WHEN u.state='uploading' THEN greatest(0,b.amount-u.size_bytes) ELSE b.amount END,
   u.state<>'closed'
 FROM public.work_proposal_uploads u LEFT JOIN public.work_material_uses a ON a.upload_id=u.upload_id AND a.kind='upload'
 CROSS JOIN LATERAL (SELECT coalesce(sum(octet_length(c.content)),0)::bigint AS amount FROM public.work_proposal_chunks c WHERE c.upload_id=u.upload_id) b
 UNION ALL
 SELECT 'proposal_files','retained',c.created_at,false,u.state IS DISTINCT FROM 'uploading'
   OR c.digest<>encode(sha256(c.content),'hex'),octet_length(c.content)-least(1048576,u.size_bytes-c.chunk_index*1048576),true
 FROM public.work_proposal_chunks c LEFT JOIN public.work_proposal_uploads u USING(upload_id)
 UNION ALL
 SELECT 'proposal_files','retained',coalesce(u.created_at,t.observed_at),false,
   u.upload_id IS NULL OR f.file_ref IS DISTINCT FROM u.file_ref OR f.digest IS DISTINCT FROM u.normalized_digest
    OR f.size_bytes IS DISTINCT FROM u.normalized_size OR p.id IS NULL,0,false
 FROM public.work_proposal_files f CROSS JOIN sampled t
 LEFT JOIN public.work_proposal_uploads u USING(upload_id)
 LEFT JOIN public.work_session_proposals p ON p.id=f.proposal_id AND p.session_id=f.session_id
 UNION ALL
 SELECT 'proposal_files',CASE WHEN a.released_at IS NULL THEN 'active' ELSE 'cleared' END,
   a.created_at,a.released_at IS NULL,
   CASE WHEN a.released_at IS NOT NULL THEN a.content IS NOT NULL OR a.removed_bytes IS NULL
    WHEN a.kind='upload' AND a.file_ref IS NULL THEN a.content IS NOT NULL
    ELSE a.content IS NULL OR encode(sha256(a.content),'hex')<>a.digest OR a.expires_at<=t.observed_at
     OR a.kind='input' AND r.status IS DISTINCT FROM 'running' END,
   CASE WHEN a.kind='upload' AND a.file_ref IS NULL THEN coalesce(octet_length(a.content),0)+coalesce(a.removed_bytes,0)
     WHEN a.released_at IS NOT NULL THEN a.charged_bytes-coalesce(a.removed_bytes,0)
     ELSE a.charged_bytes-coalesce(octet_length(a.content),0) END,a.released_at IS NULL
 FROM public.work_material_uses a CROSS JOIN sampled t LEFT JOIN public.runs r ON r.id=a.run_id
 UNION ALL
 SELECT 'proposal_files',CASE WHEN c.verified_at IS NOT NULL THEN 'retained'
    WHEN c.withheld_at IS NOT NULL THEN 'cleared' ELSE 'pending' END,coalesce(e.created_at,t.observed_at),
    c.verified_at IS NULL AND c.withheld_at IS NULL,
    c.run_id IS NULL OR e.run_id IS NULL OR e.kind IS DISTINCT FROM 'files'
    OR (e.attempt_id,e.lease_id,e.fencing_token) IS DISTINCT FROM (c.attempt_id,c.lease_id,c.fencing_token)
    OR f.total NOT BETWEEN 1 AND 3 OR a.inputs<>f.total+1 OR a.copies<>f.total
    OR c.verified_at IS NOT NULL AND EXISTS(
     SELECT FROM public.work_material_uses u WHERE u.run_id=c.run_id AND u.kind='input' AND u.charged_bytes<>(
      SELECT coalesce(sum(r.byte_length),0) FROM public.work_input_ranges r WHERE r.input_ref=u.input_ref AND r.acknowledged_at IS NOT NULL)),
    0,c.verified_at IS NULL AND c.withheld_at IS NULL
 FROM public.work_session_executions e FULL JOIN public.work_input_claims c USING(run_id)
 CROSS JOIN sampled t LEFT JOIN public.work_session_turns s ON s.id=e.turn_id
 CROSS JOIN LATERAL (SELECT count(*) AS total FROM public.work_proposal_files WHERE proposal_id=s.proposal_id) f
 CROSS JOIN LATERAL (SELECT count(*) FILTER(WHERE kind='input') AS inputs,count(*) FILTER(WHERE kind='copy') AS copies
   FROM public.work_material_uses WHERE run_id=e.run_id) a
 WHERE e.kind='files' OR c.run_id IS NOT NULL
 UNION ALL
 SELECT 'proposal_files',CASE WHEN r.acknowledged_at IS NULL THEN 'unknown' ELSE 'retained' END,r.authorized_at,
    r.acknowledged_at IS NULL AND u.released_at IS NULL,
    u.kind IS DISTINCT FROM 'input' OR r.attempt_id IS DISTINCT FROM c.attempt_id OR r.lease_id IS DISTINCT FROM c.lease_id
     OR r.fencing_token IS DISTINCT FROM c.fencing_token OR r.byte_offset<>r.expected_offset OR r.byte_offset+r.byte_length>u.charged_bytes
     OR u.content IS NOT NULL AND r.digest<>encode(sha256(substring(u.content FROM r.byte_offset::int+1 FOR r.byte_length)),'hex'),0,
    r.acknowledged_at IS NULL AND u.released_at IS NULL
 FROM (SELECT *,lag(byte_offset+byte_length,1,0::bigint) OVER(PARTITION BY input_ref ORDER BY byte_offset) AS expected_offset FROM public.work_input_ranges) r
 LEFT JOIN public.work_material_uses u USING(input_ref) LEFT JOIN public.work_input_claims c ON c.run_id=u.run_id`)
}
