package collaboration

func init() {
	nextRegisterInventory(127, "G3", `work_required_items work_required_previews work_required_eligibilities
 work_proof_guards work_proof_sources work_proof_dependencies work_proof_losses work_protected_assemblies
 work_delivery_attestations work_required_ballots`, `
 SELECT 'required_checks',CASE WHEN i.closed_at IS NULL THEN 'active' ELSE 'retained' END,
   k.published_at,i.closed_at IS NULL,i.id IS NULL OR g.id IS NULL OR NOT g.required,0::bigint,false
 FROM public.work_required_items k LEFT JOIN public.work_items i ON i.id=k.item_id
 LEFT JOIN public.work_check_groups g ON g.id=k.group_id AND g.item_id=k.item_id
 UNION ALL
 SELECT 'required_checks','unknown',t.observed_at,true,true,0,true
 FROM public.work_check_groups g CROSS JOIN sampled t WHERE g.required AND NOT EXISTS(
  SELECT FROM public.work_required_items k WHERE k.group_id=g.id AND k.item_id=g.item_id)
 UNION ALL
 SELECT 'required_checks',CASE WHEN unused THEN 'executable' ELSE 'retained' END,
   created_at,unused,false,0,unused
 FROM (
  SELECT created_at,used_at IS NULL AND expires_at>t.observed_at AS unused FROM public.work_required_previews CROSS JOIN sampled t
  UNION ALL
  SELECT created_at,used_at IS NULL AND expires_at>t.observed_at FROM public.work_required_eligibilities CROSS JOIN sampled t
 ) p
 UNION ALL
 SELECT 'required_checks','retained',created_at,false,false,0,false FROM public.work_proof_guards
 UNION ALL
 SELECT 'required_checks',CASE WHEN gap THEN 'unknown' WHEN leased THEN 'in_flight' ELSE 'retained' END,
   registered,leased OR gap,gap,0,leased
 FROM (
  SELECT g.created_at AS registered,s.lease_until IS NOT NULL AS leased,
   s.external AND (s.gaps OR s.covered_through IS NULL OR s.covered_through<=t.observed_at-interval '300 seconds'
    OR s.covered_through>t.observed_at) AND EXISTS(SELECT FROM public.work_proof_dependencies d WHERE d.scope_id=s.scope_id) AS gap
  FROM public.work_proof_sources s JOIN public.work_proof_guards g USING(scope_id) CROSS JOIN sampled t
 ) sources
 UNION ALL
 SELECT 'required_checks','retained',d.registered_at,false,s.scope_id IS NULL,0,false
 FROM public.work_proof_dependencies d LEFT JOIN public.work_proof_sources s USING(scope_id)
 UNION ALL
 SELECT 'required_checks',CASE WHEN applied_at IS NULL THEN 'pending' ELSE 'cleared' END,
   confirmed_at,applied_at IS NULL,false,0,applied_at IS NULL FROM public.work_proof_losses
 UNION ALL
 SELECT 'required_checks',CASE WHEN a.closed_at IS NULL THEN 'frozen' ELSE 'retained' END,
   a.updated_at,a.closed_at IS NULL,a.closed_at IS NULL AND (d.id IS NULL OR d.closed_at IS NOT NULL OR a.content_rev<>d.content_rev
   OR a.original_version<>d.version OR a.lead_term<>d.coordinator_term OR a.scopes IS DISTINCT FROM
    (SELECT array_agg(scope_id ORDER BY scope_id COLLATE "C") FROM public.work_proof_dependencies WHERE proof_ref=a.proof_ref)),0,false
 FROM public.work_protected_assemblies a LEFT JOIN public.assembly_drafts d ON d.id=a.draft_id AND d.item_id=a.item_id
 UNION ALL
 SELECT 'required_checks',CASE WHEN a.cleared_at IS NULL THEN 'retained' ELSE 'cleared' END,
   a.disclosed_at,false,d.id IS NULL OR a.cleared_at IS NULL AND a.scopes IS DISTINCT FROM
    (SELECT array_agg(scope_id ORDER BY scope_id COLLATE "C") FROM public.work_proof_dependencies WHERE proof_ref=a.proof_ref),0,false
 FROM public.work_delivery_attestations a LEFT JOIN public.work_deliveries d ON d.id=a.delivery_id AND d.item_id=a.item_id AND d.version=a.version
 UNION ALL
 SELECT 'required_checks','retained',b.verified_at,false,a.delivery_id IS NULL,0,false
 FROM public.work_required_ballots b LEFT JOIN public.work_delivery_attestations a USING(item_id,delivery_id)`)
}
