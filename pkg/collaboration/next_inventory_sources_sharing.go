package collaboration

func init() {
	nextRegisterInventory(128, "S1", `work_source_policy work_source_rights work_source_declarations work_share_invitations
 work_share_applications work_share_previews work_share_snapshots work_share_recipients`, `
 SELECT 'snapshots','retained',updated_at,false,false,0::bigint,false FROM public.work_source_policy
 UNION ALL
 SELECT 'snapshots','retained',r.created_at,false,r.deployment<>w.deployment OR r.policy_generation>p.generation,0,false
 FROM public.work_source_rights r CROSS JOIN public.work_mode w CROSS JOIN public.work_source_policy p
 UNION ALL
 SELECT 'snapshots','retained',d.created_at,false,r.source_ref IS NULL OR r.deployment<>d.deployment
   OR r.author_id<>d.author_id OR r.source_version<>d.source_version,0,false
 FROM public.work_source_declarations d LEFT JOIN public.work_source_rights r USING(source_ref)
 UNION ALL
 SELECT 'snapshots',CASE WHEN i.state IN ('issued','pending') THEN 'pending' ELSE 'retained' END,
   i.created_at,i.state IN ('issued','pending') AND i.expires_at>t.observed_at,
   i.deployment<>m.deployment OR i.incarnation>m.incarnation OR
    (i.state='pending' AND NOT EXISTS(SELECT FROM public.work_share_applications a WHERE a.invitation_id=i.id)),
   0,i.state IN ('issued','pending')
 FROM public.work_share_invitations i CROSS JOIN public.work_mode m CROSS JOIN sampled t
 UNION ALL
 SELECT 'snapshots','retained',a.created_at,false,i.id IS NULL OR i.author_id<>a.author_id,0,false
 FROM public.work_share_applications a LEFT JOIN public.work_share_invitations i ON i.id=a.invitation_id
 UNION ALL
 SELECT 'snapshots',CASE WHEN p.expires_at>t.observed_at THEN 'executable' ELSE 'retained' END,
   p.created_at,p.expires_at>t.observed_at,p.deployment<>w.deployment OR p.incarnation>w.incarnation,0,true
 FROM public.work_share_previews p CROSS JOIN sampled t CROSS JOIN public.work_mode w
 UNION ALL
 SELECT 'snapshots',CASE WHEN s.closed_at IS NOT NULL THEN 'cleared' WHEN s.expires_at<=t.observed_at THEN 'unknown' ELSE 'active' END,
   s.created_at,s.body IS NOT NULL OR s.closed_at IS NULL,
   s.deployment<>m.deployment OR d.id IS NULL OR r.source_ref IS NULL OR a.id IS NULL OR u.snapshot_id IS NULL
   OR (s.closed_at IS NULL AND (s.body IS NULL OR s.expires_at<=t.observed_at OR d.expires_at<=t.observed_at
    OR d.revoked_at IS NOT NULL OR r.expires_at<=t.observed_at OR r.revoked_at IS NOT NULL OR r.changed_at IS NOT NULL
    OR p.singleton IS NULL OR NOT p.allowed OR r.policy_generation<>p.generation
    OR sender.user_id IS NULL OR recipient.user_id IS NULL OR sender.epoch<>s.author_epoch OR recipient.epoch<>s.recipient_epoch
    OR sender.erased OR recipient.erased OR NOT sender.eligible OR NOT recipient.eligible))
   OR (s.closed_at IS NOT NULL AND (s.body IS NOT NULL OR NOT EXISTS(SELECT FROM public.work_deletion_jobs j
    WHERE j.id=s.medium_ref AND j.medium='snapshot' AND j.locator IS NULL AND j.completed_at IS NOT NULL AND j.receipt='deleted'))),
   s.body_bytes::bigint-coalesce(octet_length(s.body),0),false
 FROM public.work_share_snapshots s CROSS JOIN sampled t CROSS JOIN public.work_mode m
 LEFT JOIN public.work_source_declarations d ON d.id=s.declaration_id
 LEFT JOIN public.work_source_rights r ON r.source_ref=d.source_ref
 LEFT JOIN public.work_source_policy p ON p.singleton
 LEFT JOIN public.work_share_applications a ON a.id=s.application_id AND a.author_id=s.author_id AND a.recipient_id=s.recipient_id
 LEFT JOIN public.work_share_recipients u ON u.snapshot_id=s.id AND u.recipient_id=s.recipient_id AND u.recipient_epoch=s.recipient_epoch
 LEFT JOIN public.work_accounts sender ON sender.user_id=s.author_id
 LEFT JOIN public.work_accounts recipient ON recipient.user_id=s.recipient_id
 UNION ALL
 SELECT 'snapshots','retained',u.created_at,false,s.id IS NULL,0,false
 FROM public.work_share_recipients u LEFT JOIN public.work_share_snapshots s ON s.id=u.snapshot_id`)

	nextRegisterInventory(131, "S3", `work_review_anchors work_review_mappings`, `
 SELECT 'annotations','retained',a.created_at,false,
   a.deployment<>w.deployment OR i.id IS NULL OR d.id IS NULL OR c.id IS NULL OR d.findings IS NULL
    OR i.cleared_at IS NOT NULL OR (i.body_until IS NOT NULL AND i.body_until<=t.observed_at),
   0::bigint,false
 FROM public.work_review_anchors a CROSS JOIN sampled t CROSS JOIN public.work_mode w
 LEFT JOIN public.work_items i ON i.id=a.item_id
 LEFT JOIN public.work_deliveries d ON d.item_id=a.item_id AND d.id=a.source_delivery_id AND d.version=a.source_revision
 LEFT JOIN public.work_comments c ON c.delivery_id=a.source_delivery_id AND c.id=a.comment_id AND c.criterion_id=a.criterion_id
 UNION ALL
 SELECT 'annotations','retained',m.created_at,false,
   a.id IS NULL OR d.id IS NULL OR d.findings IS NULL OR m.mapping_revision<1,0,false
 FROM public.work_review_mappings m
 LEFT JOIN public.work_review_anchors a ON a.id=m.anchor_id AND a.item_id=m.item_id AND a.comment_id=m.comment_id
 LEFT JOIN public.work_deliveries d ON d.id=m.target_delivery_id AND d.item_id=m.item_id AND d.version=m.target_revision`)
}
