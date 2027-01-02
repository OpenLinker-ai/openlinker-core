package collaboration

func init() {
	nextRegisterInventory(132, "LOGIN", `web_login_instances login_revocations web_login_handoffs`, `
 SELECT 'login',CASE WHEN l.state='revoked' THEN 'cleared' WHEN l.absolute_end>t.observed_at THEN 'active' ELSE 'retained' END,
   l.issued_at,l.state='active',l.deployment<>m.deployment OR l.incarnation>m.incarnation
   OR l.state='active' AND (l.incarnation<>m.incarnation OR u.id IS NULL OR u.token_version<>l.token_version
    OR u.disabled_at IS NOT NULL OR a.user_id IS NULL OR a.epoch<>l.user_epoch OR a.erased),
   0::bigint,l.state='active'
 FROM public.web_login_instances l CROSS JOIN sampled t CROSS JOIN public.work_mode m
 LEFT JOIN public.users u ON u.id=l.user_id LEFT JOIN public.work_accounts a ON a.user_id=l.user_id
 UNION ALL
 SELECT 'login',CASE WHEN c.consumed_at IS NULL AND c.expires_at>t.observed_at THEN 'executable' ELSE 'cleared' END,
   c.created_at,c.consumed_at IS NULL AND c.expires_at>t.observed_at,l.login_ref IS NULL OR c.expires_at>l.absolute_end
    OR l.state='revoked' AND c.consumed_at IS NULL AND c.expires_at>t.observed_at,0,c.consumed_at IS NULL AND c.expires_at>t.observed_at
 FROM public.login_revocations c CROSS JOIN sampled t LEFT JOIN public.web_login_instances l USING(login_ref)
 UNION ALL
 SELECT 'login',CASE WHEN live THEN 'executable' ELSE 'retained' END,least(expires_at,observed_at),live,broken,0,live
 FROM (SELECT h.expires_at,t.observed_at,h.expires_at>t.observed_at AND h.deployment=m.deployment
    AND h.incarnation=m.incarnation AND h.control_epoch=m.control_epoch AS live,
    h.deployment<>m.deployment OR h.incarnation>m.incarnation OR h.control_epoch>m.control_epoch AS broken
  FROM public.web_login_handoffs h CROSS JOIN public.work_mode m CROSS JOIN sampled t) handoffs`)

	nextRegisterInventory(133, "H", `work_device_authority work_device_subscriptions work_device_intents work_delivery_queue`, `
 SELECT 'push','retained',a.changed_at,false,a.deployment<>w.deployment,0::bigint,false
 FROM public.work_device_authority a CROSS JOIN public.work_mode w
 UNION ALL
 SELECT 'push',CASE WHEN d.state='active' THEN 'active' ELSE 'cleared' END,
  d.created_at,d.state='active',l.login_ref IS NULL OR d.expires_at>l.absolute_end OR
   (d.state='active' AND (l.state<>'active' OR l.user_id<>d.user_id OR l.generation<>d.login_generation OR l.user_epoch<>d.user_epoch
     OR l.token_version<>d.token_version OR l.site<>d.site OR l.deployment<>d.deployment OR l.incarnation<>d.incarnation
     OR d.credentials IS NULL OR d.endpoint_digest IS NULL OR a.singleton IS NULL OR a.credential_generation<d.credential_generation
     OR a.credential_generation=d.credential_generation AND a.key_digest IS DISTINCT FROM d.key_digest))
   OR (d.state='disabled' AND (d.credentials IS NOT NULL OR d.endpoint_digest IS NOT NULL OR d.disabled_at IS NULL)),
   0,d.state='active'
 FROM public.work_device_subscriptions d LEFT JOIN public.web_login_instances l USING(login_ref)
 LEFT JOIN public.work_device_authority a ON a.singleton AND a.deployment=d.deployment
 UNION ALL
 SELECT 'push','retained',i.created_at,false,false,0,false FROM public.work_device_intents i
 UNION ALL
 SELECT 'push',CASE WHEN q.state='unknown' THEN 'unknown' WHEN q.state='queued' THEN 'pending'
   WHEN q.state IN ('leased','sending') THEN 'in_flight' ELSE 'cleared' END,
   q.created_at,q.state IN ('queued','leased','sending'),
   d.device_id IS NULL OR i.notice_ref IS NULL OR d.user_id<>i.user_id OR d.user_epoch<>i.user_epoch
   OR q.state IN ('queued','leased','sending') AND (d.state<>'active' OR q.subscription_version<>d.revision)
   OR (q.state IN ('leased','sending'))<>(q.lease_until IS NOT NULL)
   OR (q.state IN ('accepted','unknown','failed','suppressed'))<>(q.completed_at IS NOT NULL)
   OR (q.state='accepted')<>(q.accepted_at IS NOT NULL) OR q.state='unknown' AND q.released_at IS NULL
   OR d.state<>'active' AND q.locator_digest IS NOT NULL,0,q.state IN ('queued','leased','sending')
 FROM public.work_delivery_queue q LEFT JOIN public.work_device_subscriptions d USING(device_id)
 LEFT JOIN public.work_device_intents i USING(notice_ref)`)
}
