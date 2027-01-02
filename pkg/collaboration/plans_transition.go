package collaboration

import "strings"

const planPersonalTransition = `
SELECT 'term'::text AS category,t.term_ref::text AS reference,
 CASE WHEN t.ended_at IS NOT NULL OR i.closed_at IS NOT NULL OR i.frozen_at IS NOT NULL OR i.body_until<=$3
 OR i.state='draft' AND i.draft_until<=$3 THEN 'ended' ELSE 'valid' END AS status,
 'self'::text AS responsible,COALESCE(t.ended_at,i.closed_at,t.started_at) AS at
 FROM work_terms t JOIN work_items i ON i.id=t.item_id
 WHERE t.user_id=$1 AND t.epoch=$2 AND (i.hold_until IS NULL OR i.hold_until>$3)
UNION ALL
SELECT 'offer',o.closure_ref,
 CASE WHEN o.closed_at IS NOT NULL OR o.expires_at<=$3 OR o.invite_epoch<>$5 OR i.closed_at IS NOT NULL
 OR i.frozen_at IS NOT NULL OR a.id IS NULL OR (o.applicant_id IS NOT NULL AND applicant.user_id IS NULL) THEN 'ended'
 WHEN o.stage IN ('verified','applied') THEN 'holder_action' ELSE 'valid' END,
 CASE WHEN o.stage='verified' THEN 'applicant' ELSE 'item_owner' END,COALESCE(o.closed_at,o.created_at)
 FROM work_offers o JOIN work_items i ON i.id=o.item_id
 LEFT JOIN work_terms a ON a.id=o.owner_term AND a.ended_at IS NULL
 LEFT JOIN work_accounts applicant ON applicant.user_id=o.applicant_id AND applicant.epoch=o.applicant_epoch AND applicant.eligible
 WHERE ((a.user_id=$1 AND a.epoch=$2) OR (o.applicant_id=$1 AND o.applicant_epoch=$2))
 AND (i.hold_until IS NULL OR i.hold_until>$3)
UNION ALL
SELECT 'agent',a.id::text,CASE WHEN a.lifecycle_status='active' THEN 'valid' ELSE 'ended' END,
 'agent_owner',a.updated_at FROM agents a WHERE a.creator_id=$1
UNION ALL
SELECT 'credential',t.id::text,CASE WHEN t.revoked_at IS NOT NULL OR t.expires_at<=$3 THEN 'ended' ELSE 'valid' END,
 'credential_owner',COALESCE(t.revoked_at,t.updated_at,t.created_at) FROM user_tokens t WHERE t.user_id=$1
UNION ALL
SELECT 'agent_credential',t.id::text,CASE WHEN t.status='revoked' OR t.revoked_at IS NOT NULL OR t.expires_at<=$3 THEN 'ended'
 WHEN t.status='pending_registration' OR a.lifecycle_status IS DISTINCT FROM 'active' THEN 'holder_action' ELSE 'valid' END,
 'credential_owner',COALESCE(t.revoked_at,t.redeemed_at,t.created_at)
 FROM agent_tokens t LEFT JOIN agents a ON a.id=t.agent_id AND a.creator_id=t.creator_user_id WHERE t.creator_user_id=$1
UNION ALL
SELECT 'grant',g.id::text||'.v'||g.version,
 CASE WHEN g.status IN ('revoked','expired','declined') OR g.status IN ('pending','invited') AND g.expires_at<=$3 THEN 'ended'
 WHEN g.status='pending' OR a.lifecycle_status IS DISTINCT FROM 'active' OR own.id IS NULL OR
 (g.grantee_id IS NOT NULL AND recipient.id IS NULL) THEN 'holder_action' ELSE 'valid' END,
 'agent_owner',COALESCE(g.revoked_at,g.expired_at,g.decided_at,g.applied_at,g.created_at)
 FROM collaboration_grants g LEFT JOIN agents a ON a.id=g.resource_id AND a.creator_id=g.owner_id
 LEFT JOIN users own ON own.id=g.owner_id AND own.disabled_at IS NULL AND own.deleted_at IS NULL
 LEFT JOIN users recipient ON recipient.id=g.grantee_id AND recipient.disabled_at IS NULL AND recipient.deleted_at IS NULL
 WHERE (g.owner_id=$1 AND a.creator_id=$1) OR g.grantee_id=$1
UNION ALL
SELECT 'copy',r.delivery_id::text,'valid','recipient',d.created_at
 FROM work_terms t JOIN work_recipients r ON r.term_id=t.id AND r.item_id=t.item_id
 JOIN work_deliveries d ON d.id=r.delivery_id JOIN work_items i ON i.id=t.item_id
 WHERE t.user_id=$1 AND t.epoch=$2 AND t.ended_at IS NULL AND i.cleared_at IS NULL AND (i.body_until IS NULL OR i.body_until>$3)
 AND i.accepted_delivery_id=r.delivery_id
UNION ALL
SELECT 'source',s.source_id::text,CASE WHEN s.status='running' THEN 'needs_check' ELSE 'valid' END,
 'execution_owner',COALESCE(s.finished_at,s.created_at)
 FROM work_run_origins s WHERE $6 AND s.user_id=$1 AND s.epoch=$2 AND s.expires_at>$3 AND s.incarnation=$4
 AND (s.basis<>'grant' OR ($7 AND EXISTS(SELECT 1 FROM collaboration_grants g WHERE g.id=s.grant_id
 AND g.version=s.grant_version AND g.status='active' AND g.grantee_id=$1 AND g.resource_id=s.agent_id)))
`

const planDirectoryTransition = `
SELECT 'roster',COALESCE(e.id,m.id)::text,
 CASE WHEN m.ended_at IS NOT NULL OR m.expires_at<=$3 OR r.closed_at IS NOT NULL THEN 'ended'
 WHEN m.role='invited' THEN 'holder_action'
 WHEN NOT EXISTS(SELECT 1 FROM work_roster_members a LEFT JOIN work_plan_principals p ON p.user_id=a.user_id
 WHERE a.roster_id=r.id AND a.role='manager' AND a.ended_at IS NULL AND a.account_generation=COALESCE(p.generation,1))
 THEN 'needs_check' ELSE 'valid' END,
 CASE WHEN m.role='invited' THEN 'self' ELSE 'roster_manager' END,COALESCE(e.created_at,m.ended_at,m.joined_at,m.invited_at)
 FROM work_roster_members m JOIN work_rosters r ON r.id=m.roster_id
 LEFT JOIN work_plan_principals g ON g.user_id=m.user_id
 LEFT JOIN LATERAL (SELECT x.id,x.created_at FROM work_roster_events x WHERE x.membership_id=m.id
 AND x.kind IN ('leave','remove','disabled','expired','close') ORDER BY x.created_at DESC,x.id LIMIT 1) e ON true
 WHERE m.user_id=$1 AND m.account_generation=COALESCE(g.generation,1)
`

const planInclusionTransition = `
SELECT 'inclusion',k.id::text||'.v'||k.version,
 CASE WHEN k.closed_at IS NOT NULL OR k.expires_at<=$3 OR i.frozen_at IS NOT NULL OR i.closed_at IS NOT NULL
 OR d.closed_at IS NOT NULL OR d.expires_at<=$3 OR d.content_rev<>k.content_rev THEN 'ended'
 WHEN k.state='proposed' THEN 'holder_action' ELSE 'valid' END,
 'self',COALESCE(k.closed_at,k.agreed_at,k.created_at)
 FROM inclusions k JOIN assembly_drafts d ON d.id=k.draft_id AND d.item_id=k.item_id
 JOIN work_items i ON i.id=k.item_id
 WHERE k.author_id=$1 AND k.author_epoch=$2 AND (k.retire_at IS NULL OR k.retire_at>$3)
 AND i.cleared_at IS NULL AND (i.body_until IS NULL OR i.body_until>$3)
`

const planScheduleTransition = `
SELECT 'plan',p.id::text,
 CASE WHEN NOT p.enabled OR p.incarnation<>$4 OR p.deleted_at IS NOT NULL THEN 'ended'
 WHEN p.goal='agent' AND NOT EXISTS(SELECT 1 FROM agents a WHERE a.id=(r.template->>'agent_id')::uuid
 AND a.lifecycle_status='active' AND NOT a.browser_execution_profile AND (a.creator_id=$1 OR a.visibility IN ('public','unlisted')))
 THEN 'holder_action' ELSE 'valid' END,'plan_owner',p.updated_at
 FROM work_plans p JOIN work_plan_rules r ON r.plan_id=p.id AND r.version=p.rule_version
 LEFT JOIN work_plan_principals g ON g.user_id=p.owner_id WHERE p.owner_id=$1 AND (p.owner_epoch=$2 OR p.goal='agent')
 AND p.account_generation=COALESCE(g.generation,1)
UNION ALL
SELECT 'period',p.id::text||'/'||o.period_key||COALESCE('/'||o.manual_id::text,''),
 CASE WHEN o.status='needs_check' OR o.status='pending' AND o.launch_deadline<=$3 THEN 'needs_check'
 WHEN o.status IN ('missed','skipped_overlap') OR o.resolved_at<=$3 OR i.closed_at<=$3 THEN 'ended'
 WHEN o.status='created' AND o.item_id IS NULL AND o.run_id IS NULL AND o.resolved_at IS NULL THEN 'needs_check'
 ELSE 'valid' END,'plan_owner',COALESCE(r.finished_at,i.closed_at,o.chosen_at)
 FROM work_plans p JOIN work_plan_occurrences o ON o.plan_id=p.id
 LEFT JOIN work_plan_principals g ON g.user_id=p.owner_id LEFT JOIN runs r ON r.id=o.run_id AND r.user_id=p.owner_id
 LEFT JOIN work_items i ON i.id=o.item_id AND i.owner_id=p.owner_id
 WHERE p.owner_id=$1 AND (p.owner_epoch=$2 OR p.goal='agent') AND p.account_generation=COALESCE(g.generation,1)
UNION ALL
SELECT 'connection',s.id::text,CASE WHEN s.expires_at<=$3 OR s.revoked_at IS NOT NULL THEN 'ended' ELSE 'valid' END,
 'connection_owner',COALESCE(s.revoked_at,s.created_at)
 FROM work_plan_connections s WHERE s.owner_id=$1 AND s.owner_epoch=$2 AND s.created_at<=$3
UNION ALL
SELECT 'binding',b.id::text,CASE WHEN b.ended_at IS NOT NULL OR s.expires_at<=$3 OR s.revoked_at IS NOT NULL
 OR s.created_at>$3 OR o.revoked_at IS NOT NULL OR o.approved_at>$3 OR p.deleted_at IS NOT NULL THEN 'ended'
 WHEN NOT p.enabled OR p.incarnation<>$4 THEN 'holder_action' ELSE 'valid' END,
 'plan_owner',COALESCE(b.ended_at,b.bound_at) FROM work_plan_bindings b
 JOIN work_plan_connections s ON s.id=b.connection_id JOIN work_plan_objects o ON o.connection_id=b.connection_id AND o.object_ref=b.object_ref
 JOIN work_plans p ON p.id=b.plan_id WHERE p.owner_id=$1 AND s.owner_id=$1 AND p.owner_epoch=$2 AND s.owner_epoch=$2
UNION ALL
SELECT 'source_event',d.id::text,'needs_check','connection_owner',d.received_at
 FROM work_plan_deliveries d JOIN work_plan_connections s ON s.id=d.connection_id
 JOIN work_plan_objects o ON o.connection_id=s.id AND o.object_ref=d.object_ref
 WHERE s.owner_id=$1 AND s.owner_epoch=$2 AND s.revoked_at IS NULL AND s.created_at<=$3 AND s.expires_at>$3
 AND o.revoked_at IS NULL AND o.approved_at<=$3 AND d.received_at>$3::timestamptz-interval '720 hours'
 AND NOT EXISTS(SELECT 1 FROM work_plan_jobs j WHERE j.delivery_ref=d.id)
`

const planSessionsTransition = `
SELECT 'session',s.id::text,CASE WHEN s.state='archived' THEN 'ended'
 WHEN NOT EXISTS(SELECT 1 FROM agents a WHERE a.id=s.agent_id AND a.lifecycle_status='active'
 AND (a.creator_id=$1 OR a.visibility IN ('public','unlisted') OR EXISTS(
 SELECT 1 FROM collaboration_grants g WHERE g.resource_id=a.id AND g.grantee_id=$1 AND g.status='active')))
 THEN 'holder_action' ELSE 'valid' END,'session_owner',s.updated_at
 FROM work_sessions s WHERE s.owner_id=$1 AND s.owner_epoch=$2
UNION ALL
SELECT 'session_member',m.id::text,CASE WHEN m.ended_at IS NOT NULL OR s.state='archived'
 OR m.status<>'active' AND (m.expires_at<=$3 OR m.invite_epoch<>$5) OR a.user_id IS NULL
 OR (m.user_id IS NOT NULL AND u.user_id IS NULL) THEN 'ended'
 WHEN m.status='applied' THEN 'holder_action' ELSE 'valid' END,
 'session_owner',COALESCE(m.ended_at,m.confirmed_at,m.applied_at,m.created_at)
 FROM work_session_members m JOIN work_sessions s ON s.id=m.session_id
 LEFT JOIN work_accounts a ON a.user_id=s.owner_id AND a.epoch=s.owner_epoch AND a.eligible
 LEFT JOIN work_accounts u ON u.user_id=m.user_id AND u.epoch=m.epoch AND u.eligible
 WHERE (s.owner_id=$1 AND s.owner_epoch=$2) OR (m.user_id=$1 AND m.epoch=$2)
`

const planFlowsTransition = `
SELECT 'flow',f.id::text,CASE WHEN f.status IN ('completed','stopped','failed_final') THEN 'ended'
 WHEN f.status IN ('reconciling','stopping') OR EXISTS(SELECT 1 FROM work_launches l WHERE l.flow_id=f.id AND l.state='unknown') THEN 'needs_check'
 WHEN f.paused OR f.incarnation<>$4 OR f.status IN ('planning','ready_for_executor','needs_replan') THEN 'holder_action' ELSE 'valid' END,
 'executor',f.updated_at FROM work_flows f JOIN work_terms t ON t.id=f.executor_term AND t.item_id=f.item_id AND t.slot='L'
 JOIN work_sessions s ON s.id=f.session_id
 WHERE t.user_id=$1 AND t.epoch=$2 AND t.ended_at IS NULL AND s.owner_id=$1 AND s.owner_epoch=$2 AND s.state='active'
`

const planInteractionsTransition = `
SELECT 'interaction',q.id::text,CASE WHEN q.status='execution_unknown' THEN 'needs_check'
 WHEN q.status='pending' AND q.deadline>$3 AND r.status='running' THEN 'holder_action'
 WHEN q.status IN ('answered','started') AND r.status='running' THEN 'valid' ELSE 'ended' END,
 CASE WHEN q.credential_owner=$1 THEN 'credential_owner'
 WHEN q.kind='approval' AND p.owner_id=$1 THEN 'agent_owner' ELSE 'execution_owner' END,COALESCE(q.answered_at,q.created_at)
 FROM interaction_requests q JOIN runs r ON r.id=q.run_id
 JOIN run_interaction_policies p ON p.run_id=q.run_id AND p.version=q.policy_version
 WHERE q.actor_id=$1 AND (q.credential_owner=$1 OR r.user_id=$1 OR p.owner_id=$1)
`

func planTransition(c *command) (M, error) {
	if e := planQueries(c, false); e != nil {
		return nil, e
	}
	if _, e := planCheckAccount(c, c.actor, c.epoch, false); e != nil {
		return nil, e
	}
	if e := c.resample(); e != nil {
		return nil, e
	}
	queries := []string{planPersonalTransition}
	for _, section := range []struct{ feature, table, query string }{
		{"rosters", "work_rosters", planDirectoryTransition},
		{"parts", "inclusions", planInclusionTransition},
		{"plans", "work_plans", planScheduleTransition},
		{"sessions", "work_sessions", planSessionsTransition},
		{"flows", "work_flows", planFlowsTransition},
		{"interactions", "interaction_requests", planInteractionsTransition},
	} {
		if c.feature(section.feature) == "disabled" || section.feature == "flows" && c.feature("sessions") == "disabled" {
			continue
		}
		var available bool
		if e := c.tx.QueryRow(c.ctx, "SELECT to_regclass($1) IS NOT NULL", "public."+section.table).Scan(&available); e != nil {
			return nil, e
		}
		if available && section.feature == "plans" {
			if e := planRunEvidence(c, c.actor); e != nil {
				return nil, e
			}
		}
		if available {
			queries = append(queries, section.query)
		}
	}
	q := `SELECT jsonb_build_object('category',category,'reference',reference,'status',status,'responsible',responsible,'at',at)
	 FROM (` + strings.Join(queries, " UNION ALL ") + `) facts
	 ORDER BY CASE status WHEN 'needs_check' THEN 0 WHEN 'holder_action' THEN 1 WHEN 'valid' THEN 2 ELSE 3 END,at DESC,category,reference`
	return planPage(c, q, c.actor, c.epoch, c.now, c.incarnation, c.inviteEpoch, c.sources, c.p1Sources)
}
