package collaboration

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
)

func (a *governanceSession) unsealedFlows() (int64, error) {
	var installed bool
	if err := a.tx.QueryRow(a.ctx, "SELECT to_regclass('public.work_flows') IS NOT NULL").Scan(&installed); err != nil || !installed {
		return 0, err
	}
	var n int64
	err := a.tx.QueryRow(a.ctx, `SELECT count(*) FROM public.work_flows
	 WHERE canceled_at IS NULL AND status NOT IN ('completed','stopped','failed_final')`).Scan(&n)
	return n, err
}

func (a *governanceSession) sealRecoveredFlows() error {
	var prior int64 = -1
	for {
		n, err := a.unsealedFlows()
		if err != nil || n == 0 {
			return err
		}
		if prior >= 0 && n >= prior {
			return fail(409, "reconciliation_failed")
		}
		prior = n
		if err = a.governanceModeChanged(); err != nil {
			return err
		}
	}
}

const governanceDue = `SELECT
 (SELECT count(*) FROM public.work_items WHERE
   (frozen_at IS NOT NULL AND closed_at IS NULL AND frozen_at+interval '720 hours'<=$1)
   OR (state='draft' AND frozen_at IS NULL AND draft_until<=$1)
   OR (body_until<=$1 AND cleared_at IS NULL) OR hold_until<=$1)
 + (SELECT count(*) FROM public.work_terms t JOIN public.work_invalidations v USING(user_id,epoch) WHERE ended_at IS NULL)
 + (SELECT count(*) FROM public.work_offers WHERE closed_at IS NULL OR (closed_at<=$1::timestamptz-interval '720 hours' AND stage<>'accepted'))
 + (SELECT count(*) FROM public.work_operations WHERE retain_until<=$1)
 + (SELECT count(*) FROM public.work_creations WHERE item_id IS NULL AND deadline<=$1)
 + (SELECT count(*) FROM public.work_limits WHERE at<=$1::timestamptz-interval '1 hour')`

func (a *governanceSession) cleanRestoredItems() error {
	var prior int64 = -1
	for {
		c, err := governanceCommand(a.ctx, a.tx, a.pool, a.cfg)
		if err != nil {
			return err
		}
		c.normalizing = true
		if err = c.sweep(); err != nil {
			return err
		}
		if prior < 0 {
			rows, e := c.tx.Query(c.ctx, "SELECT id::text FROM public.work_items WHERE state='review' ORDER BY id")
			if e != nil {
				return e
			}
			items, e := pgx.CollectRows(rows, pgx.RowTo[string])
			if e != nil {
				return e
			}
			for _, ref := range items {
				if _, e = c.item(ref); e != nil {
					if p := knownProblem(e); p == nil || p.status != 404 {
						return e
					}
				}
			}
		}
		if err = c.finishChanges(); err != nil {
			return err
		}
		var remaining int64
		if err = c.tx.QueryRow(c.ctx, governanceDue, c.now).Scan(&remaining); err != nil {
			return err
		}
		if remaining == 0 {
			return nil
		}
		if prior >= 0 && remaining >= prior {
			return fail(409, "reconciliation_failed")
		}
		prior = remaining
	}
}

const governanceDifferences = `SELECT
 EXISTS(
  SELECT 1 FROM public.users u FULL JOIN public.work_accounts a ON a.user_id=u.id
  WHERE a.user_id IS NULL OR a.erased IS DISTINCT FROM (u.id IS NULL)
    OR a.eligible IS DISTINCT FROM (a.pilot AND u.id IS NOT NULL AND u.disabled_at IS NULL AND u.deleted_at IS NULL)
  UNION ALL
  SELECT 1 FROM public.work_terms t LEFT JOIN public.work_accounts a ON a.user_id=t.user_id AND a.epoch=t.epoch AND a.eligible
   WHERE t.ended_at IS NULL AND a.user_id IS NULL
  UNION ALL
  SELECT 1 FROM public.work_items i WHERE i.closed_at IS NULL AND i.frozen_at IS NULL AND NOT EXISTS (
    SELECT FROM public.work_terms t WHERE t.item_id=i.id AND t.slot='O' AND t.user_id=i.owner_id AND t.ended_at IS NULL)
 ),
 EXISTS(
  SELECT 1 FROM public.work_items i WHERE
    (i.state='review')<>EXISTS(SELECT FROM public.work_reviews q WHERE q.item_id=i.id AND q.status='pending')
    OR (i.state='accepted')<>EXISTS(SELECT FROM public.work_reviews q WHERE q.item_id=i.id AND q.status='accepted' AND q.delivery_id=i.accepted_delivery_id)
  UNION ALL
  SELECT 1 FROM public.work_deliveries d LEFT JOIN public.work_reviews q ON q.delivery_id=d.id
  LEFT JOIN public.work_decisions v ON v.review_id=q.id LEFT JOIN public.review_rounds r ON r.review_id=q.id
  LEFT JOIN public.round_results rr ON rr.round_id=r.id
  WHERE q.id IS NULL OR q.item_id<>d.item_id OR q.lead_term<>d.lead_term
     OR (q.status IN ('accepted','changes_requested'))<>((v.id IS NOT NULL)<>(rr.id IS NOT NULL))
     OR v.outcome<>q.status OR rr.verdict<>q.status
     OR (v.id IS NOT NULL AND (q.review_mode<>'single' OR q.reviewer_term<>v.actor_term))
     OR (q.review_mode='unanimous')<>(r.id IS NOT NULL)
     OR (q.status='pending' AND EXISTS(SELECT FROM public.work_recipients x JOIN public.work_terms t ON x.term_id=t.id
       WHERE x.delivery_id=d.id AND t.ended_at IS NOT NULL))
 ),
 EXISTS(
  SELECT 1 FROM public.work_items i WHERE i.hold_until<=$1 OR (i.body_until<=$1 AND i.cleared_at IS NULL)
   OR (i.cleared_at IS NOT NULL AND (i.brief IS NOT NULL OR i.brief_ref IS NOT NULL OR i.extensions<>'{}' OR i.due_at IS NOT NULL
      OR EXISTS(SELECT FROM public.work_events WHERE item_id=i.id)
      OR EXISTS(SELECT FROM public.work_usage WHERE item_id=i.id)
      OR EXISTS(SELECT FROM public.work_sources WHERE item_id=i.id)
      OR EXISTS(SELECT FROM public.work_offers WHERE item_id=i.id)
      OR EXISTS(SELECT FROM public.work_blockers WHERE item_id=i.id)
      OR EXISTS(SELECT FROM public.work_creations WHERE item_id=i.id AND initial_fingerprint IS NOT NULL)
      OR EXISTS(SELECT FROM public.work_decisions WHERE item_id=i.id AND (reason IS NOT NULL OR criterion_ids IS NOT NULL))
      OR EXISTS(
      SELECT FROM public.work_deliveries d WHERE d.item_id=i.id AND
      (d.summary IS NOT NULL OR d.findings IS NOT NULL OR d.source_fact IS NOT NULL OR d.files IS NOT NULL
         OR d.contributions IS NOT NULL OR d.brief_ref IS NOT NULL OR d.manifest_ref IS NOT NULL))))
  UNION ALL SELECT 1 FROM public.work_metric_publications p LEFT JOIN public.work_items i ON i.id=p.item_id
   WHERE i.cleared_at IS NOT NULL OR i.published_at IS NULL
 ),
 EXISTS(SELECT FROM public.work_operations WHERE state='open' OR incarnation>$2
    UNION ALL SELECT FROM public.work_previews
    UNION ALL SELECT FROM public.work_snapshots
    UNION ALL SELECT FROM public.work_run_origins
    UNION ALL SELECT FROM public.work_offers WHERE closed_at IS NULL),
 (SELECT count(*) FROM public.work_items WHERE closed_at IS NULL),
 (SELECT count(*) FROM public.work_operations WHERE state='committed'),
 (SELECT count(*) FROM public.work_decisions)+(SELECT count(*) FROM public.round_results),
 (SELECT COALESCE(sum(bytes),0)::bigint FROM public.work_usage WHERE NOT reserved),
 (SELECT COALESCE(sum(bytes),0)::bigint FROM public.work_usage WHERE reserved)`

func (a *governanceSession) lockRecoveryFacts() ([]string, error) {
	catalog, err := a.inventoryCatalog()
	if err != nil {
		return nil, err
	}
	installed, err := governanceRelations(a.ctx, a.tx)
	if err != nil {
		return nil, err
	}
	tables := []string{
		"work_accounts", "work_invalidations", "work_items", "work_terms", "work_creations", "work_offers",
		"work_blockers", "work_deliveries", "work_recipients", "work_sources", "work_reviews", "work_decisions",
		"review_rounds", "round_members", "review_votes", "round_results", "work_operations", "work_usage",
		"work_deletion_jobs", "work_previews", "work_snapshots", "work_run_origins", "work_events",
		"work_metric_publications", "work_metric_waits",
	}
	for _, rule := range governanceOptionalCounts {
		if installed[rule.table] {
			tables = append(tables, rule.table)
		}
	}
	for _, name := range []string{"work_flow_interrupts", "work_stages", "work_gates", "work_delivery_files", "work_file_limits",
		"work_file_chunks", "interaction_requests", "work_sessions", "work_plans", "work_plan_connections", "work_plan_objects",
		"work_plan_bindings", "work_plan_deliveries", "work_inbox_state", "part_links", "assembly_selections"} {
		if installed[name] {
			tables = append(tables, name)
		}
	}
	tables = append(tables, catalog.tables...)
	for name := range installed {
		if strings.HasPrefix(name, "work_") || strings.HasPrefix(name, "part_") || strings.HasPrefix(name, "assembly_") || strings.HasPrefix(name, "round_") {
			tables = append(tables, name)
		}
	}
	for _, name := range []string{"users", "inclusions", "collaboration_grants", "delivery_targets", "agent_action_approval_requests",
		"interaction_attempt_policies", "interaction_policies", "interaction_requests", "run_interaction_policies",
		"runs", "run_artifacts", "run_artifact_chunks", "run_attempts", "run_authorization_basis", "run_cancellations",
		"run_deliveries", "run_delegations", "run_event_retention_watermarks", "external_execution_keys", "external_executions",
		"external_execution_cancellations", "workflow_stage_incidents", "workflow_step_launches", "workflow_step_stops",
		"workflow_run_cancellations", "workflow_runs", "workflow_private_runs", "workflow_private_children"} {
		if installed[name] {
			tables = append(tables, name)
		}
	}
	slices.Sort(tables)
	tables = slices.Compact(tables)
	for k, name := range tables {
		tables[k] = pgx.Identifier{"public", name}.Sanitize()
	}
	if _, err = a.tx.Exec(a.ctx, "SET LOCAL TIME ZONE 'UTC'"); err != nil {
		return nil, err
	}
	if _, err = a.tx.Exec(a.ctx, "LOCK TABLE "+strings.Join(tables, ",")+" IN SHARE MODE"); err != nil {
		return nil, err
	}
	return tables, nil
}

func (a *governanceSession) checkDigest(report M, tables []string) (string, error) {
	h := sha256.New()
	h.Write(canonical(report))
	for _, table := range tables {
		h.Write([]byte(table))
		row := "to_jsonb(r)"
		filter := ""
		switch table {
		case (pgx.Identifier{"public", "work_file_chunks"}).Sanitize():
			row = "jsonb_build_array(object_id,upload_generation,chunk_index,chunk_sha256,sha256(content))"
		case (pgx.Identifier{"public", "users"}).Sanitize():
			row = "jsonb_build_array(id,disabled_at,deleted_at,token_version)"
		case (pgx.Identifier{"public", "work_deletion_jobs"}).Sanitize():
			if report["retained"] != nil {
				filter = " WHERE completed_at IS NOT NULL"
			}
		case (pgx.Identifier{"public", "work_next_instances"}).Sanitize():
			if report["retained"] != nil {
				filter = " WHERE retired_at IS NOT NULL"
			}
			if report["begin_sha256"] != nil {
				row = "CASE WHEN retired_at IS NULL THEN to_jsonb(r)-'heartbeat_at' ELSE to_jsonb(r) END"
			}
		}
		rows, err := a.tx.Query(a.ctx, "SELECT sha256(convert_to(("+row+")::text,'UTF8')) AS fingerprint FROM "+table+" r"+filter+" ORDER BY fingerprint")
		if err != nil {
			return "", err
		}
		var digest []byte
		if _, err = pgx.ForEachRow(rows, []any{&digest}, func() error {
			h.Write(digest)
			return nil
		}); err != nil {
			return "", err
		}
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func (a *governanceSession) reconcile() (M, error) {
	if num(a.anchor, "mode_epoch") != a.modeEpoch {
		return nil, fail(409, "old_generation")
	}
	tables, err := a.lockRecoveryFacts()
	if err != nil {
		return nil, err
	}
	if err = a.validateSource(nil); err != nil {
		return nil, err
	}
	if err := a.resample(); err != nil {
		return nil, err
	}
	if err := a.reconcileNextEvidence(); err != nil {
		return nil, err
	}
	var identity, delivery, storage, execution bool
	var open, tickets, decisions, ordinary, reserved int64
	if err := a.tx.QueryRow(a.ctx, governanceDifferences, a.now, a.incarnation).Scan(
		&identity, &delivery, &storage, &execution, &open, &tickets, &decisions, &ordinary, &reserved); err != nil {
		return nil, err
	}
	if identity || delivery || storage || execution {
		return nil, fail(409, "reconciliation_failed")
	}
	pending, err := a.unsealedFlows()
	if err != nil {
		return nil, err
	}
	if pending != 0 {
		return nil, fail(409, "reconciliation_failed")
	}
	if err = a.checkRestoredFiles(); err != nil {
		return nil, err
	}
	if installed, err := planStorage(a.command); err != nil {
		return nil, err
	} else if installed {
		var openSource bool
		if err = a.tx.QueryRow(a.ctx, `SELECT EXISTS (
		 SELECT FROM public.work_plan_connections WHERE revoked_at IS NULL
		 UNION ALL SELECT FROM public.work_plan_objects WHERE revoked_at IS NULL
		 UNION ALL SELECT FROM public.work_plan_bindings WHERE ended_at IS NULL
		 UNION ALL SELECT FROM public.work_plan_jobs WHERE source='external' AND processed_at IS NULL
		 )`).Scan(&openSource); err != nil {
			return nil, err
		}
		if openSource {
			return nil, fail(409, "reconciliation_failed")
		}
	}
	counts, _, err := governanceCounts(a.ctx, a.tx)
	if err != nil {
		return nil, err
	}
	if counts["in_flight"].Count > 0 || counts["inbound"].Count > 0 || counts["revocations"].Count > 0 {
		return nil, fail(409, "reconciliation_failed")
	}
	report := M{"incarnation": a.incarnation, "mode_epoch": a.modeEpoch, "begin_sha256": a.anchor["begin_sha256"],
		"open_items": open, "committed_tickets": tickets, "decisions": decisions, "ordinary_bytes": ordinary, "reserved_bytes": reserved,
		"pending_deletions": counts["pending_deletions"].Count, "deletion_receipts": counts["deletion_receipts"].Count,
		"unknown_executions": counts["unknown_executions"].Count, "stops": counts["stops"].Count, "extensions": counts["extensions"].Count}
	source := obj(a.anchor, "source")
	if str(source, "state") == "matched" {
		report["checkpoint_sha256"] = source["checkpoint_sha256"]
	}
	balance, err := a.catalog.inventory(a.ctx, a.tx, a.now, a.anchor["reviewer"])
	if err != nil {
		return nil, err
	}
	if balance.missing != 0 || balance.unsafe != 0 {
		return nil, fail(409, "reconciliation_failed")
	}
	report["next"] = balance.report
	report["check_sha256"], err = a.checkDigest(report, tables)
	if err != nil {
		return nil, err
	}
	return report, nil
}
