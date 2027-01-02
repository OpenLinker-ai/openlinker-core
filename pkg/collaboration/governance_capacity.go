package collaboration

import (
	"time"

	"github.com/jackc/pgx/v5"
)

const capacityLedger = `
 WITH per_item AS (
    SELECT item_id,coalesce(sum(bytes) FILTER(WHERE NOT reserved),0) ordinary,
        coalesce(sum(bytes) FILTER(WHERE reserved),0) delivery
    FROM public.work_usage WHERE item_id IS NOT NULL GROUP BY item_id
 )
 SELECT count(*) FILTER(WHERE ordinary>$1::bigint) ordinary_items_over_limit,
        count(*) FILTER(WHERE delivery>$2::bigint) delivery_items_over_limit,
        coalesce(sum(greatest(0,$2::bigint-coalesce(delivery,0))) FILTER(WHERE i.closed_at IS NULL),0)::bigint remaining_delivery_bytes,
        (SELECT count(*) FROM (SELECT user_id FROM public.work_usage WHERE NOT reserved GROUP BY user_id HAVING sum(bytes)>$3::bigint) a) accounts_over_limit
 FROM public.work_items i LEFT JOIN per_item p ON p.item_id=i.id`

const capacityPreviews = `
 SELECT count(*) AS rows,count(*) FILTER(WHERE used_at IS NULL AND expires_at>$1) unexpired_unused,
        coalesce(sum(octet_length(bindings)),0) binding_bytes,
        pg_total_relation_size('public.work_previews') allocated_bytes
 FROM public.work_previews`

const capacitySnapshots = `
 SELECT count(*) AS rows,count(*) FILTER(WHERE expires_at>$1) unexpired,
        coalesce(sum(octet_length(item_refs::text)),0) item_ref_bytes,
        (SELECT count(*) FROM public.work_inbox_snapshots) inbox_rows,
        (SELECT count(*) FROM public.work_inbox_segments) segments,
        (SELECT coalesce(sum(octet_length(refs::text)),0) FROM public.work_inbox_segments) segment_ref_bytes,
        (SELECT count(*) FROM public.work_inbox_pages) pages,
        pg_total_relation_size('public.work_snapshots')+pg_total_relation_size('public.work_inbox_snapshots')+
        pg_total_relation_size('public.work_inbox_pages')+pg_total_relation_size('public.work_inbox_segments') allocated_bytes
 FROM public.work_snapshots`

const capacityTickets = `
 SELECT count(*) AS rows,
        count(*) FILTER(WHERE state='open' AND NOT reserved AND admit_until>$1) ordinary_open,
        count(*) FILTER(WHERE state='open' AND reserved AND admit_until>$1) control_open,
        count(*) FILTER(WHERE state='open' AND admit_until<=$1) expired_open,
        count(*) FILTER(WHERE state='committed') committed,
        coalesce(sum(octet_length(result::text)),0) result_bytes,
        pg_total_relation_size('public.work_operations') allocated_bytes
 FROM public.work_operations`

const capacityReceipts = `
 WITH refs AS (
   SELECT 'delivery' kind,receipt_ref ref FROM public.work_deliveries
   UNION ALL SELECT 'decision',decision_ref FROM public.work_decisions
   UNION ALL SELECT 'decision',decision_ref FROM public.round_results
   UNION ALL SELECT 'deletion',receipt FROM public.work_deletion_jobs WHERE completed_at IS NOT NULL
 )
 SELECT count(*) FILTER(WHERE kind='delivery') deliveries,count(*) FILTER(WHERE kind='decision') decisions,
        count(*) FILTER(WHERE kind='deletion') deletions,coalesce(sum(octet_length(ref)),0) reference_bytes,
        (SELECT count(*) FROM public.work_deletion_jobs WHERE completed_at IS NULL) pending_deletions,
        pg_total_relation_size('public.work_deliveries')+pg_total_relation_size('public.work_decisions')+
        pg_total_relation_size('public.round_results')+pg_total_relation_size('public.work_deletion_jobs') allocated_bytes
 FROM refs`

const capacityEvents = `
 SELECT (SELECT count(*) FROM public.work_events) AS rows,count(*) outbox_rows,
        count(*) FILTER(WHERE completed_at IS NULL) outbox_pending,
        pg_total_relation_size('public.work_events')+pg_total_relation_size('public.work_outbox') allocated_bytes
 FROM public.work_outbox`

const capacityFiles = `
 WITH erasure AS (
   SELECT count(*) FILTER(WHERE completed_at IS NULL) reserved_objects,
          coalesce(sum(reserved_bytes) FILTER(WHERE completed_at IS NULL),0)::bigint reserved_bytes,
          coalesce(sum(reserved_bytes) FILTER(WHERE requested_at IS NOT NULL AND completed_at IS NULL),0)::bigint queued_bytes,
          coalesce(sum(removed_bytes),0)::bigint removed_bytes
   FROM public.work_file_erasure
 ), chunks AS (
   SELECT count(*) chunk_count,coalesce(sum(octet_length(content)),0) chunk_bytes FROM public.work_file_chunks
 )
 SELECT e.*,c.*,e.reserved_bytes-c.chunk_bytes unfilled_bytes,
        l.deployment_bytes deployment_limit_bytes,l.deployment_objects deployment_limit_objects,
        pg_total_relation_size('public.work_files')+pg_total_relation_size('public.work_file_chunks')+
        pg_total_relation_size('public.work_delivery_files')+pg_total_relation_size('public.work_file_erasure')+
        pg_total_relation_size('public.work_file_limits') allocated_bytes
 FROM erasure e CROSS JOIN chunks c CROSS JOIN public.work_file_limits l WHERE l.singleton`

const capacityControl = `
 SELECT (SELECT count(*) FROM public.work_terms WHERE ended_at IS NULL) AS exit,
        count(*) FILTER(WHERE closed_at IS NULL) AS closure,
        count(*)+(SELECT count(*) FROM public.work_deletion_jobs WHERE completed_at IS NULL)+
            (SELECT count(*) FROM public.work_file_erasure WHERE completed_at IS NULL) AS delete,
        count(*) FILTER(WHERE closed_at IS NULL)+count(*) FILTER(WHERE state='review') AS decision,
        coalesce(sum(reviewer_count) FILTER(WHERE closed_at IS NULL),0)::bigint+
            coalesce(sum(reviewer_count) FILTER(WHERE state='review'),0)::bigint AS vote
 FROM public.work_items`

func (a *governanceSession) capacityReport(at time.Time) (M, error) {
	report, err := governanceCapacity(a.ctx, a.tx)
	if err != nil {
		return nil, err
	}
	report["inventory_complete"], report["physical_verified"] = false, false
	report["account_limit_bytes"], report["item_limit_bytes"], report["delivery_limit_bytes"] = workAccountLimit, workItemLimit, workDeliveryReserve
	installed, err := governanceRelations(a.ctx, a.tx)
	if err != nil {
		return nil, err
	}
	for _, table := range []string{"work_file_limits", "work_files", "work_delivery_files", "work_file_chunks", "work_file_erasure",
		"work_inbox_snapshots", "work_inbox_pages", "work_inbox_segments", "work_outbox"} {
		if !installed[table] {
			return report, nil
		}
	}
	for _, section := range []struct {
		key, query string
		args       []any
	}{
		{"", capacityLedger, []any{workItemLimit, workDeliveryReserve, workAccountLimit}},
		{"previews", capacityPreviews, []any{at}},
		{"snapshots", capacitySnapshots, []any{at}},
		{"tickets", capacityTickets, []any{at}},
		{"receipts", capacityReceipts, nil},
		{"events", capacityEvents, nil},
		{"files", capacityFiles, nil},
		{"control_counts", capacityControl, nil},
	} {
		rows, err := a.tx.Query(a.ctx, section.query, section.args...)
		if err != nil {
			return nil, err
		}
		data, err := pgx.CollectExactlyOneRow(rows, pgx.RowToMap)
		if err != nil {
			return nil, err
		}
		if section.key == "" {
			for k, v := range data {
				report[k] = v
			}
		} else {
			report[section.key] = data
		}
	}
	report["inventory_complete"] = true
	return report, nil
}

func (a *governanceSession) checkCapacity(input, report M, at time.Time) (M, error) {
	invalid := fail(400, "invalid_input")
	budget, free, reserved := num(input, "write_budget_bytes"), num(input, "free_bytes"), num(input, "reserved_control_bytes")
	amplification, source, costs := num(input, "write_amplification_milli"), str(input, "source"), obj(input, "worst_case_bytes")
	observed, err := time.Parse(time.RFC3339Nano, str(input, "observed_at"))
	if !exact(input, "deployment", "mode_epoch", "incarnation", "source", "observed_at", "evidence_sha256",
		"write_budget_bytes", "free_bytes", "reserved_control_bytes", "write_amplification_milli", "worst_case_bytes") ||
		!isID(str(input, "deployment")) || num(input, "mode_epoch") < 1 || num(input, "incarnation") < 1 ||
		source != "drill" && source != "measurement" || !governanceHash(str(input, "evidence_sha256")) ||
		err != nil || observed.UTC().Format(time.RFC3339Nano) != str(input, "observed_at") ||
		budget < 1 || free < 1 || free > budget || reserved < 1 || reserved > free || amplification < 1000 ||
		!exact(costs, "exit", "closure", "delete", "decision", "vote") {
		return nil, invalid
	}
	if str(input, "deployment") != a.store.deployment {
		return nil, fail(403, "deployment_mismatch")
	}
	if num(input, "mode_epoch") != a.modeEpoch || num(input, "incarnation") != a.incarnation {
		return nil, fail(409, "old_generation")
	}
	if observed.After(at) || at.Sub(observed) > 5*time.Minute {
		return nil, fail(409, "evidence_rejected")
	}
	if report["inventory_complete"] != true {
		return nil, fail(503, "incomplete_inventory")
	}
	var workload int64
	counts := obj(report, "control_counts")
	for key := range costs {
		cost, n := num(costs, key), num(counts, key)
		if cost <= 0 || n < 0 || n > (maxInteger-workload)/cost {
			return nil, invalid
		}
		workload += n * cost
	}
	control := max((budget+9)/10, workload)
	files := obj(report, "files")
	ordinary, delivery := num(report, "ordinary_bytes"), num(report, "remaining_delivery_bytes")
	fileLimit, stored := num(files, "deployment_limit_bytes"), num(files, "chunk_bytes")
	if fileLimit < 1 || fileLimit > maxInteger || stored < 0 || delivery < 0 || delivery > maxInteger ||
		ordinary < 0 || num(files, "unfilled_bytes") < 0 {
		return nil, fail(503, "incomplete_inventory")
	}
	if ordinary > workOrdinaryLimit || num(report, "ordinary_items_over_limit") != 0 ||
		num(report, "accounts_over_limit") != 0 || num(report, "delivery_items_over_limit") != 0 ||
		num(files, "reserved_bytes") > fileLimit || num(files, "reserved_objects") > num(files, "deployment_limit_objects") {
		return nil, fail(409, "capacity_limit")
	}
	logical := workOrdinaryLimit - ordinary + delivery + fileLimit - stored
	if logical > (maxInteger*1000-999)/amplification {
		return nil, invalid
	}
	growth := (logical*amplification + 999) / 1000
	if reserved < control || free-reserved < growth {
		return nil, fail(409, "capacity_limit")
	}
	return M{"as_of": at, "source": source, "physical_verified": false, "admission_granted": false,
		"control_min_bytes": control, "control_workload_bytes": workload, "required_growth_bytes": growth,
		"free_after_reserve_bytes": free - reserved, "mode_epoch": a.modeEpoch, "incarnation": a.incarnation}, nil
}
