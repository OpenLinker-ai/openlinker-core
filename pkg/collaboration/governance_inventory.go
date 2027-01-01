package collaboration

import (
	"context"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

type governanceCount struct {
	Count         int64 `json:"count"`
	OldestSeconds int64 `json:"oldest_seconds"`
	BlocksOff     bool  `json:"blocks_off"`
}

type governanceInventory map[string]governanceCount

func governanceCapacity(ctx context.Context, tx pgx.Tx) (M, error) {
	var ordinary, reserved int64
	err := tx.QueryRow(ctx, `SELECT coalesce(sum(bytes) FILTER(WHERE NOT reserved),0)::bigint,
	 coalesce(sum(bytes) FILTER(WHERE reserved),0)::bigint FROM public.work_usage`).Scan(&ordinary, &reserved)
	if err != nil {
		return nil, err
	}
	pressure := "normal"
	switch {
	case ordinary >= workOrdinaryLimit:
		pressure = "hold_growth"
	case ordinary >= workCreationThreshold:
		pressure = "hold_creation"
	case ordinary >= workOrdinaryLimit*8/10:
		pressure = "hold_enrollment"
	}
	return M{"ordinary_bytes": ordinary, "reserved_bytes": reserved, "ordinary_limit_bytes": workOrdinaryLimit, "pressure": pressure}, nil
}

func (counts governanceInventory) drained() bool {
	for _, c := range counts {
		if c.BlocksOff && c.Count != 0 {
			return false
		}
	}
	return true
}

func governanceCheckDrain(ctx context.Context, tx pgx.Tx) error {
	counts, _, err := governanceCounts(ctx, tx)
	if err != nil {
		return err
	}
	if !counts.drained() {
		return fail(409, "drain_incomplete")
	}
	return nextCheckDrain(ctx, tx, "")
}

const governanceCoreCounts = `
 SELECT CASE WHEN i.frozen_at IS NOT NULL THEN 'frozen' WHEN i.state='draft' THEN 'drafts' ELSE 'unfinished' END AS category,
        COALESCE(i.frozen_at,i.created_at) AS since
 FROM public.work_items i WHERE i.closed_at IS NULL
 UNION ALL
 SELECT 'offers',o.created_at FROM public.work_offers o CROSS JOIN public.work_mode m
 WHERE o.closed_at IS NULL AND o.invite_epoch=m.invite_epoch AND o.expires_at>$1 AND m.mode='on'
 UNION ALL
 SELECT CASE WHEN o.realm='access' THEN 'revocations' ELSE 'tickets' END,o.issued_at
 FROM public.work_operations o JOIN public.work_accounts a ON a.user_id=o.user_id AND a.epoch=o.epoch AND a.eligible
 CROSS JOIN public.work_mode m WHERE o.state='open' AND o.admit_until>$1 AND o.incarnation=m.incarnation
 AND o.mode_epoch=CASE WHEN o.realm='access' THEN m.control_epoch ELSE m.mode_epoch END
 UNION ALL
 SELECT 'revocations',COALESCE(v.effective_at,t.started_at)
 FROM public.work_terms t LEFT JOIN public.work_accounts a ON a.user_id=t.user_id AND a.epoch=t.epoch AND a.eligible
 LEFT JOIN public.work_invalidations v ON v.user_id=t.user_id AND v.epoch=t.epoch
 WHERE t.ended_at IS NULL AND a.user_id IS NULL
 UNION ALL
 SELECT 'revocations',v.effective_at FROM public.work_offers o JOIN public.work_invalidations v
 ON o.applicant_id=v.user_id AND o.applicant_epoch=v.epoch WHERE o.closed_at IS NULL
 UNION ALL
 SELECT 'in_flight',min(COALESCE(a.xact_start,$1)) FROM pg_catalog.pg_locks l
 LEFT JOIN pg_catalog.pg_stat_activity a ON a.pid=l.pid
 WHERE l.database=(SELECT oid FROM pg_catalog.pg_database WHERE datname=current_database())
 AND l.locktype='relation' AND l.relation='public.work_mode'::regclass AND l.granted
 AND l.mode<>'AccessShareLock' AND l.pid IS DISTINCT FROM pg_backend_pid()
 GROUP BY l.pid
 UNION ALL
 SELECT 'pending_deletions',created_at FROM public.work_deletion_jobs WHERE completed_at IS NULL
 UNION ALL
 SELECT 'overdue_deletions',created_at FROM public.work_deletion_jobs WHERE completed_at IS NULL AND created_at<$1::timestamptz-interval '24 hours'
 UNION ALL
 SELECT 'deletion_receipts',completed_at FROM public.work_deletion_jobs WHERE completed_at IS NOT NULL AND locator IS NULL AND receipt IS NOT NULL
`

var governanceOptionalCounts = []struct {
	feature string
	table   string
	query   string
}{
	{"notices", "work_outbox", `SELECT 'inbound',run_at FROM public.work_outbox WHERE completed_at IS NULL AND (run_at<=$1 OR claim_ref IS NOT NULL)`},
	{"parts", "assembly_drafts", `SELECT 'extensions',created_at FROM public.assembly_drafts WHERE closed_at IS NULL`},
	{"parts", "inclusions", `SELECT 'extensions',created_at FROM public.inclusions WHERE closed_at IS NULL`},
	{"files", "work_files", `SELECT 'extensions',created_at FROM public.work_files WHERE status IN ('reserved','uploaded','scanning','ready') AND closed_at IS NULL`},
	{"files", "work_file_erasure", `SELECT 'pending_deletions',requested_at FROM public.work_file_erasure WHERE completed_at IS NULL AND requested_at IS NOT NULL
	 UNION ALL SELECT 'overdue_deletions',requested_at FROM public.work_file_erasure WHERE completed_at IS NULL AND requested_at<$1::timestamptz-interval '24 hours'
	 UNION ALL SELECT 'deletion_receipts',completed_at FROM public.work_file_erasure WHERE completed_at IS NOT NULL AND locator IS NULL`},
	{"sessions", "work_session_proposals", `SELECT 'extensions',created_at FROM public.work_session_proposals WHERE state='pending' AND expires_at>$1`},
	{"sessions", "work_session_members", `SELECT 'extensions',created_at FROM public.work_session_members WHERE status IN ('invited','applied') AND expires_at>$1`},
	{"flows", "work_flows", `SELECT 'extensions',created_at FROM public.work_flows WHERE status NOT IN ('completed','stopped','failed_final')`},
	{"flows", "work_stops", `SELECT CASE WHEN status='unknown' THEN 'unknown_executions' ELSE 'stops' END,created_at FROM public.work_stops WHERE status NOT IN ('stopped','natural','absent')`},
	{"flows", "work_launches", `SELECT 'unknown_executions',COALESCE(l.observed_at,l.created_at)
	 FROM public.work_launches l WHERE l.state='unknown' AND NOT EXISTS (
	  SELECT 1 FROM public.work_stops s WHERE s.launch_id=l.id AND s.child_run_id IS NULL AND s.status='unknown')`},
	{"flows", "work_flow_incidents", `SELECT 'unknown_executions',opened_at FROM public.work_flow_incidents WHERE closed_at IS NULL`},
	{"flows", "workflow_stage_incidents", `SELECT 'unknown_executions',created_at FROM public.workflow_stage_incidents WHERE closed_at IS NULL`},
	{"plans", "work_plan_jobs", `SELECT 'extensions',created_at FROM public.work_plan_jobs WHERE processed_at IS NULL`},
	{"plans", "work_plan_occurrences", `SELECT CASE WHEN status='needs_check' THEN 'unknown_executions' ELSE 'extensions' END,chosen_at FROM public.work_plan_occurrences WHERE status='pending' OR (status='needs_check' AND resolved_at IS NULL)`},
	{"rosters", "work_roster_members", `SELECT 'extensions',invited_at FROM public.work_roster_members WHERE role='invited' AND ended_at IS NULL AND expires_at>$1`},
}

func governanceRelations(ctx context.Context, tx pgx.Tx) (map[string]bool, error) {
	var tables []string
	err := tx.QueryRow(ctx, `SELECT ARRAY(SELECT c.relname::text FROM pg_catalog.pg_class c
	 WHERE c.relnamespace='public'::regnamespace AND c.relkind IN ('r','p'))`).Scan(&tables)
	if err != nil {
		return nil, err
	}
	installed := map[string]bool{}
	for _, table := range tables {
		installed[table] = true
	}
	return installed, nil
}

func governanceInstalled(ctx context.Context, tx pgx.Tx, extensions map[string]string, notices bool) ([]string, error) {
	installed, err := governanceRelations(ctx, tx)
	if err != nil {
		return nil, err
	}
	if (extensions["interactions"] == "on" || extensions["interactions"] == "finishing") && !installed["interaction_requests"] {
		return nil, fail(503, "incomplete_inventory")
	}
	required := map[string]bool{"notices": notices}
	for _, rule := range governanceOptionalCounts {
		if installed[rule.table] || extensions[rule.feature] == "on" || extensions[rule.feature] == "finishing" {
			required[rule.feature] = true
		}
	}
	parts := []string{governanceCoreCounts}
	for _, rule := range governanceOptionalCounts {
		if !required[rule.feature] {
			continue
		}
		if !installed[rule.table] {
			return nil, fail(503, "incomplete_inventory")
		}
		parts = append(parts, rule.query)
	}
	return parts, nil
}

func governanceCounts(ctx context.Context, tx pgx.Tx) (governanceInventory, time.Time, error) {
	counts := governanceInventory{}
	for _, key := range []string{"drafts", "unfinished", "frozen", "offers", "tickets", "in_flight", "revocations", "inbound", "extensions", "stops", "unknown_executions"} {
		counts[key] = governanceCount{BlocksOff: true}
	}
	for _, key := range []string{"pending_deletions", "overdue_deletions", "deletion_receipts"} {
		counts[key] = governanceCount{}
	}
	var extensions map[string]string
	var notices, incomplete bool
	var at time.Time
	err := tx.QueryRow(ctx, `SELECT clock_timestamp(),extensions,notices_enabled,EXISTS (
	  SELECT 1 FROM public.work_deletion_jobs WHERE (completed_at IS NULL AND (locator IS NULL OR receipt IS NOT NULL))
	   OR (completed_at IS NOT NULL AND (locator IS NOT NULL OR nullif(btrim(receipt),'') IS NULL)))
	 FROM public.work_mode WHERE singleton`).Scan(&at, &extensions, &notices, &incomplete)
	if err != nil {
		return nil, at, err
	}
	if incomplete {
		return nil, at, fail(503, "incomplete_inventory")
	}
	parts, err := governanceInstalled(ctx, tx, extensions, notices)
	if err != nil {
		return nil, at, err
	}
	rows, err := tx.Query(ctx, `SELECT category,count(*),GREATEST(0,floor(extract(epoch FROM $1::timestamptz-min(since))))::bigint
	 FROM (`+strings.Join(parts, " UNION ALL ")+`) backlog GROUP BY category`, at)
	if err != nil {
		return nil, at, err
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		var n, age int64
		if err = rows.Scan(&key, &n, &age); err != nil {
			return nil, at, err
		}
		current, ok := counts[key]
		if !ok {
			return nil, at, fail(503, "incomplete_inventory")
		}
		current.Count, current.OldestSeconds = n, age
		counts[key] = current
	}
	return counts, at.UTC(), rows.Err()
}
