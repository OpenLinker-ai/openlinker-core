package workmetrics

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

func (r *Report) risks(ctx context.Context, tx pgx.Tx) error {
	for _, check := range []struct{ kind, status, source, query string }{
		{"invalidation_backlog", "observed", "unresolved_terms_and_offers", invalidationsSQL},
		{"pending_media_deletion", "observed", "pending_deletion_jobs_and_file_erasure", deletionsSQL},
		{"unknown_stop", "observed", "unknown_stops_since_request", `SELECT created_at AS stamp FROM public.work_stops WHERE status='unknown'`},
		{"duplicate_reminder", "partial", "retained_extra_notices_per_entry_level", duplicateSQL},
		{"late_reminder", "partial", "retained_notices_created_after_run_at", lateSQL},
	} {
		var a Age
		var oldest *time.Time
		query := `SELECT count(*),min(stamp) FROM (` + check.query + `) incidents WHERE stamp<=$1`
		if err := tx.QueryRow(ctx, query, r.AsOf).Scan(&a.Count, &oldest); err != nil {
			return err
		}
		if oldest != nil {
			age := r.AsOf.Sub(*oldest).Seconds()
			a.OldestSeconds = &age
		}
		r.Risks[check.kind] = Signal{Status: check.status, Source: check.source, Observed: &a}
	}
	return nil
}

const riskItemsSQL = `
WITH observation AS (SELECT $1::timestamptz AS at), items AS NOT MATERIALIZED (
    ` + observedItemsSQL + `
)
`

const invalidationsSQL = riskItemsSQL + `
SELECT v.effective_at AS stamp
FROM public.work_terms t JOIN public.work_invalidations v USING(user_id,epoch)
JOIN items i ON i.id=t.item_id
WHERE t.ended_at IS NULL
UNION ALL
SELECT v.effective_at FROM public.work_offers o JOIN public.work_invalidations v
    ON v.user_id=o.applicant_id AND v.epoch=o.applicant_epoch
JOIN items i ON i.id=o.item_id
WHERE o.closed_at IS NULL AND o.expires_at>$1 AND i.retained`

const deletionsSQL = `
SELECT created_at AS stamp FROM public.work_deletion_jobs WHERE completed_at IS NULL
UNION ALL
SELECT requested_at FROM public.work_file_erasure WHERE requested_at IS NOT NULL AND completed_at IS NULL`

const noticesSQL = `
FROM public.work_notices n
JOIN public.work_inbox_entries e ON e.id=n.entry_id
JOIN items i ON i.id=e.item_id
WHERE i.retained
    AND (e.expires_at IS NULL OR e.expires_at>$1) AND (e.hard_until IS NULL OR e.hard_until>$1)`

const duplicateSQL = riskItemsSQL + `
SELECT created_at AS stamp FROM (
    SELECT n.created_at,row_number() OVER (PARTITION BY n.entry_id,n.level ORDER BY n.created_at) AS occurrence
    ` + noticesSQL + `
) retained WHERE occurrence>1`

const lateSQL = riskItemsSQL + `
SELECT n.created_at AS stamp ` + noticesSQL + `
    AND EXISTS(SELECT 1 FROM public.work_outbox o WHERE o.entry_id=n.entry_id AND o.level=n.level
        AND o.outcome='processed' AND o.completed_at>$1::timestamptz-interval '168 hours' AND n.created_at>o.run_at)`
