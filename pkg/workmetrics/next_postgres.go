package workmetrics

import (
	"context"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type NextReport struct {
	Schema          int            `json:"schema"`
	Source          string         `json:"source"`
	Profile         string         `json:"profile"`
	Status          string         `json:"status"`
	Authorized      bool           `json:"authorized"`
	From            time.Time      `json:"from"`
	Until           time.Time      `json:"until"`
	AsOf            time.Time      `json:"as_of"`
	CompleteWindow  bool           `json:"complete_window"`
	Items           int            `json:"items"`
	Actions         int            `json:"actions"`
	Events          map[string]int `json:"events"`
	Groups          []NextStratum  `json:"groups"`
	Handling        Timing         `json:"handling"`
	Pending         Age            `json:"pending"`
	Unknown         Age            `json:"unknown"`
	Overdue         int            `json:"overdue_items"`
	CrossGroup      int            `json:"cross_group_changes"`
	Discarded       int64          `json:"discarded"`
	Missing         int64          `json:"missing"`
	ReadProbe       string         `json:"read_probe"`
	PrincipalAccess string         `json:"access_probe"`
	Cost            string         `json:"cost_evidence"`
}

type NextStratum struct {
	Source       string         `json:"source"`
	Cohort       string         `json:"cohort"`
	ActionCohort string         `json:"action_cohort"`
	Entry        string         `json:"entry"`
	Role         string         `json:"role"`
	Features     []string       `json:"features"`
	Items        int            `json:"items"`
	Actions      int            `json:"actions"`
	CrossDay     int            `json:"cross_day"`
	Events       map[string]int `json:"events"`
	Handling     Timing         `json:"handling"`
	Pending      Age            `json:"pending"`
	samples      []float64
}

func ReadNext(ctx context.Context, conn *pgx.Conn, window string) (NextReport, error) {
	id, err := uuid.Parse(window)
	if err != nil || id == uuid.Nil || window != id.String() || conn == nil {
		return NextReport{}, errUnavailable
	}
	r := NextReport{Schema: 2, Events: map[string]int{}, Groups: []NextStratum{}, ReadProbe: "unavailable", PrincipalAccess: "unavailable", Cost: "unavailable"}
	err = readSnapshot(ctx, conn, func(tx pgx.Tx, asOf time.Time) error {
		r.AsOf = asOf
		err := tx.QueryRow(ctx, `SELECT w.source,w.profile,w.starts_at,w.ends_at,w.discarded
            FROM public.work_next_metric_windows w JOIN public.work_mode m ON m.singleton AND w.deployment=m.deployment
                AND w.incarnation=m.incarnation AND m.mode<>'blocked'
            JOIN public.work_next_control c ON c.singleton
            WHERE w.id=$1 AND w.schema_version=2 AND w.registered_at<=w.starts_at AND w.starts_at<=$2
                AND (NOT c.synthetic OR w.source IN ('engineering','drill'))`, window, asOf).
			Scan(&r.Source, &r.Profile, &r.From, &r.Until, &r.Discarded)
		if err != nil {
			return err
		}
		r.From, r.Until = r.From.UTC(), r.Until.UTC()
		r.CompleteWindow = !asOf.Before(r.Until)
		return r.observe(ctx, tx, window)
	})
	if err != nil {
		return NextReport{}, errUnavailable
	}
	return r, nil
}

const nextRetainedSQL = `
WITH candidates AS MATERIALIZED (
    SELECT i.id,i.published_at,i.closed_at,i.state,i.due_at,
        encode(sha256(convert_to($1::uuid::text||'/item/'||i.id::text,'UTF8')),'hex') AS alias_key
    FROM public.work_items i WHERE i.published_at IS NOT NULL AND i.published_at<$3
        AND i.cleared_at IS NULL AND (i.body_until IS NULL OR i.body_until>$2)
), facts AS MATERIALIZED (
    SELECT e.* FROM public.work_next_metric_events e
    LEFT JOIN candidates i ON i.alias_key=e.item_alias
    WHERE e.window_id=$1 AND e.occurred_at>=$4 AND e.occurred_at<$3 AND e.recorded_at<=$2 AND e.expires_at>$2
        AND (e.item_alias IS NULL OR i.id IS NOT NULL)
)`

const nextLossesSQL = nextRetainedSQL + `
, expected AS (
    SELECT i.alias_key,'enrolled'::text AS kind FROM candidates i WHERE i.published_at>=$4
    UNION ALL
    SELECT i.alias_key,i.state FROM candidates i WHERE i.closed_at>=$4 AND i.closed_at<$3 AND i.state IN ('accepted','canceled')
    UNION ALL
    SELECT i.alias_key,'changes_requested' FROM candidates i JOIN public.work_reviews q ON q.item_id=i.id
        WHERE q.closed_at>=$4 AND q.closed_at<$3 AND q.status='changes_requested'
    UNION ALL
    SELECT i.alias_key,'delivered' FROM candidates i JOIN public.work_deliveries d ON d.item_id=i.id
        WHERE d.created_at>=$4 AND d.created_at<$3
), absent AS (
    SELECT alias_key,kind FROM expected EXCEPT ALL SELECT item_alias,kind FROM facts
)
SELECT (SELECT count(*) FROM public.work_next_metric_events WHERE window_id=$1)-(SELECT count(*) FROM facts),
    (SELECT count(*) FROM absent),
    (SELECT count(*) FROM candidates WHERE published_at>=$4 AND due_at<$3 AND (closed_at IS NULL OR closed_at>due_at))
`

const nextVisibleSQL = nextRetainedSQL + `
SELECT e.source,COALESCE(b.cohort,'unknown'),e.cohort,e.entry,e.role,e.features,e.kind,e.occurred_at,
       o.occurred_at,closed.occurred_at
FROM facts e
LEFT JOIN facts b ON b.item_alias=e.item_alias AND b.kind='enrolled'
LEFT JOIN facts o ON e.kind='action_committed' AND o.kind='obligation_opened' AND o.source=e.source
    AND o.occurrence=e.occurrence AND o.generation=e.generation AND o.item_alias IS NOT DISTINCT FROM e.item_alias
LEFT JOIN facts closed ON closed.source=e.source AND closed.occurrence=e.occurrence AND closed.generation=e.generation
    AND closed.item_alias IS NOT DISTINCT FROM e.item_alias
    AND ((e.kind='obligation_opened' AND closed.kind IN ('action_committed','obligation_closed')) OR
        (e.kind='unknown_started' AND closed.kind='unknown_resolved'))
ORDER BY 1,2,3,4,5,6
`

func (r *NextReport) observe(ctx context.Context, tx pgx.Tx, id string) error {
	cutoff := r.AsOf
	if r.Until.Before(cutoff) {
		cutoff = r.Until
	}
	args := []any{id, r.AsOf, cutoff, r.From}
	var expired int64
	if err := tx.QueryRow(ctx, nextLossesSQL, args...).Scan(&expired, &r.Missing, &r.Overdue); err != nil {
		return err
	}
	r.Discarded += expired
	rows, err := tx.Query(ctx, nextVisibleSQL, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	var durations []float64
	var group *NextStratum
	for rows.Next() {
		var g NextStratum
		var kind string
		var at time.Time
		var opened, closed *time.Time
		if err = rows.Scan(&g.Source, &g.Cohort, &g.ActionCohort, &g.Entry, &g.Role, &g.Features, &kind, &at, &opened, &closed); err != nil {
			return err
		}
		if group == nil || group.Source != g.Source || group.Cohort != g.Cohort || group.ActionCohort != g.ActionCohort ||
			group.Entry != g.Entry || group.Role != g.Role || !slices.Equal(group.Features, g.Features) {
			g.Events = map[string]int{}
			r.Groups = append(r.Groups, g)
			group = &r.Groups[len(r.Groups)-1]
		}
		group.Events[kind]++
		r.Events[kind]++
		switch kind {
		case "enrolled":
			r.Items++
			group.Items++
		case "obligation_opened":
			if closed == nil {
				elapsed := cutoff.Sub(at).Seconds()
				r.Pending.observe(elapsed)
				group.Pending.observe(elapsed)
			}
		case "action_committed":
			group.Actions++
			r.Actions++
			if opened == nil || at.Before(*opened) {
				group.Handling.Unknown++
				r.Handling.Unknown++
				r.Missing++
				continue
			}
			if !at.UTC().Truncate(24 * time.Hour).Equal(opened.UTC().Truncate(24 * time.Hour)) {
				group.CrossDay++
			}
			ms := float64(at.Sub(*opened).Microseconds()) / 1000
			durations = append(durations, ms)
			group.samples = append(group.samples, ms)
		case "unknown_started":
			if closed == nil {
				r.Unknown.observe(cutoff.Sub(at).Seconds())
			} else if closed.Before(at) {
				r.Missing++
			}
		case "responsibility_changed":
			if group.Cohort != "unknown" && group.ActionCohort != "unknown" && group.Cohort != group.ActionCohort {
				r.CrossGroup++
			}
		case "missing":
			r.Missing++
		}
	}
	if err = rows.Err(); err != nil {
		return err
	}
	r.Handling = timing(durations, r.Handling.Unknown)
	for index := range r.Groups {
		g := &r.Groups[index]
		g.Handling = timing(g.samples, g.Handling.Unknown)
		g.samples = nil
	}
	r.Status = "observed"
	if len(r.Events) == 0 {
		r.Status = "no_samples"
	}
	if r.Discarded > 0 || r.Missing > 0 {
		r.Status = "partial"
	}
	return nil
}
