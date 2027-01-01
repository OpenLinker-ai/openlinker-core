package collaboration

import "time"

func planReportMonth(at time.Time) time.Time {
	now := at.UTC()
	return time.Date(now.Year(), now.Month()-2, 1, 0, 0, 0, 0, time.UTC)
}

func planRosterStats(c *command) (M, error) {
	r, e := planRosterLoad(c, str(c.target, "roster_id"), false)
	if e != nil {
		return nil, e
	}
	if r.Role != "manager" {
		return nil, fail(404, "unavailable")
	}
	if len(c.query) != 0 {
		return nil, fail(422, "invalid_query")
	}
	month := planReportMonth(c.now)
	var band *string
	e = c.tx.QueryRow(c.ctx, `SELECT p.gap_band FROM work_rosters r
	 LEFT JOIN work_roster_reports p ON p.roster_id=r.id AND p.report_month=$2::date AND r.stats_approved_at<=$3
	 WHERE r.id=$1 AND r.closed_at IS NULL`, r.ID, month, month).Scan(&band)
	if e != nil {
		return nil, e
	}
	row := M{"month": month.Format("2006-01"), "status": "insufficient", "gap_band": nil}
	if band != nil && *band != "" {
		row["status"], row["gap_band"] = "published", *band
	}
	return row, nil
}

func publishRosterMonth(c *command, roster string, month time.Time, snapshot map[string]bool) (string, error) {
	ctx, tx := c.ctx, c.tx
	if c.mode != "on" || c.feature("rosters") != "on" {
		return "", fail(404, "unavailable")
	}
	var approved bool
	e := tx.QueryRow(ctx, `SELECT COALESCE(stats_approved_at<=$2,false) FROM work_rosters
		 WHERE id=$1 AND closed_at IS NULL FOR UPDATE`, roster, month).Scan(&approved)
	if e != nil {
		return "", e
	}
	if !approved {
		return "", fail(404, "unavailable")
	}
	if e = c.resample(); e != nil {
		return "", e
	}
	if !month.Equal(planReportMonth(c.now)) {
		return "", fail(409, "report_period_closed")
	}
	month = month.UTC()
	start, end := month.AddDate(0, -1, 0), month.AddDate(0, 1, 0)
	rows, e := tx.Query(ctx, `SELECT m.id::text,m.user_id::text,m.joined_at,m.ended_at,
		 m.account_generation=COALESCE(g.generation,1) AND u.id IS NOT NULL AND u.disabled_at IS NULL AND u.deleted_at IS NULL
		 FROM work_roster_members m LEFT JOIN work_plan_principals g ON g.user_id=m.user_id LEFT JOIN users u ON u.id=m.user_id
		 WHERE m.roster_id=$1 AND m.joined_at<$2 AND (m.ended_at IS NULL OR m.ended_at>=$3)`, roster, end, start)
	if e != nil {
		return "", e
	}
	defer rows.Close()
	people := map[string]bool{}
	missing := 0
	stable := true
	for rows.Next() {
		var mid, user string
		var joined time.Time
		var ended *time.Time
		var current bool
		if e = rows.Scan(&mid, &user, &joined, &ended, &current); e != nil {
			return "", e
		}
		if !current || !joined.Before(start) || ended != nil && ended.Before(end) {
			stable = false
		}
		if ended != nil && ended.Before(end) {
			continue
		}
		gap, ok := snapshot[mid]
		if !ok || people[user] {
			return "", fail(409, "cohort_changed")
		}
		people[user] = true
		if gap {
			missing++
		}
	}
	if e = rows.Err(); e != nil {
		return "", e
	}
	if len(people) != len(snapshot) {
		return "", fail(409, "cohort_changed")
	}
	band := planGapBand(len(people), missing, approved, stable)
	tag, e := tx.Exec(ctx, `INSERT INTO work_roster_reports(roster_id,report_month,gap_band) VALUES ($1,$2,$3)
		 ON CONFLICT DO NOTHING`, roster, month, planOptional(band))
	if e != nil {
		return "", e
	}
	if tag.RowsAffected() != 1 {
		return "", fail(409, "report_sealed")
	}
	return band, nil
}
