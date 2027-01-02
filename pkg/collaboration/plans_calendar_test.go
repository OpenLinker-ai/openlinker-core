package collaboration

import (
	"testing"
	"time"
)

func plansTime(value string) time.Time {
	t, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		panic(err)
	}
	return t.UTC()
}

func TestPlansCivilPeriods(t *testing.T) {
	for _, tc := range []struct {
		name, unit, zone, clock          string
		day                              int
		anchor, key, local, instant, due string
		offset, minutes                  int
	}{
		{"day", "day", "Asia/Singapore", "09:00", 1, "2026-12-26T17:00:00Z", "2026-12-27", "2026-12-27T09:00", "2026-12-27T01:00:00Z", "", 28800, 1440},
		{"monday", "week", "America/New_York", "09:00", 7, "2027-01-04T04:59:59Z", "2026-12-28", "2027-01-03T09:00", "2027-01-03T14:00:00Z", "", -18000, 10080},
		{"monday-next", "week", "America/New_York", "09:00", 7, "2027-01-04T05:00:00Z", "2027-01-04", "2027-01-10T09:00", "2027-01-10T14:00:00Z", "", -18000, 10080},
		{"spring-gap", "day", "America/New_York", "02:30", 1, "2026-03-08T08:00:00Z", "2026-03-08", "2026-03-08T02:30", "", "2026-03-08T07:00:00Z", 0, 1380},
		{"fall-overlap", "day", "America/New_York", "01:30", 1, "2026-11-01T06:40:00Z", "2026-11-01", "2026-11-01T01:30", "2026-11-01T05:30:00Z", "", -14400, 1500},
		{"half-hour-overlap", "day", "Australia/Lord_Howe", "01:45", 1, "2026-04-05T03:00:00Z", "2026-04-05", "2026-04-05T01:45", "2026-04-04T14:45:00Z", "", 39600, 1470},
		{"half-hour-gap", "day", "Australia/Lord_Howe", "02:15", 1, "2026-10-04T04:00:00Z", "2026-10-04", "2026-10-04T02:15", "", "2026-10-03T15:30:00Z", 0, 1410},
		{"missing-date", "month", "UTC", "02:30", 31, "2026-02-28T10:00:00Z", "2026-02-01", "2026-02-31T02:30", "", "2026-03-01T00:00:00Z", 0, 40320},
		{"leap", "month", "UTC", "23:59", 29, "2028-02-01T00:00:00Z", "2028-02-01", "2028-02-29T23:59", "2028-02-29T23:59:00Z", "", 0, 41760},
		{"gap-at-midnight", "day", "America/Sao_Paulo", "00:30", 1, "2018-11-04T03:30:00Z", "2018-11-04", "2018-11-04T00:30", "", "2018-11-04T03:00:00Z", 0, 1380},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cal := planCalendar{tc.unit, tc.zone, tc.clock, tc.day}
			p, err := cal.period(plansTime(tc.anchor))
			if err != nil || p.Key != tc.key || p.Local != tc.local || p.End.Sub(p.Start) != time.Duration(tc.minutes)*time.Minute || p.Offset != tc.offset {
				t.Fatalf("civil period: %+v, %v", p, err)
			}
			q, err := cal.key(p.Key)
			if err != nil || p != q {
				t.Fatalf("key lookup returned %+v %v", q, err)
			}
			if tc.instant == "" {
				if !p.Skipped || !p.UTC.IsZero() || !p.Due.Equal(plansTime(tc.due)) {
					t.Fatalf("scheduled nonexistent date: %+v", p)
				}
			} else if p.Skipped || !p.UTC.Equal(plansTime(tc.instant)) || !p.Due.Equal(p.UTC) {
				t.Fatalf("wrong instant: %+v", p)
			}
		})
	}
}

func TestPlansSkippedDateAndActivation(t *testing.T) {
	c := planCalendar{"day", "Pacific/Apia", "09:00", 1}
	p, err := c.key("2011-12-30")
	if err != nil || !p.Skipped || !p.Start.Equal(p.End) || !p.Due.Equal(plansTime("2011-12-30T10:00:00Z")) {
		t.Fatalf("skipped day: %+v %v", p, err)
	}
	w := planCalendar{"week", "Europe/Berlin", "10:00", 1}
	for _, tc := range []struct{ after, next, boundary string }{
		{"2026-03-23T09:00:00Z", "2026-03-23T09:00:00Z", "2026-03-29T22:00:00Z"},
		{"2026-03-23T09:00:00.000001Z", "2026-03-30T08:00:00Z", "2026-03-29T22:00:00Z"},
		{"2026-03-29T22:00:00Z", "2026-03-30T08:00:00Z", "2026-03-29T22:00:00Z"},
	} {
		p, err := w.next(plansTime(tc.after))
		if err != nil || p.UTC != plansTime(tc.next) {
			t.Errorf("next %+v, %v", p, err)
		}
		b, err := w.boundary(plansTime(tc.after))
		if err != nil || b != plansTime(tc.boundary) {
			t.Errorf("boundary %s, %v", b, err)
		}
	}
}

func TestPlansCalendarRejectsNonCanonicalInput(t *testing.T) {
	for _, tc := range []planCalendar{
		{"hour", "UTC", "01:00", 1}, {"day", "Local", "01:00", 1}, {"day", "../UTC", "01:00", 1}, {"day", "", "01:00", 1}, {"week", "UTC", "01:00", 0}, {"week", "UTC", "01:00", 8}, {"day", "UTC", "01:00", 2}, {"month", "UTC", "01:00", 32}, {"day", "UTC", "1:00", 1}, {"day", "UTC", "25:00", 1}, {"day", "UTC", "08:60", 1}, {"day", "UTC", "01:30:00", 1},
	} {
		if _, err := tc.period(time.Now()); err == nil {
			t.Errorf("accepted %+v", tc)
		}
	}
	for _, key := range []string{"2026-02-01", "2026-01-01", "2026-02-30", "26-12-25", "", "2026-12-21 "} {
		if _, err := (planCalendar{"week", "UTC", "09:00", 1}).key(key); err == nil {
			t.Errorf("accepted %s", key)
		}
	}
}

func TestPlansHalfOpenEligibilityAndRuleEdits(t *testing.T) {
	nine := plansTime("2026-12-27T09:00:00Z")
	start, end := nine.Add(-9*time.Hour), nine.Add(15*time.Hour)
	early, late := nine.Add(-5*time.Minute), nine.Add(5*time.Minute)
	for _, tc := range []struct {
		name                   string
		when, from, activation time.Time
		until                  *time.Time
		now                    time.Time
		want                   string
	}{
		{"edit before", nine, start, start, &early, nine.Add(10 * time.Minute), "unmapped"},
		{"edit at", nine, start, start, &nine, nine.Add(10 * time.Minute), "unmapped"},
		{"edit after", nine, start, start, &late, nine.Add(10 * time.Minute), "due"},
		{"new interval", nine, nine, start, nil, nine, "due"},
		{"not effective", nine, late, start, nil, nine.Add(10 * time.Minute), "unmapped"},
		{"restart", nine, start, late, nil, nine.Add(10 * time.Minute), "unmapped"},
		{"early", nine, start, start, nil, nine.Add(-time.Microsecond), "early"},
		{"last instant", nine, start, start, nil, nine.Add(15*time.Minute - time.Microsecond), "due"},
		{"deadline", nine, start, start, nil, nine.Add(15 * time.Minute), "missed"},
		{"late", nine, start, start, nil, nine.Add(15*time.Minute + time.Microsecond), "missed"},
		{"crossing", end.Add(-time.Minute), start, start, nil, end, "missed"},
		{"last period instant", end.Add(-time.Minute), start, start, nil, end.Add(-time.Microsecond), "due"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := planWindow(tc.when, tc.from, tc.activation, tc.until, end, tc.now)
			if got != tc.want {
				t.Errorf("got %s want %s", got, tc.want)
			}
		})
	}
	if got := planRuleBoundary(nine, start, nine); got != nine.Add(time.Microsecond) {
		t.Errorf("edit before committed match %s", got)
	}
	if got := planRuleBoundary(nine, start, time.Time{}); got != nine {
		t.Errorf("unnecessary delay %s", got)
	}
}

func TestPlansDisclosureBands(t *testing.T) {
	for _, tc := range []struct {
		n, missing       int
		approved, stable bool
		want             string
	}{
		{9, 5, true, true, ""}, {10, 4, true, true, ""}, {10, 6, true, true, ""}, {10, 5, true, true, "5–9"},
		{50, 15, true, false, ""}, {50, 15, false, true, ""}, {50, 15, true, true, "10–19"}, {50, 48, true, true, ""},
		{30, 20, true, true, "20–49"}, {200, 105, true, true, "100+"}, {100, 0, true, true, ""},
	} {
		if got := planGapBand(tc.n, tc.missing, tc.approved, tc.stable); got != tc.want {
			t.Errorf("band %+v got %q", tc, got)
		}
	}
}
