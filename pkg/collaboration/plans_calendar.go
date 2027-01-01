package collaboration

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

const planDelay = 15 * time.Minute
const planManualWindow = 30 * 24 * time.Hour
const planRetention = 31 * 24 * time.Hour
const planManualLimit = 3

var errPlanCalendar = errors.New("invalid plan calendar")

type planCalendar struct {
	Unit, Zone, Clock string
	Day               int
}

type planPeriod struct {
	Key, Local           string
	Start, End, UTC, Due time.Time
	Offset               int
	Skipped              bool
}

func (cal planCalendar) location() (*time.Location, error) {
	if cal.Day < 1 || cal.Day > map[string]int{"day": 1, "week": 7, "month": 31}[cal.Unit] ||
		cal.Zone == "" || cal.Zone == "Local" || cal.Zone == "localtime" || len(cal.Zone) > 128 ||
		strings.Contains(cal.Zone, "..") || strings.HasPrefix(cal.Zone, "posix/") || strings.HasPrefix(cal.Zone, "right/") {
		return nil, errPlanCalendar
	}
	clock, e := time.Parse("15:04", cal.Clock)
	if e != nil || clock.Format("15:04") != cal.Clock {
		return nil, errPlanCalendar
	}
	loc, e := time.LoadLocation(cal.Zone)
	if e != nil {
		return nil, errPlanCalendar
	}
	return loc, nil
}

func planWallTime(civil time.Time, loc *time.Location) (time.Time, int, bool) {
	low, high := civil.Add(-48*time.Hour), civil.Add(48*time.Hour)
	var gapEnd time.Time
	for t := low; t.Before(high); {
		here := t.In(loc)
		_, offset := here.Zone()
		_, end := here.ZoneBounds()
		mapped := civil.Add(-time.Duration(offset) * time.Second)
		if !mapped.Before(t) && (end.IsZero() || mapped.Before(end)) {
			return mapped.UTC(), offset, true
		}
		if mapped.Before(t) && gapEnd.IsZero() {
			gapEnd = t.UTC()
		}
		if end.IsZero() || !end.After(t) {
			break
		}
		t = end.UTC()
	}
	return gapEnd, 0, false
}

func (cal planCalendar) period(at time.Time) (planPeriod, error) {
	loc, e := cal.location()
	if e != nil {
		return planPeriod{}, e
	}
	y, m, d := at.In(loc).Date()
	date := time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
	switch cal.Unit {
	case "week":
		date = date.AddDate(0, 0, -(int(date.Weekday())+6)%7)
	case "month":
		date = date.AddDate(0, 0, 1-date.Day())
	}
	return cal.resolve(date, loc), nil
}

func (cal planCalendar) key(key string) (planPeriod, error) {
	date, e := time.Parse(time.DateOnly, key)
	if e != nil || date.Year() < 1 || date.Format(time.DateOnly) != key || (cal.Unit == "week" && date.Weekday() != time.Monday) || (cal.Unit == "month" && date.Day() != 1) {
		return planPeriod{}, errPlanCalendar
	}
	loc, e := cal.location()
	if e != nil {
		return planPeriod{}, e
	}
	return cal.resolve(date, loc), nil
}

func (cal planCalendar) step(first time.Time, n int) time.Time {
	switch cal.Unit {
	case "month":
		return first.AddDate(0, n, 0)
	case "week":
		return first.AddDate(0, 0, n*7)
	default:
		return first.AddDate(0, 0, n)
	}
}

func (cal planCalendar) resolve(first time.Time, loc *time.Location) planPeriod {
	var p planPeriod
	p.Key = first.Format(time.DateOnly)
	p.Start, _, _ = planWallTime(first, loc)
	next := cal.step(first, 1)
	p.End, _, _ = planWallTime(next, loc)
	day := first.AddDate(0, 0, cal.Day-1)
	if !day.Before(next) {
		p.Local = fmt.Sprintf("%s-%02dT%s", first.Format("2006-01"), cal.Day, cal.Clock)
		p.Skipped, p.Due = true, p.End
		return p
	}
	p.Local = day.Format(time.DateOnly) + "T" + cal.Clock
	clock, _ := time.Parse("15:04", cal.Clock)
	civil := day.Add(time.Duration(clock.Hour())*time.Hour + time.Duration(clock.Minute())*time.Minute)
	actual, offset, exists := planWallTime(civil, loc)
	p.Due, p.Offset, p.Skipped = actual, offset, !exists
	if exists {
		p.UTC = actual
	}
	return p
}

func (cal planCalendar) advance(key string, n int) (planPeriod, error) {
	current, err := time.Parse(time.DateOnly, key)
	if err != nil {
		return planPeriod{}, errPlanCalendar
	}
	return cal.key(cal.step(current, n).Format(time.DateOnly))
}

func (cal planCalendar) next(from time.Time) (planPeriod, error) {
	p, e := cal.period(from)
	if e != nil || !p.Due.Before(from) {
		return p, e
	}
	return cal.advance(p.Key, 1)
}

func (cal planCalendar) boundary(from time.Time) (time.Time, error) {
	p, e := cal.period(from)
	if e != nil {
		return time.Time{}, e
	}
	if p.Start.Equal(from) {
		return from, nil
	}
	return p.End, nil
}

func planWindow(at, from, activation time.Time, until *time.Time, end, now time.Time) string {
	if at.Before(from) || at.Before(activation) || (until != nil && !at.Before(*until)) {
		return "unmapped"
	}
	if now.Before(at) {
		return "early"
	}
	if !now.Before(at.Add(planDelay)) || !now.Before(end) {
		return "missed"
	}
	return "due"
}

func planRuleBoundary(now, from, latest time.Time) time.Time {
	if !now.After(latest) {
		now = latest.Add(time.Microsecond)
	}
	if !now.After(from) {
		now = from.Add(time.Microsecond)
	}
	return now
}

func planGapBand(n, missing int, approved, stable bool) string {
	if !approved || !stable || n < 10 || missing < 5 || n-missing < 5 {
		return ""
	}
	switch {
	case missing < 10:
		return "5–9"
	case missing < 20:
		return "10–19"
	case missing < 50:
		return "20–49"
	case missing < 100:
		return "50–99"
	default:
		return "100+"
	}
}
