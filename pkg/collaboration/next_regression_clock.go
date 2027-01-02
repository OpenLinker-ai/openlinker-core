package collaboration

import (
	"strings"
	"time"
)

func checkRecent(now, observed time.Time, limit time.Duration) bool {
	return !observed.IsZero() && !now.Before(observed) && now.Before(observed.Add(limit))
}

func checkEarlier(a, b time.Time) time.Time {
	if a.IsZero() || !b.IsZero() && b.Before(a) {
		return b.UTC()
	}
	return a.UTC()
}

func checkTime(s string) (time.Time, error) {
	if !strings.HasSuffix(s, "Z") || !datePattern.MatchString(s) {
		return time.Time{}, fail(422, "invalid_time")
	}
	t, e := time.Parse(time.RFC3339Nano, s)
	if e != nil || t.Year() < 1 || t.IsZero() {
		return time.Time{}, fail(422, "invalid_time")
	}
	return t.UTC(), nil
}

func checkCoordination(in M, now, first, last, hard time.Time, authors int, execution bool) (time.Time, time.Time, error) {
	invalid := func() (time.Time, time.Time, error) {
		return time.Time{}, time.Time{}, fail(422, "invalid_coordination")
	}
	windows := list(in, "windows")
	if !exact(in, "planning_ref", "source_count", "windows", "margin_seconds", "acknowledged") || in["acknowledged"] != true || num(in, "margin_seconds") != 3600 || num(in, "source_count") != int64(authors) || authors < 0 || authors > 10 || windows == nil || len(windows) != authors || execution && str(in, "planning_ref") == "" || !execution && in["planning_ref"] != nil {
		return invalid()
	}
	if first.IsZero() || last.Before(first) || now.IsZero() || hard.IsZero() {
		return time.Time{}, time.Time{}, fail(503, "schedule_unavailable")
	}
	from := last
	if now.After(from) {
		from = now
	}
	until := checkEarlier(hard, first.Add(24*time.Hour))
	for _, raw := range windows {
		window, _ := raw.(M)
		start, err := checkTime(str(window, "start"))
		end, e := checkTime(str(window, "end"))
		if !exact(window, "start", "end") || err != nil || e != nil || !start.Before(end) {
			return invalid()
		}
		if start.After(from) {
			from = start
		}
		until = checkEarlier(until, end)
	}
	if !from.Add(time.Hour).Before(until) {
		return time.Time{}, time.Time{}, fail(409, "no_common_window")
	}
	return from, until, nil
}
