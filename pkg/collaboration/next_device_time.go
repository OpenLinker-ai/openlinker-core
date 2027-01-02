package collaboration

import (
	"errors"
	"regexp"
	"strings"
	"time"
)

var deviceZoneName = regexp.MustCompile(`^(UTC|[A-Za-z][A-Za-z0-9_+-]*(/[A-Za-z][A-Za-z0-9_+-]*)+)$`)
var deviceWallMinute = regexp.MustCompile(`^([01][0-9]|2[0-3]):[0-5][0-9]$`)
var errDeviceQuiet = errors.New("invalid device quiet window")

func deviceQuiet(now time.Time, start, end, place string) (bool, error) {
	if start == "" && end == "" && place == "" {
		return false, nil
	}
	if start == end || !deviceWallMinute.MatchString(start) || !deviceWallMinute.MatchString(end) ||
		len(place) > 96 || !deviceZoneName.MatchString(place) || strings.HasPrefix(place, "posix/") || strings.HasPrefix(place, "right/") {
		return true, errDeviceQuiet
	}
	zone, err := time.LoadLocation(place)
	if err != nil {
		return true, errDeviceQuiet
	}
	local := now.In(zone)
	first, last := local.ZoneBounds()
	_, offset := local.Zone()
	if !first.IsZero() {
		_, before := first.Add(-time.Second).Zone()
		if before > offset && local.Before(first.Add(time.Duration(before-offset)*time.Second)) {
			return true, nil
		}
	}
	if !last.IsZero() {
		_, after := last.Zone()
		if offset > after && !local.Before(last.Add(-time.Duration(offset-after)*time.Second)) {
			return true, nil
		}
	}
	wall := local.Format("15:04")
	if start < end {
		return wall >= start && wall < end, nil
	}
	return wall >= start || wall < end, nil
}

func deviceRetry(at time.Time, attempt int, until time.Time) (time.Time, bool) {
	delays := [...]time.Duration{time.Minute, 5 * time.Minute, 15 * time.Minute}
	if attempt < 1 || attempt > len(delays) {
		return time.Time{}, false
	}
	next := at.Add(delays[attempt-1])
	return next, next.Before(until)
}
