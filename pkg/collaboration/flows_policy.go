package collaboration

import "time"

func flowTerminal(status string) bool {
	switch status {
	case "completed", "failed_final", "stopped":
		return true
	}
	return false
}

func flowCutoff(start time.Time, budget time.Duration, limit *time.Time) time.Time {
	end := start.Add(budget)
	if limit != nil && limit.Before(end) {
		return *limit
	}
	return end
}

func flowCanAnswer(now, until time.Time) bool {
	return now.Before(until)
}

func flowRelease(now, until time.Time, paused, sameVersion, permitted, unknown bool) string {
	switch {
	case unknown:
		return "reconciling"
	case !permitted:
		return "closed"
	case !now.Before(until):
		return "expired"
	case paused:
		return "paused"
	case !sameVersion:
		return "needs_replan"
	default:
		return "ready"
	}
}

func flowObservation(binding, engine, children string, stopping, paused bool) string {
	if engine == "" && (binding == "sealed" || binding == "reserved") && stopping {
		return "absent"
	}
	switch engine {
	case "pending", "running", "paused":
		if stopping {
			return "requested"
		}
		return "running"
	case "success", "failed", "canceled":
		switch children {
		case "pending":
			if stopping {
				return "stopping"
			}
			return "waiting"
		case "confirmed":
		default:
			return "unknown"
		}
		if stopping {
			if engine == "canceled" {
				return "stopped"
			}
			return "natural"
		}
		if paused {
			return "observed"
		}
		if engine == "success" {
			return "success"
		}
		return "failed"
	default:
		return "unknown"
	}
}

func flowReviewAt(start, now time.Time, attempt int) (time.Time, bool) {
	escalation := start.Add(24 * time.Hour)
	if !now.Before(escalation) {
		return now.Add(24 * time.Hour), true
	}
	delay := 6 * time.Hour
	switch attempt {
	case 0:
		delay = time.Minute
	case 1:
		delay = 5 * time.Minute
	case 2:
		delay = 30 * time.Minute
	}
	return flowCutoff(now, delay, &escalation), false
}
