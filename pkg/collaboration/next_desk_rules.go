package collaboration

import (
	"slices"
	"time"
)

func deskWake(kind string, legacy bool, now, requested, due, hard time.Time) (time.Time, bool) {
	if !requested.After(now) || requested.After(now.Add(168*time.Hour)) {
		return time.Time{}, false
	}
	switch kind {
	case "prepare", "revise", "follow_up":
	default:
		return time.Time{}, false
	}
	wake := requested
	if !due.IsZero() && due.Before(wake) {
		wake = due
	}
	if !hard.IsZero() && hard.Add(-30*time.Minute).Before(wake) {
		wake = hard.Add(-30 * time.Minute)
	}
	if legacy {
		deadline := hard
		if deadline.IsZero() {
			deadline = due
		}
		if !deadline.IsZero() && deadline.Add(-24*time.Hour).Before(wake) {
			wake = deadline.Add(-24 * time.Hour)
		}
	}
	if !wake.After(now) {
		return time.Time{}, false
	}
	return wake, true
}

func deskStep(status string, paused bool, allowed []string) (string, string) {
	switch status {
	case "reconciling":
		return "verify_execution", "verify"
	case "launching":
		return "wait_execution", "waiting"
	case "stopping":
		return "wait_stop", "waiting"
	}
	if paused {
		if slices.Contains(allowed, "flow.resume") {
			return "resume", "mine"
		}
		return "wait_resume", "waiting"
	}
	for _, step := range [][2]string{{"gate.answer", "answer"}, {"gate.confirm", "confirm"}, {"flow.question", "plan"}, {"flow.retry", "replan"}} {
		if slices.Contains(allowed, step[0]) {
			return step[1], "mine"
		}
	}
	if status == "pending" {
		return "wait_gate", "waiting"
	}
	return "wait_execution", "waiting"
}
