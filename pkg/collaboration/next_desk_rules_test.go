package collaboration

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNextDeskWakeBoundaries(t *testing.T) {
	now := time.Date(2026, 12, 29, 12, 0, 0, 123456000, time.UTC)
	hour, step := time.Hour, time.Microsecond
	for _, tc := range []struct {
		kind                       string
		legacy                     bool
		requested, due, hard, want time.Duration
	}{
		{"prepare", true, 168 * hour, 0, 0, 168 * hour},
		{"prepare", true, 168*hour + step, 0, 0, 0},
		{"prepare", true, 0, 0, 0, 0},
		{"prepare", true, -step, 0, 0, 0},
		{"revise", true, 2 * hour, 25 * hour, 0, hour},
		{"revise", true, 2 * hour, 24*hour + step, 0, step},
		{"revise", true, hour, 24 * hour, 0, 0},
		{"revise", true, hour, 24*hour - step, 0, 0},
		{"prepare", true, hour, 26 * hour, 24 * hour, 0},
		{"follow_up", true, 2 * hour, hour, 26 * hour, hour},
		{"follow_up", false, 2 * hour, 3 * hour, hour, 30 * time.Minute},
		{"follow_up", false, hour, 0, 30 * time.Minute, 0},
		{"follow_up", false, hour, 0, 30*time.Minute + step, step},
		{"follow_up", false, hour, -hour, 2 * hour, 0},
		{"follow_up", false, hour, 2 * hour, -hour, 0},
		{"review", false, hour, 0, 0, 0},
		{"fill_seat", true, hour, 0, 0, 0},
		{"verify_offer", true, hour, 0, 0, 0},
		{"accept_offer", true, hour, 0, 0, 0},
		{"confirm", true, hour, 0, 0, 0},
		{"check_answer", true, hour, 0, 0, 0},
		{"answer", true, hour, 0, 0, 0},
		{"", false, hour, 0, 0, 0},
	} {
		instant := func(d time.Duration) time.Time {
			if d == 0 {
				return time.Time{}
			}
			return now.Add(d)
		}
		when, ok := deskWake(tc.kind, tc.legacy, now, now.Add(tc.requested), instant(tc.due), instant(tc.hard))
		require.Equal(t, tc.want > 0, ok, "%v", tc)
		require.Equal(t, instant(tc.want), when, "%v", tc)
	}
}

func TestNextDeskFlowPriority(t *testing.T) {
	for _, tc := range []struct {
		state      string
		paused     bool
		allowed    []string
		kind, lane string
	}{
		{"reconciling", true, []string{"flow.resume"}, "verify_execution", "verify"},
		{"stopping", true, []string{"flow.resume"}, "wait_stop", "waiting"},
		{"launching", true, []string{"flow.resume"}, "wait_execution", "waiting"},
		{"running", true, []string{"flow.resume"}, "resume", "mine"},
		{"ready_for_executor", true, []string{"gate.confirm"}, "wait_resume", "waiting"},
		{"pending", false, []string{"flow.question", "gate.answer"}, "answer", "mine"},
		{"ready_for_executor", false, []string{"flow.question", "gate.confirm"}, "confirm", "mine"},
		{"planning", false, []string{"flow.retry", "flow.question"}, "plan", "mine"},
		{"needs_replan", false, []string{"flow.retry"}, "replan", "mine"},
		{"pending", false, []string{"flow.cancel"}, "wait_gate", "waiting"},
	} {
		kind, lane := deskStep(tc.state, tc.paused, tc.allowed)
		require.Equal(t, tc.kind, kind)
		require.Equal(t, tc.lane, lane)
	}
}
