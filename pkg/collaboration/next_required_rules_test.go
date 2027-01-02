package collaboration

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNextRequiredClockEdges(t *testing.T) {
	now := time.Date(2026, 12, 29, 10, 11, 12, 0, time.UTC)
	for _, delta := range []time.Duration{-time.Microsecond, 0, time.Microsecond} {
		r := requiredContext{ended: now.Add(-24*time.Hour - delta), observedUntil: now.Add(time.Minute), expires: now.Add(time.Hour)}
		require.Equal(t, delta < 0, r.canDeliver(now) == nil)
		r.ended = now.Add(-time.Minute)
		r.observedUntil = now.Add(-delta)
		require.Equal(t, delta < 0, r.canDeliver(now) == nil)
		r.observedUntil = now.Add(time.Minute)
		r.expires = now.Add(-delta)
		require.Equal(t, delta < 0, r.canDeliver(now) == nil)
		through := now.Add(-300*time.Second - delta)
		require.Equal(t, delta < 0, requiredCovered(now, through, now, false))
		require.False(t, requiredCovered(now, through, now, true))
	}
	require.False(t, requiredCovered(now, now.Add(time.Microsecond), now, false))
	require.False(t, requiredCovered(now, now, now.Add(time.Microsecond), false))
	require.False(t, requiredCovered(now, now, now.Add(-time.Microsecond), false))
	require.False(t, requiredCovered(now, time.Time{}, now, false))
	for _, end := range []time.Time{now.Add(time.Microsecond), {}} {
		r := requiredContext{ended: end, expires: now.Add(time.Hour), observedUntil: now.Add(time.Minute)}
		require.Error(t, r.canDeliver(now))
	}
}

func TestNextRequiredReviewPermutations(t *testing.T) {
	total := 0
	for n := 1; n <= 5; n++ {
		var walk func([]int)
		walk = func(order []int) {
			if len(order) < n {
				for choice := range n {
					if !slices.Contains(order, choice) {
						walk(append(order, choice))
					}
				}
				return
			}
			total++
			for stop := -1; stop < n; stop++ {
				members := make([]reviewMember, n)
				for k := range n {
					members[k] = reviewMember{slot: fmt.Sprint("R", k+1), term: id(), user: id(), epoch: 1, version: 1}
				}
				for idx, k := range order {
					choice := "accepted"
					if stop == idx {
						choice = "changes_requested"
					}
					if n > 1 {
						actual, ok := reviewVoteOutcome(members, members[k].term, choice)
						require.True(t, ok)
						expected := choice
						if idx+1 < n && idx != stop {
							expected = "recorded"
						}
						require.Equal(t, expected, actual)
					}
					if idx == stop {
						break
					}
					members[k].version = 2
					members[k].vote = "accepted"
					if n > 1 {
						_, ok := reviewVoteOutcome(members, members[k].term, "accepted")
						require.False(t, ok)
					}
				}
			}
		}
		walk(nil)
	}
	require.Equal(t, 153, total)
}

func TestNextRequiredProjectionDoesNotAcceptPrivateFields(t *testing.T) {
	base := M{"schema": "proof_projection_v1", "policy_ref": id(), "policy_version": int64(1), "execution_ref": "opaque", "manifest_ref": "manifest", "checkouts": []any{M{"alias": "A", "branch": "main", "commit": "m"}}, "environment": "ci", "suites": []string{"api"}, "result": "passed", "disclosure_ref": id(), "gaps": []string{}}
	projection, err := requiredProjection(base, 3)
	require.NoError(t, err)
	require.Equal(t, "v3", str(projection, "version_alias"))
	for _, field := range []string{"token", "endpoint", "run_ref", "repository_id", "log", "observed_at", "unknown"} {
		base[field] = "private"
		_, err := requiredProjection(base, 3)
		require.Error(t, err)
		delete(base, field)
	}
	list(base, "checkouts")[0].(M)["url"] = "private"
	_, err = requiredProjection(base, 3)
	require.Error(t, err)
}

func TestNextRequiredProofScopePriority(t *testing.T) {
	now := time.Now()
	for _, slot := range []string{"O", "L", "R1", "R2", "R3", "R4", "R5", "file"} {
		require.True(t, lossEarlier(loss{at: now, order: 1, slot: slot}, loss{at: now, order: 1, slot: "proof"}))
	}
	require.True(t, lossEarlier(loss{at: now, order: 1, slot: "proof"}, loss{at: now, order: 2, slot: "O"}))
}
