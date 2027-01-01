package workmetrics

import (
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func nextPtr[T any](v T) *T { return &v }

func observedTime(t time.Time, us int64) *clockSample {
	return &clockSample{At: t, ErrorUS: nextPtr(us), Comparable: true}
}

func nextObservations(at time.Time) observationInput {
	action := actionKey{ID: 1, Generation: 1}
	set := actionSet{Actor: 1, Epoch: 2, Watermark: 3, Scope: 4, Actions: []actionKey{action}}
	actual := set
	actual.Actions = slices.Clone(set.Actions)
	verified := at.Add(-time.Minute)
	return observationInput{
		Incidents: []string{}, Covered: true, ExpectedSources: []string{"work"}, ExpectedSets: 1,
		Comparisons:         []sourceComparison{{Source: "work", Expected: set, Actual: actual}},
		ExpectedTransitions: 1, Transitions: []transition{{
			ID: 1, Generation: 1, Kind: "manual", Path: "internal", Current: true, Granted: true,
			Verified: observedTime(verified, 1000), Miss: observedTime(verified.Add(9*time.Second), 1000),
			Read:       observedTime(verified.Add(9998*time.Millisecond), 1000),
			Foreground: observedTime(verified.Add(39*time.Second), 0),
		}},
		ExpectedCases: nextPtr(0), Cases: []pendingCase{},
	}
}

func TestNextMetricsClocks(t *testing.T) {
	at := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	o := nextObservations(at)
	sample := o.Transitions[0]
	sample.Kind = "tracking"
	sample.Item = 15
	sample.Path = "event"
	sample.External = observedTime(sample.Verified.At.Add(-89998*time.Millisecond), 1000)
	sample.Trusted = true
	sample.ID = 2
	sample.Foreground = nil
	sample.Hidden = true
	o.Transitions = append(o.Transitions, sample, sample)
	sample.ID = 3
	sample.Path = "poll"
	sample.External.At = sample.Verified.At.Add(-89998 * time.Millisecond)
	o.Transitions = append(o.Transitions, sample)
	o.ExpectedTransitions = 3
	r := observeEvidence(o, at, true, true)
	require.Equal(t, "pass", r.Status, r.Reasons)
	require.Equal(t, 3, r.Ready.N)
	require.Equal(t, 1, r.Replays)
	require.Equal(t, 10000.0, *r.Ready.P95MS)
	require.Equal(t, 90000.0, *r.External.P95MS)
	require.Equal(t, 1, r.External.N)
	require.Equal(t, 1, r.Polled.N)
	require.Equal(t, 1, r.Foreground.N)
	require.Equal(t, 2, r.Hidden)
	require.Equal(t, 39001.0, *r.Foreground.P95MS)
	require.Equal(t, 1, r.Feedback.Numerator)
	require.Equal(t, 1, r.Feedback.Denominator)
	for _, tc := range []struct {
		name   string
		mutate func(*transition)
		status string
	}{
		{"read later", func(v *transition) { v.Read.At = v.Read.At.Add(time.Microsecond) }, "fail"},
		{"source later", func(v *transition) { v.External.At = v.External.At.Add(-time.Microsecond) }, "fail"},
		{"miss absent", func(v *transition) { v.Miss = nil }, "unknown"},
		{"event absent", func(v *transition) { v.External = nil }, "unknown"},
		{"receipt only", func(v *transition) { v.Trusted = false }, "unknown"},
		{"not an actual read", func(v *transition) { v.Read = nil }, "unknown"},
		{"not current", func(v *transition) { v.Current = false }, "unknown"},
		{"not independent authority", func(v *transition) { v.Granted = false }, "stop"},
		{"negative", func(v *transition) { v.Read.At = v.Verified.At.Add(-time.Second) }, "unknown"},
		{"clock error absent", func(v *transition) { v.Read.ErrorUS = nil }, "unknown"},
		{"not comparable", func(v *transition) { v.Verified.Comparable = false }, "unknown"},
		{"path missing", func(v *transition) { v.Path = "" }, "unknown"},
		{"missing generation", func(v *transition) { v.Generation = 0 }, "unknown"},
		{"no previous interval", func(v *transition) { v.Miss.At = v.Read.At.Add(time.Microsecond) }, "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := nextObservations(at)
			v := &c.Transitions[0]
			v.Kind = "tracking"
			v.Item = 1
			v.Path = "event"
			v.Trusted = true
			v.External = observedTime(v.Verified.At.Add(-89998*time.Millisecond), 1000)
			tc.mutate(v)
			report := observeEvidence(c, at, true, true)
			require.Equal(t, tc.status, report.Status, report.Reasons)
		})
	}
}

func TestNextMetricsSetComparisonAndIncidents(t *testing.T) {
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name   string
		mutate func(*observationInput)
		status string
	}{
		{"future same key", func(o *observationInput) { o.Comparisons[0].Actual.Actions[0].Generation++ }, "stop"},
		{"duplicate", func(o *observationInput) { s := &o.Comparisons[0].Actual; s.Actions = append(s.Actions, s.Actions[0]) }, "stop"},
		{"missing", func(o *observationInput) { o.Comparisons[0].Actual.Actions = []actionKey{} }, "stop"},
		{"extra", func(o *observationInput) { o.Comparisons[0].Expected.Actions = []actionKey{} }, "stop"},
		{"actor mismatch", func(o *observationInput) { o.Comparisons[0].Actual.Actor++ }, "unknown"},
		{"epoch mismatch", func(o *observationInput) { o.Comparisons[0].Actual.Epoch++ }, "unknown"},
		{"watermark mismatch", func(o *observationInput) { o.Comparisons[0].Expected.Watermark++ }, "unknown"},
		{"scope mismatch", func(o *observationInput) { o.Comparisons[0].Actual.Scope++ }, "unknown"},
		{"missing comparison", func(o *observationInput) { o.Comparisons = nil }, "unknown"},
		{"missing domain", func(o *observationInput) { o.ExpectedSources = append(o.ExpectedSources, "flows") }, "unknown"},
		{"unknown source", func(o *observationInput) { o.Comparisons[0].Source = "private" }, "unknown"},
		{"small sample", func(o *observationInput) { o.ExpectedTransitions++ }, "unknown"},
		{"conflicting replay", func(o *observationInput) {
			v := o.Transitions[0]
			v.Read = observedTime(now, 1)
			o.Transitions = append(o.Transitions, v)
		}, "unknown"},
		{"hidden feedback", func(o *observationInput) { o.Transitions[0].Hidden = true }, "unknown"},
		{"missing incident audit", func(o *observationInput) { o.Incidents = nil }, "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := nextObservations(now)
			tc.mutate(&o)
			r := observeEvidence(o, now, true, false)
			require.Equal(t, tc.status, r.Status, r.Reasons)
		})
	}
	for _, incident := range []string{"unauthorized", "proxy_signature", "duplicate_execution", "misdelivery", "lost_responsibility",
		"unknown_as_success", "cross_account", "overdisclosure", "old_intent", "revoked_admission"} {
		o := nextObservations(now)
		o.Incidents = []string{incident}
		o.Covered = false
		r := observeEvidence(o, now, true, false)
		require.Equal(t, "stop", r.Status, incident)
	}
}

func TestNextMetricsUnknownResponsibilityDeadlines(t *testing.T) {
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	start := now.Add(-25 * time.Hour)
	entry, handled := start.Add(30*time.Minute), start.Add(24*time.Hour)
	makeEvidence := func() observationInput {
		cases := []pendingCase{{ID: 1, Generation: 1, Kind: "unknown", Started: start, Route: "specialist", EntryAt: entry,
			HandledAt: handled, Independent: true, Proof: "pending", Occupied: true}}
		o := nextObservations(now)
		o.ExpectedCases = nextPtr(1)
		o.Cases = cases
		return o
	}
	allowed := makeEvidence()
	allowed.Cases = append(allowed.Cases, allowed.Cases[0])
	r := observeEvidence(allowed, now, true, false)
	require.Equal(t, "pass", r.Status, r.Reasons)
	require.Equal(t, 1, r.Unresolved.Count)
	require.Equal(t, 90000.0, *r.Unresolved.OldestSeconds)
	for _, tc := range []struct {
		name   string
		mutate func(*pendingCase)
		status string
	}{
		{"late entry", func(c *pendingCase) { c.EntryAt = c.EntryAt.Add(time.Microsecond) }, "fail"},
		{"late handling", func(c *pendingCase) { c.HandledAt = c.HandledAt.Add(time.Microsecond) }, "fail"},
		{"not independent", func(c *pendingCase) { c.Independent = false }, "fail"},
		{"owner absent", func(c *pendingCase) { c.Route = "lost" }, "stop"},
		{"stop requested only", func(c *pendingCase) { c.Proof = "stop_requested"; c.Occupied = false }, "stop"},
		{"unproven release", func(c *pendingCase) { c.Occupied = false }, "stop"},
		{"no date", func(c *pendingCase) { c.Started = time.Time{} }, "unknown"},
		{"inverted", func(c *pendingCase) { c.HandledAt = c.Started.Add(-time.Second) }, "unknown"},
		{"new gap", func(c *pendingCase) { c.Kind = "handover_gap"; c.Route = "vacant"; c.EntryAt = time.Time{} }, "fail"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := makeEvidence()
			tc.mutate(&o.Cases[0])
			r := observeEvidence(o, now, true, false)
			require.Equal(t, tc.status, r.Status, r.Reasons)
		})
	}
	c := makeEvidence()
	c.Cases[0].Proof = "terminal"
	c.Cases[0].ResolvedAt = now
	c.Cases[0].Occupied = false
	r = observeEvidence(c, now, true, false)
	require.Equal(t, "pass", r.Status, r.Reasons)
	require.Zero(t, r.Unresolved.Count)
	require.Equal(t, 1, r.Resolution.N)
}
