package workmetrics

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func trialSample(asOf time.Time) trialInput {
	from := asOf.Add(-48 * time.Hour)
	in := trialInput{From: from, Until: asOf, Class: 1, Cycle: true, Stable: true, Covered: true, CostsCovered: true, ExpectedItems: 60}
	for i := 1; i <= 60; i++ {
		item := trialItem{ID: uint64(i), Class: 1, Cohort: "pilot", Opened: from, Until: asOf.Add(time.Hour), Rebuild: "none"}
		delay := 8 * time.Second
		if i > 30 {
			item.Cohort = "control"
			delay = 10 * time.Second
		}
		in.Items = append(in.Items, item)
		count := 3
		if (i-1)%30 < 10 {
			count++
		}
		for k := 0; k < count; k++ {
			start := from.Add(time.Hour * time.Duration(k+1))
			in.Effects = append(in.Effects, trialEffect{ID: uint64(len(in.Effects) + 1), Generation: 1, Item: item.ID, Kind: "handled", Effect: "answered", Since: start, At: start.Add(delay), Role: "lead", Entry: "hosted", ActorCohort: item.Cohort})
		}
	}
	in.ExpectedEffects = len(in.Effects)
	return in
}

func trialExtra(in *trialInput, item uint64, kind string, version uint64, fee int64) {
	in.Effects = append(in.Effects, trialEffect{ID: uint64(len(in.Effects) + 1), Generation: 1, Item: item, Kind: kind, At: in.Until.Add(-5 * time.Second), Version: version, Fee: fee})
	in.ExpectedEffects++
}

func TestNextMetricsTrialRetainsOriginalGroupAndFailedCosts(t *testing.T) {
	end := time.Date(2026, 12, 29, 9, 0, 0, 0, time.UTC)
	in := trialSample(end)
	in.Items[4].Rebuild = "unknown"
	in.Effects[0].ActorCohort = "control"
	in.Effects[0].Entry = "self"
	in.Effects[0].Since = in.From
	in.Effects[0].At = in.From.Add(24 * time.Hour)
	for _, kind := range []string{"admission", "start", "permission", "delivered", "accepted", "changes_requested", "changes_requested"} {
		trialExtra(&in, 1, kind, 7, 0)
	}
	trialExtra(&in, 1, "fee", 7, 25)
	for _, kind := range []string{"admission", "canceled", "responsibility_changed", "read", "reminder", "retry", "wakeup", "device_accepted", "device_unknown", "overdue", "window_reconsent", "recreated_after_exhaustion", "old_execution_pending", "rerun"} {
		trialExtra(&in, 2, kind, 0, 0)
	}
	trialExtra(&in, 2, "fee", 0, 44)
	in.Effects = append(in.Effects, in.Effects[0])
	in.Effects = append(in.Effects, trialEffect{ID: 123456789, Generation: 1, Item: 2, Kind: "pending", Since: in.From.Add(2 * time.Hour), Role: "owner", Entry: "hosted", ActorCohort: "control"})
	in.ExpectedEffects++
	r := measureTrial(in, end, "team", Observations{})
	require.Equal(t, "pass", r.Status, r.Reasons)
	require.Equal(t, 1, r.Replays)
	require.Equal(t, 30, r.Pilot.Items)
	require.Equal(t, 100, r.Pilot.Actions)
	require.Equal(t, 100, r.Control.Actions)
	require.Equal(t, 1, r.Pilot.CrossGroup)
	require.Equal(t, 1, r.Pilot.CrossDay)
	require.Equal(t, 1, r.Pilot.Pending.Count)
	require.Equal(t, 46*3600.0, *r.Pilot.Pending.OldestSeconds)
	require.Equal(t, 1, r.Pilot.Outcomes["changes_requested"])
	require.Equal(t, 1, r.Pilot.Outcomes["canceled"])
	require.Equal(t, 1, r.Pilot.Outcomes["old_execution_pending"])
	require.Equal(t, 1, r.Pilot.UnknownRebuilds)
	require.Equal(t, 1, r.Pilot.Events["read"])
	require.Equal(t, 1, r.Pilot.Events["retry"])
	require.Equal(t, ratio(2, 30), r.Pilot.PerItem.Admissions)
	require.Equal(t, ratio(69, 30), r.Pilot.PerItem.Fees)
	require.Equal(t, ratio(25, 1), r.Pilot.PerAccepted.Fees)
	require.Equal(t, ratio(1, 1), r.Pilot.PerAccepted.Permissions)
	require.Equal(t, "no_samples", r.Control.PerAccepted.Fees.Status)
	require.Equal(t, "met", r.Reference)
	require.Equal(t, 8000.0, *r.Pilot.Handling.MedianMS)
	require.Equal(t, 10000.0, *r.Control.Handling.P95MS)
	require.Len(t, r.Pilot.ByActor, 3)
	raw, err := json.Marshal(r)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "123456789")
	require.NotContains(t, string(raw), "\"id\"")
}

func TestNextMetricsTrialCannotSelectSurvivors(t *testing.T) {
	end := time.Date(2026, 12, 29, 9, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name   string
		change func(*trialInput)
	}{
		{"29 eligible", func(in *trialInput) { in.Items = in.Items[:59]; in.ExpectedItems-- }},
		{"pilot 99", func(in *trialInput) { in.Effects = in.Effects[1:]; in.ExpectedEffects-- }},
		{"control 99", func(in *trialInput) { in.Effects = in.Effects[:199]; in.ExpectedEffects-- }},
		{"empty", func(in *trialInput) { in.Items = nil; in.Effects = nil }},
		{"no domain change", func(in *trialInput) { in.Effects[0].Effect = "read" }},
		{"open counts as handling", func(in *trialInput) { in.Effects[0].Kind = "read"; in.Effects[0].Effect = "" }},
		{"conflicting replay", func(in *trialInput) { v := in.Effects[0]; v.Item++; in.Effects = append(in.Effects, v) }},
		{"same item in both", func(in *trialInput) { in.Items[30].ID = in.Items[0].ID }},
		{"different class", func(in *trialInput) { in.Items[1].Class++ }},
		{"future", func(in *trialInput) { in.Effects[0].At = end }},
		{"source gone", func(in *trialInput) { in.Items[0].Until = end }},
		{"too old", func(in *trialInput) { in.From = end.Add(-31 * 24 * time.Hour); in.Items[0].Opened = in.From }},
		{"no clock", func(in *trialInput) { in.Effects[0].Since = time.Time{} }},
		{"time reversed", func(in *trialInput) { in.Effects[0].At = in.From }},
		{"cost not covered", func(in *trialInput) { in.CostsCovered = false }},
		{"missing denominator", func(in *trialInput) { in.ExpectedEffects++ }},
		{"unfinished cycle", func(in *trialInput) { in.Cycle = false }},
		{"different rules", func(in *trialInput) { in.Stable = false }},
		{"not reviewed", func(in *trialInput) { in.Covered = false }},
		{"negative fee", func(in *trialInput) { trialExtra(in, 1, "fee", 0, -1) }},
		{"fee overflow", func(in *trialInput) { trialExtra(in, 1, "fee", 0, 1<<62); trialExtra(in, 1, "fee", 0, 1<<62) }},
		{"private role", func(in *trialInput) { in.Effects[0].Role = "private" }},
		{"rebuild inferred", func(in *trialInput) { in.Items[0].Rebuild = "automatic" }},
		{"no acceptance key", func(in *trialInput) { trialExtra(in, 1, "accepted", 0, 0) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := trialSample(end)
			tc.change(&in)
			got := measureTrial(in, end, "team", Observations{})
			require.Equal(t, "unknown", got.Status, got.Reasons)
			require.Equal(t, "unknown", got.Reference)
			data, _ := json.Marshal(got)
			require.NotContains(t, string(data), "private")
		})
	}
	in := trialSample(end)
	in.Effects[0].ID = 2
	in.Effects[0].Generation++
	for i := 0; i < 100; i++ {
		in.Effects[i].At = in.Effects[i].Since.Add(time.Minute)
	}
	r := measureTrial(in, end, "team", Observations{})
	require.Equal(t, "pass", r.Status, r.Reasons)
	require.Equal(t, "not_met", r.Reference)
}

func trialExternal(in *trialInput, kind string, count int, start uint64) observationInput {
	obs := nextObservations(in.Until)
	proto := obs.Transitions[0]
	proto.Kind = kind
	proto.Path = "event"
	proto.Trusted = true
	proto.External = observedTime(proto.Verified.At.Add(-time.Minute), 0)
	obs.Transitions = nil
	obs.ExpectedTransitions = count
	for n := 0; n < count; n++ {
		v := proto
		v.Item = uint64(n + 1)
		v.ID = start + uint64(n)
		if kind == "required" {
			v.Delivered = true
			v.Version = 7
			trialExtra(in, v.Item, "delivered", v.Version, 0)
		}
		obs.Transitions = append(obs.Transitions, v)
	}
	return obs
}

func TestNextMetricsTrialExternalNeverPoolsOrCountsReceipt(t *testing.T) {
	end := time.Date(2026, 12, 29, 9, 0, 0, 0, time.UTC)
	for _, profile := range []string{"tracking", "required"} {
		in := trialSample(end)
		obs := trialExternal(&in, profile, 20, 1)
		measured := observeEvidence(obs, end, true, true)
		require.Equal(t, "pass", measured.Status)
		r := measureTrial(in, end, profile, measured)
		require.Equal(t, "pass", r.Status, r.Reasons)
		if profile == "required" {
			require.Equal(t, 20, r.Required)
			require.Zero(t, r.Tracking)
		} else {
			require.Equal(t, 20, r.Tracking)
			require.Zero(t, r.Required)
		}
		obs.Transitions[0].Item = 45
		obs.Transitions = append(obs.Transitions, obs.Transitions[1])
		v := obs.Transitions[1]
		v.Kind = "tracking"
		if profile == "tracking" {
			v.Kind = "required"
		}
		v.ID = 21
		obs.Transitions = append(obs.Transitions, v)
		obs.ExpectedTransitions++
		r = measureTrial(in, end, profile, observeEvidence(obs, end, true, true))
		require.Equal(t, "unknown", r.Status, r.Reasons)
	}
	in := trialSample(end)
	obs := trialExternal(&in, "required", 20, 1)
	obs.Transitions[0].Version++
	require.Equal(t, "unknown", measureTrial(in, end, "required", observeEvidence(obs, end, true, true)).Status)
	obs.Transitions[0].Version--
	obs.Transitions[0].Delivered = false
	require.Equal(t, "unknown", measureTrial(in, end, "required", observeEvidence(obs, end, true, true)).Status)
	obs.Transitions[0].Delivered = true
	in.Tracking = true
	require.Equal(t, "unknown", measureTrial(in, end, "required", observeEvidence(obs, end, true, true)).Status)
	more := trialExternal(&in, "tracking", 20, 21)
	obs.Transitions = append(obs.Transitions, more.Transitions...)
	obs.ExpectedTransitions += 20
	require.Equal(t, "pass", measureTrial(in, end, "required", observeEvidence(obs, end, true, true)).Status)
	doc := trialDocument{Schema: 2, Source: "trial", Profile: "required", AsOf: end, Trial: in, Observations: obs}
	data, err := json.Marshal(doc)
	require.NoError(t, err)
	result, err := NextTrial(bytes.NewReader(data))
	require.NoError(t, err)
	require.Equal(t, "pass", result.Status, result.Reasons)
	doc.Source = "engineering"
	data, _ = json.Marshal(doc)
	_, err = NextTrial(bytes.NewReader(data))
	require.Error(t, err)
	doc.Source = "trial"
	for _, p := range []string{"lab", "parallel", "all", "private"} {
		doc.Profile = p
		data, _ = json.Marshal(doc)
		_, err = NextTrial(bytes.NewReader(data))
		require.Error(t, err)
	}
}
