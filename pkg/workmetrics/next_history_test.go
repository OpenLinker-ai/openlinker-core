package workmetrics

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func historySample(source string, asOf time.Time, days int) historyInput {
	from := asOf.AddDate(0, 0, -days)
	in := historyInput{From: from, Until: asOf, ApprovedAt: from.Add(-time.Hour), ApprovalSHA256: strings.Repeat("e", 64), RulesSHA256: strings.Repeat("a", 64), Class: 1, Cycle: true}
	for i := 0; i < days; i++ {
		date := from.AddDate(0, 0, i).Format(time.DateOnly)
		day := historyDay{Date: date, RulesSHA256: in.RulesSHA256, SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(date))), Complete: true, Independent: true,
			Missing: nextPtr(0), Incidents: nextPtr(0), Late: nextPtr(0), Measured: nextPtr(100), Expected: nextPtr(100)}
		cohort := dailyCohort{Items: 1, Actions: 4, Handling: []durationBin{{LowerUS: 8000, UpperUS: 8000, Count: 4}},
			Unfinished: nextPtr(0), Covered: true}
		if source == "baseline" {
			day.Baseline = &cohort
		} else {
			day.Pilot = &cohort
			control := cohort
			control.Handling = []durationBin{{10000, 10000, 4}}
			day.Control = &control
			day.Probes = &dailyProbes{Ready: []durationBin{{1, 10000000, 1}}, Event: []durationBin{}, Poll: []durationBin{}, Foreground: []durationBin{}, Expected: 1}
		}
		in.Days = append(in.Days, day)
	}
	return in
}

func TestNextMetricsDailyWeightedIntervals(t *testing.T) {
	bins := []durationBin{{1000000, 1000000, 950}, {99000000, 99100000, 50}}
	d, ok := mergedDuration(bins)
	require.True(t, ok)
	require.Equal(t, 1000, d.N)
	require.Equal(t, int64(1000000), *d.P95UpperUS)
	require.Equal(t, int64(1000000), *d.MedianLowerUS)
	bins[0].Count--
	bins[1].Count++
	d, ok = mergedDuration(bins)
	require.True(t, ok)
	require.Equal(t, int64(99000000), *d.P95LowerUS)
	require.Equal(t, int64(99100000), *d.P95UpperUS)
	d, ok = mergedDuration([]durationBin{{9, 15, 1}, {10, 11, 1}, {1, 30, 1}})
	require.True(t, ok)
	require.Equal(t, int64(9), *d.MedianLowerUS)
	require.Equal(t, int64(15), *d.MedianUpperUS)
	for _, bad := range []durationBin{{0, -1, 1}, {-1, 2, 1}, {5, 1, 1}, {1, 2, 0}, {0, 0, 1 << 60}} {
		_, valid := mergedDuration([]durationBin{bad})
		require.False(t, valid)
	}
	d, ok = mergedDuration([]durationBin{})
	require.True(t, ok)
	require.Nil(t, d.P95UpperUS)
}

func TestNextMetricsDailyPredeclaredBaseline(t *testing.T) {
	end := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	in := historySample("baseline", end, 7)
	r := measureHistory(in, end, "baseline", "team")
	require.Equal(t, "pass", r.Status, r.Reasons)
	require.Equal(t, 7, r.Days)
	require.Equal(t, 7, r.Baseline.Items)
	require.Equal(t, 28, r.Baseline.Actions)
	require.Equal(t, "unknown", measureHistory(historySample("baseline", end, 6), end, "baseline", "team").Status)
	for _, tc := range []struct {
		name   string
		change func(*historyInput)
		status string
	}{
		{"one missing day", func(i *historyInput) { i.Days = i.Days[1:] }, "unknown"},
		{"repeated day", func(i *historyInput) { i.Days[2].Date = i.Days[1].Date }, "unknown"},
		{"repeated proof", func(i *historyInput) { i.Days[1].SHA256 = i.Days[0].SHA256 }, "unknown"},
		{"different rules", func(i *historyInput) { i.Days[4].RulesSHA256 = strings.Repeat("c", 64) }, "unknown"},
		{"later approval", func(i *historyInput) { i.ApprovedAt = i.From.Add(time.Microsecond) }, "unknown"},
		{"missing receipt", func(i *historyInput) { i.ApprovalSHA256 = "" }, "unknown"},
		{"missing audit", func(i *historyInput) { i.Days[0].Independent = false }, "unknown"},
		{"missing count", func(i *historyInput) { i.Days[0].Missing = nil }, "unknown"},
		{"missing denominator", func(i *historyInput) { i.Days[0].Expected = nil }, "unknown"},
		{"not measured", func(i *historyInput) { i.Days[0].Measured = nextPtr(99) }, "unknown"},
		{"unfinished day", func(i *historyInput) { i.Days[0].Complete = false }, "unknown"},
		{"reused pilot group", func(i *historyInput) { i.Days[0].Pilot = i.Days[0].Baseline }, "unknown"},
		{"wrong histogram", func(i *historyInput) { i.Days[0].Baseline.Actions++ }, "unknown"},
		{"late case", func(i *historyInput) { i.Days[0].Late = nextPtr(1) }, "fail"},
		{"hard incident", func(i *historyInput) { i.Days[0].Incidents = nextPtr(1); i.Days[1].Expected = nil }, "stop"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sample := historySample("baseline", end, 7)
			tc.change(&sample)
			got := measureHistory(sample, end, "baseline", "team")
			require.Equal(t, tc.status, got.Status, got.Reasons)
		})
	}
}

func TestNextMetricsDailyLongTrialBlocksAmbiguousThreshold(t *testing.T) {
	end := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	in := historySample("trial", end, 40)
	r := measureHistory(in, end, "trial", "team")
	require.Equal(t, "pass", r.Status, r.Reasons)
	require.Equal(t, 40, r.Pilot.Items)
	require.Equal(t, 160, r.Control.Actions)
	require.Equal(t, "met", r.Reference)
	require.Equal(t, ratio(4000, 4000), r.Coverage)
	require.Equal(t, 40, r.Ready.N)
	in.Days[0].Probes.Ready = []durationBin{{9999999, 10000001, 1000}}
	in.Days[0].Probes.Expected = 1000
	require.Equal(t, "unknown", measureHistory(in, end, "trial", "team").Status)
	in.Days[0].Probes.Ready[0].LowerUS = 10000001
	require.Equal(t, "fail", measureHistory(in, end, "trial", "team").Status)
	in = historySample("trial", end, 40)
	require.Equal(t, "unknown", measureHistory(in, end, "trial", "tracking").Status)
	for i := range in.Days {
		in.Days[i].Probes.Event = []durationBin{{90000000, 90000000, 1}}
		if i < 20 {
			in.Days[i].Pilot.Tracking = 1
		}
	}
	require.Equal(t, "pass", measureHistory(in, end, "trial", "tracking").Status)
	in.Days[0].Pilot.Tracking--
	in.Days[0].Pilot.Required++
	require.Equal(t, "unknown", measureHistory(in, end, "trial", "tracking").Status)
	require.Equal(t, "unknown", measureHistory(in, end, "trial", "required").Status)
	doc := historyDocument{Schema: 2, Source: "trial", Profile: "team", AsOf: end, History: historySample("trial", end, 40)}
	raw, err := json.Marshal(doc)
	require.NoError(t, err)
	got, err := NextHistory(bytes.NewReader(raw))
	require.NoError(t, err)
	require.Equal(t, "pass", got.Status, got.Reasons)
	doc.Source = "engineering"
	raw, _ = json.Marshal(doc)
	_, err = NextHistory(bytes.NewReader(raw))
	require.Error(t, err)
}
