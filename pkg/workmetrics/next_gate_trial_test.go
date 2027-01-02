package workmetrics

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNextMetricsGateExpansion(t *testing.T) {
	for _, tc := range []struct {
		name   string
		edit   func(*gateBrief)
		status string
	}{
		{"no baseline", func(d *gateBrief) { d.Baseline = nil }, "unknown"},
		{"no actual sample", func(d *gateBrief) { d.Trial = nil }, "unknown"},
		{"borrowed lab", func(d *gateBrief) { d.Trial.Source = "engineering" }, "unknown"},
		{"overlap", func(d *gateBrief) { d.Trial.From = d.Baseline.Until.Add(-time.Second) }, "unknown"},
		{"unapproved days", func(d *gateBrief) { d.Baseline.History.ApprovedAt = d.AsOf }, "unknown"},
		{"insufficient days", func(d *gateBrief) { d.Baseline.History.Days = d.Baseline.History.Days[1:] }, "unknown"},
		{"day shares cell", func(d *gateBrief) { d.Baseline.History.Days[0].SHA256 = d.Cells[1].SHA256 }, "unknown"},
		{"different cohort", func(d *gateBrief) { d.Baseline.History.Class++ }, "unknown"},
		{"day rules mismatch", func(d *gateBrief) { d.Baseline.History.RulesSHA256 = nextHash("different") }, "unknown"},
		{"missing cross review", func(d *gateBrief) { d.Trial.Reviewer = d.Trial.Runner }, "unknown"},
		{"late signature", func(d *gateBrief) { d.Signoffs[1].At = d.Signoffs[1].At.Add(time.Second) }, "unknown"},
		{"expanded without pilot", func(d *gateBrief) { d.Signoffs = []gateSignoff{d.Signoffs[0], d.Signoffs[2]} }, "unknown"},
		{"same ceremony", func(d *gateBrief) { d.Signoffs[2].SHA256 = d.Signoffs[0].SHA256 }, "unknown"},
		{"unknown cause", func(d *gateBrief) { d.Trial.Observations = nil }, "unknown"},
		{"untrusted clock", func(d *gateBrief) { d.Trial.Observations.Transitions[0].Read.Comparable = false }, "unknown"},
		{"cancelled subset", func(d *gateBrief) { d.Trial.Trial.ExpectedItems-- }, "unknown"},
		{"future events", func(d *gateBrief) { d.Trial.Until = d.AsOf.Add(time.Hour) }, "unknown"},
		{"borrow groups", func(d *gateBrief) { d.Trial.Groups = nextParallelSamples() }, "unknown"},
		{"caught incident", func(d *gateBrief) { d.Trial.Observations.Incidents = []string{"mistake"} }, "stop"},
		{"partial disclosure", func(d *gateBrief) { d.Trial.Observations.Transitions[0].Granted = false; d.Trial.Source = "drill" }, "stop"},
		{"both histories", func(d *gateBrief) { d.Trial.History = d.Baseline.History }, "unknown"},
		{"daily incident even without enrollment", func(d *gateBrief) { d.Baseline.History.Days[0].Incidents = nextPtr(1); d.Trial = nil }, "stop"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := gateExample("team", "expansion")
			tc.edit(&d)
			r := assessGate(d)
			require.Equal(t, tc.status, r.Status, r.Reasons)
			require.False(t, r.Authorized)
		})
	}
	d := gateExample("parallel", "expansion")
	d.Trial.Groups = d.Trial.Groups[:15]
	require.Equal(t, "unknown", assessGate(d).Status)
	d = gateExample("team", "pilot")
	d.Trial = gateExample("team", "expansion").Trial
	require.NotEqual(t, "pass", assessGate(d).Status)
	d = gateExample("team", "expansion")
	history := historySample("trial", d.AsOf, 35)
	history.ApprovalSHA256 = nextHash("daily_trial")
	d.Trial.Trial = nil
	d.Trial.Observations = nil
	d.Trial.From = history.From
	d.Trial.History = &history
	d.Signoffs[1].At = history.From
	base := historySample("baseline", history.From, 7)
	d.Baseline.History = &base
	d.Baseline.From, d.Baseline.Until = base.From, base.Until
	d.Engineering.From, d.Engineering.Until = base.From.Add(-time.Hour), base.From
	d.Drill.From, d.Drill.Until = d.Engineering.From, d.Engineering.Until
	d.Engineering.Observations = gateObservations("team", base.From)
	d.Drill.Observations = gateObservations("team", base.From)
	d.Signoffs[0].At = base.From
	r := testGate(t, d)
	require.Equal(t, "pass", r.Status, r.Reasons)
	history.Days[0].Probes.Ready[0].Count = 0
	require.NotEqual(t, "pass", testGate(t, d).Status)
}

func TestNextMetricsGateRejectsUnboundInput(t *testing.T) {
	for _, input := range []string{
		"{}",
		`{"schema":1,"stage":"pilot","profile":"team","as_of":"2026-12-29T00:00:00Z"}`,
		`{"schema":2,"stage":"production","profile":"team","as_of":"2026-12-29T00:00:00Z"}`,
		`{"schema":2,"stage":"pilot","profile":"lab","as_of":"2026-12-29T00:00:00Z"}`,
		`{"schema":2,"stage":"expansion","profile":"all","as_of":"2026-12-29T00:00:00Z"}`,
		`{"schema":2,"stage":"pilot","profile":"M","as_of":"2026-12-29T00:00:00Z"}`,
		`{"schema":2,"stage":"pilot","profile":"team","as_of":"2026-12-29T00:00:00Z","authorized":true}`,
		`{"schema":2,"stage":"pilot","profile":"team","as_of":"2026-12-29T00:00:00Z","token":"private"}`,
	} {
		_, err := NextGate(strings.NewReader(input))
		require.Error(t, err)
	}
	r, err := NextGate(bytes.NewBufferString(`{"schema":2,"stage":"engineering","profile":"team","as_of":"2026-12-29T00:00:00Z"}`))
	require.NoError(t, err)
	require.Equal(t, "unknown", r.Status)
	require.Equal(t, 313, r.Expected)
	require.Equal(t, 0, r.Matched)
	require.NotEmpty(t, r.Reasons)
	require.False(t, r.Authorized)
}
