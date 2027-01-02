package workmetrics

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNextMetricsGateCohortAndWindow(t *testing.T) {
	for _, tc := range []struct {
		name, profile, stage, status string
		change                       func(*gateBrief)
	}{
		{"synthetic required has no delivery", "required", "engineering", "unknown", func(d *gateBrief) { d.Engineering.Observations.Transitions[1].Delivered = false }},
		{"synthetic required has no version", "required", "engineering", "unknown", func(d *gateBrief) { d.Drill.Observations.Transitions[1].Version = 0 }},
		{"day packets disagree on interval", "team", "pilot", "unknown", func(d *gateBrief) { d.Baseline.Until = d.Baseline.Until.Add(-time.Second) }},
		{"product decisions are separate", "team", "expansion", "unknown", func(d *gateBrief) { d.Signoffs[1].Integrator = d.Signoffs[1].OnCall }},
		{"pilot cannot carry a trial", "team", "pilot", "stop", func(d *gateBrief) { d.Trial = gateExample("team", "expansion").Trial; d.Trial.Incidents = nextPtr(1) }},
		{"identity mismatch", "team", "engineering", "unknown", func(d *gateBrief) { d.Engineering.Binding.Profile = "all" }},
		{"receipt collision", "team", "pilot", "unknown", func(d *gateBrief) { d.Baseline.History.ApprovalSHA256 = d.Drill.SHA256 }},
		{"cross signature", "team", "pilot", "unknown", func(d *gateBrief) { d.Signoffs[1].SHA256 = d.Engineering.Loads[0].SHA256 }},
		{"shifted trial", "team", "expansion", "unknown", func(d *gateBrief) { d.Trial.From = d.Trial.From.Add(time.Minute) }},
		{"ordered proof absent", "team", "engineering", "unknown", func(d *gateBrief) { d.Cells[0].Before = 0 }},
		{"independent run absent", "team", "engineering", "unknown", func(d *gateBrief) { d.Drill.Runner = 0 }},
		{"unsafe second receipt", "team", "engineering", "stop", func(d *gateBrief) {
			o := d.Engineering.Observations
			duplicate := o.Transitions[0]
			duplicate.Granted = false
			o.Transitions = append(o.Transitions, duplicate)
		}},
		{"unbound failure", "team", "engineering", "fail", func(d *gateBrief) { d.Cells[0].Outcome = "fail"; d.Suites = nil }},
		{"duplicate login", "team", "engineering", "unknown", func(d *gateBrief) { d.Engineering.Loads[1].Entry = d.Engineering.Loads[0].Entry }},
		{"lab rejects failed audit", "lab", "engineering", "stop", func(d *gateBrief) { d.Drill.Incidents = nextPtr(1); d.Suites = nil }},
		{"no cycle", "parallel", "expansion", "unknown", func(d *gateBrief) { d.Trial.Cycle = false }},
		{"borrow manual", "parallel", "engineering", "unknown", func(d *gateBrief) { d.Engineering.Loads = []LoadSample{gateLoadSample("hosted", "normal", 0)} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := gateExample(tc.profile, tc.stage)
			tc.change(&d)
			r := assessGate(d)
			require.Equal(t, tc.status, r.Status, r.Reasons)
			require.False(t, r.Authorized)
		})
	}
}

func TestNextMetricsGateHasNoAuthority(t *testing.T) {
	d := gateExample("team", "engineering")
	r := testGate(t, d)
	require.True(t, r.Passed())
	out := string(nextJSON(t, r))
	for _, secret := range []string{d.Binding.DeploymentSHA256, d.Binding.InputsSHA256, d.Signoffs[0].SHA256, d.Drill.SHA256, d.Cells[0].SHA256, d.Cells[0].ID} {
		require.NotContains(t, out, secret)
	}
	require.Contains(t, out, `"authorized":false`)
}
