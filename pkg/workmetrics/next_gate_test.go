package workmetrics

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func gateLoadSample(entry, variant string, fault int) LoadSample {
	s := LoadSample{Entry: entry, Page: "first", Variant: variant, FaultSource: fault, Sent: 1000, Total: 1000, Concurrency: 100, Actions: 200, Sources: 5, StableMS: 900000,
		RowStatus: "pass", Source: "drill", MaxMS: nextPtr(2000.0), SHA256: nextHash(fmt.Sprint(entry, variant, fault))}
	switch variant {
	case "normal":
		s.Source = "engineering"
		s.Complete = 995
		s.Errors = 1
		s.Partial = 4
		s.CompleteP95MS = nextPtr(800.0)
	case "authority":
		s.Reject = 1000
	case "degraded":
		s.Partial = 1000
		s.Usable = 990
	}
	return s
}

func gateObservations(profile string, at time.Time) *observationInput {
	o := nextObservations(at)
	if profile == "parallel" {
		o.Transitions = []transition{}
		o.ExpectedTransitions = 0
		o.ExpectedSets = 0
		o.ExpectedSources = []string{}
		o.Comparisons = []sourceComparison{}
		return &o
	}
	for _, name := range []string{"flows", "sessions", "access", "rosters"} {
		c := o.Comparisons[0]
		c.Source = name
		o.ExpectedSources = append(o.ExpectedSources, name)
		o.Comparisons = append(o.Comparisons, c)
		o.ExpectedSets++
	}
	if profile == "tracking" || profile == "lab" || profile == "required" || profile == "all" {
		t := &o.Transitions[0]
		t.Kind = "tracking"
		t.Path = "event"
		t.Item = 1
		t.Trusted = true
		t.External = observedTime(t.Verified.At.Add(-time.Second), 1000)
		if profile == "required" || profile == "all" {
			r := *t
			r.ID = 2
			r.Kind = "required"
			r.Delivered = true
			r.Version = 1
			o.Transitions = append(o.Transitions, r)
			o.ExpectedTransitions++
		}
	}
	return &o
}

func gateExample(profile, stage string) gateBrief {
	at := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
	binding := gateBinding{Profile: profile, DeploymentSHA256: nextHash("deployment"), Epoch: 2, BuildSHA256: nextHash("build"), InputsSHA256: nextHash("inputs"), RulesSHA256: strings.Repeat("a", 64)}
	d := gateBrief{Schema: 2, Stage: stage, Profile: profile, AsOf: at, Binding: binding, Catalog: nextCatalogSHA256}
	sample := func(source string, from, until time.Time) *gatePacket {
		return &gatePacket{Source: source, Binding: binding, SHA256: nextHash(source), Runner: 11, Reviewer: 12, Verified: true, Complete: true, Incidents: nextPtr(0), From: from, Until: until}
	}
	sig := func(stage string, when time.Time) gateSignoff {
		return gateSignoff{Stage: stage, Binding: binding, At: when, Product: 1, OnCall: 2, Integrator: 3, StopOwner: 2, Approved: true, SHA256: nextHash("signature" + stage)}
	}
	ed := at.AddDate(0, 0, -10)
	for _, id := range targetCells(profile) {
		d.Cells = append(d.Cells, gateCell{ID: id, Binding: binding, SHA256: nextHash("cell" + id), Scope: "product", Outcome: "pass",
			Failures: nextPtr(0), Skipped: nextPtr(0), Assertions: 2, Runner: 1, Reviewer: 2, Allowed: true, Denied: true, Cleanup: true, Verified: true,
			Race: nextPtr(true), Before: 1, After: 1, Rounds: 100})
	}
	for _, name := range []string{"backend", "hosted_http", "self_http", "hosted_browser", "self_browser", "migration", "restore", "consumers", "compat", "workspace", "isolated", "native", "supplemental", "platform"} {
		d.Suites = append(d.Suites, gateSuite{Name: name, Passed: 1, Failures: nextPtr(0), Skipped: nextPtr(0), SHA256: nextHash("suite" + name)})
	}
	d.Engineering = sample("engineering", ed.Add(-2*time.Hour), ed)
	d.Drill = sample("drill", ed.Add(-time.Hour), ed)
	d.Engineering.Observations = gateObservations(profile, ed)
	d.Drill.Observations = gateObservations(profile, ed)
	if profile != "parallel" {
		for _, entry := range []string{"hosted", "self"} {
			d.Engineering.Loads = append(d.Engineering.Loads, gateLoadSample(entry, "normal", 0))
			d.Drill.Loads = append(d.Drill.Loads, gateLoadSample(entry, "authority", 0))
			for i := 1; i <= 5; i++ {
				d.Drill.Loads = append(d.Drill.Loads, gateLoadSample(entry, "degraded", i))
			}
		}
	}
	if profile == "parallel" || profile == "all" {
		d.Engineering.Groups = nextParallelSamples()
	}
	d.Signoffs = []gateSignoff{sig("engineering", ed)}
	if stage == "engineering" {
		return d
	}
	base := historySample("baseline", at.AddDate(0, 0, -2), 7)
	if profile == "parallel" {
		for i := range base.Days {
			base.Days[i].Baseline = nil
			base.Days[i].Groups = nextPtr(1)
		}
	}
	d.Baseline = sample("baseline", base.From, base.Until)
	d.Baseline.History = &base
	d.Signoffs = append(d.Signoffs, sig("pilot", base.Until))
	if stage == "pilot" {
		return d
	}
	d.Trial = sample("trial", base.Until, at)
	d.Trial.Observations = gateObservations(profile, at)
	if profile == "parallel" {
		d.Trial.Groups = nextParallelSamples()
		d.Trial.Cycle = true
	} else {
		trial := trialSample(at)
		d.Trial.Trial = &trial
	}
	d.Signoffs = append(d.Signoffs, sig("expansion", at))
	return d
}

func testGate(t *testing.T, d gateBrief) GateReport {
	t.Helper()
	r, err := NextGate(bytes.NewReader(nextJSON(t, d)))
	require.NoError(t, err)
	require.False(t, r.Authorized)
	require.Equal(t, d.Profile, r.Profile)
	require.Equal(t, d.Stage, r.Stage)
	b := string(nextJSON(t, r))
	require.NotContains(t, b, d.Binding.BuildSHA256)
	require.NotContains(t, b, "runner")
	require.NotContains(t, b, "reviewer")
	return r
}

func TestNextMetricsGateSeparateStages(t *testing.T) {
	for _, p := range []string{"team", "tracking", "lab", "required", "snapshot", "session", "files", "comments", "device", "parallel", "all"} {
		t.Run(p, func(t *testing.T) {
			d := gateExample(p, "engineering")
			r := testGate(t, d)
			require.Equal(t, "pass", r.Status, r.Reasons)
			require.Len(t, d.Cells, r.Expected)
			require.Equal(t, r.Expected, r.Matched)
			require.Equal(t, "pass", r.Engineering.Status)
			require.Equal(t, "pass", r.Drill.Status)
			require.Nil(t, r.Baseline)
			require.Nil(t, r.Trial)
		})
	}
	for _, profile := range []string{"team", "parallel"} {
		for _, stage := range []string{"pilot", "expansion"} {
			d := gateExample(profile, stage)
			r := testGate(t, d)
			require.Equal(t, "pass", r.Status, r.Reasons)
			require.Equal(t, "pass", r.Baseline.Status)
			if stage == "expansion" {
				require.Equal(t, "pass", r.Trial.Status)
			}
		}
	}
	for _, p := range []string{"lab", "all"} {
		_, err := NextGate(bytes.NewReader(nextJSON(t, gateExample(p, "pilot"))))
		require.Error(t, err)
	}
}

func TestNextMetricsGateNoSubstitution(t *testing.T) {
	for _, tc := range []struct {
		name   string
		edit   func(*gateBrief)
		status string
	}{
		{"wrong build", func(d *gateBrief) { d.Cells[0].Binding.BuildSHA256 = nextHash("old") }, "unknown"},
		{"wrong epoch", func(d *gateBrief) { d.Drill.Binding.Epoch++ }, "unknown"},
		{"wrong deployment", func(d *gateBrief) { d.Engineering.Binding.DeploymentSHA256 = nextHash("test") }, "unknown"},
		{"inputs", func(d *gateBrief) { d.Binding.InputsSHA256 = strings.Repeat("0", 64) }, "unknown"},
		{"stale catalog", func(d *gateBrief) { d.Catalog = nextHash("old") }, "unknown"},
		{"duplicate cell", func(d *gateBrief) { d.Cells[0].ID = d.Cells[1].ID }, "unknown"},
		{"wrong branch", func(d *gateBrief) { d.Cells[0].ID = "G2/V18/lab" }, "unknown"},
		{"same artifact", func(d *gateBrief) { d.Cells[0].SHA256 = d.Cells[1].SHA256 }, "unknown"},
		{"unchecked size", func(d *gateBrief) { d.Cells[0].Verified = false }, "unknown"},
		{"not product", func(d *gateBrief) { d.Cells[0].Scope = "model" }, "unknown"},
		{"self approval", func(d *gateBrief) { d.Cells[0].Reviewer = d.Cells[0].Runner }, "unknown"},
		{"failure", func(d *gateBrief) { d.Cells[0].Failures = nextPtr(1) }, "fail"},
		{"skipped", func(d *gateBrief) { d.Cells[0].Skipped = nextPtr(1) }, "unknown"},
		{"denied missing", func(d *gateBrief) { d.Cells[0].Denied = false }, "unknown"},
		{"cleanup missing", func(d *gateBrief) { d.Cells[0].Cleanup = false }, "unknown"},
		{"zero missing", func(d *gateBrief) { d.Cells[0].Failures = nil }, "unknown"},
		{"too few assertions", func(d *gateBrief) { d.Cells[0].Assertions = 1 }, "unknown"},
		{"one order", func(d *gateBrief) { d.Cells[0].After = 0 }, "unknown"},
		{"free rounds", func(d *gateBrief) { d.Cells[0].Rounds = 99 }, "unknown"},
		{"no race coverage", func(d *gateBrief) {
			for i := range d.Cells {
				d.Cells[i].Race = nextPtr(false)
			}
		}, "unknown"},
		{"missing workspace", func(d *gateBrief) { d.Suites = d.Suites[1:] }, "unknown"},
		{"suite skipped", func(d *gateBrief) { d.Suites[0].Skipped = nextPtr(1) }, "unknown"},
		{"suite failed", func(d *gateBrief) { d.Suites[0].Failures = nextPtr(1) }, "fail"},
		{"no drill", func(d *gateBrief) { d.Drill = nil }, "unknown"},
		{"incomplete engineering", func(d *gateBrief) { d.Engineering.Complete = false }, "unknown"},
		{"borrow source", func(d *gateBrief) { d.Drill.Source = "engineering" }, "unknown"},
		{"borrow receipt", func(d *gateBrief) { d.Drill.SHA256 = d.Engineering.SHA256 }, "unknown"},
		{"borrow load", func(d *gateBrief) { d.Drill.Loads[1].SHA256 = d.Drill.Loads[2].SHA256 }, "unknown"},
		{"missing entry", func(d *gateBrief) { d.Engineering.Loads = d.Engineering.Loads[1:] }, "unknown"},
		{"missing slow domain", func(d *gateBrief) { d.Drill.Loads = d.Drill.Loads[:11] }, "unknown"},
		{"one slow domain twice", func(d *gateBrief) { d.Drill.Loads[1].FaultSource = 2 }, "unknown"},
		{"over limit", func(d *gateBrief) { d.Engineering.Loads[0].CompleteP95MS = nextPtr(801.0) }, "fail"},
		{"authority accepts", func(d *gateBrief) { d.Drill.Loads[0].Reject--; d.Drill.Loads[0].Complete++ }, "stop"},
		{"incident even while missing", func(d *gateBrief) { d.Engineering = nil; d.Cells = nil; d.Drill.Incidents = nextPtr(1) }, "stop"},
		{"missing active domain", func(d *gateBrief) {
			o := d.Engineering.Observations
			o.ExpectedSources = o.ExpectedSources[1:]
			o.Comparisons = o.Comparisons[1:]
			o.ExpectedSets--
		}, "unknown"},
		{"old observations", func(d *gateBrief) { d.Engineering.Observations = gateObservations("team", d.Engineering.From) }, "unknown"},
		{"no receipt", func(d *gateBrief) { d.Signoffs = nil }, "unknown"},
		{"same signers", func(d *gateBrief) { d.Signoffs[0].Product = 2 }, "unknown"},
		{"unsigned", func(d *gateBrief) { d.Signoffs[0].Approved = false }, "unknown"},
		{"backdated", func(d *gateBrief) { d.Signoffs[0].At = d.Drill.From }, "unknown"},
		{"unsafe claim", func(d *gateBrief) { d.Signoffs[0].StopOwner = 0 }, "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := gateExample("team", "engineering")
			tc.edit(&d)
			r := assessGate(d)
			require.Equal(t, tc.status, r.Status, r.Reasons)
			require.NotEmpty(t, r.Reasons)
			require.False(t, r.Authorized)
		})
	}
}
