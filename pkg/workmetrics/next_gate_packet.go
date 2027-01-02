package workmetrics

import (
	"slices"
	"time"
)

type gatePacket struct {
	Source       string            `json:"source"`
	Binding      gateBinding       `json:"binding"`
	SHA256       string            `json:"sha256"`
	Runner       uint64            `json:"runner"`
	Reviewer     uint64            `json:"reviewer"`
	Verified     bool              `json:"verified"`
	Complete     bool              `json:"complete"`
	Incidents    *int              `json:"incidents"`
	From         time.Time         `json:"from"`
	Until        time.Time         `json:"until"`
	Observations *observationInput `json:"observations,omitempty"`
	Loads        []LoadSample      `json:"loads,omitempty"`
	Groups       []executionGroup  `json:"groups,omitempty"`
	Cycle        bool              `json:"cycle,omitempty"`
	History      *historyInput     `json:"history,omitempty"`
	Trial        *trialInput       `json:"trial,omitempty"`
}

type GateEvidence struct {
	verdict
	LoadGroups   int              `json:"load_groups"`
	Observations *Observations    `json:"observations,omitempty"`
	Execution    *ExecutionReport `json:"execution,omitempty"`
	History      *HistoryReport   `json:"history,omitempty"`
	Trial        *TrialReport     `json:"trial,omitempty"`
}

func (v *GateEvidence) loads(rows []LoadSample, source string, manual bool, receipts gateReceipts) {
	type workload struct {
		entry, variant string
		fault          int
	}
	expected := map[workload]bool{}
	if manual {
		for _, entry := range []string{"hosted", "self"} {
			switch source {
			case "engineering":
				expected[workload{entry, "normal", 0}] = true
			case "drill":
				expected[workload{entry, "authority", 0}] = true
				for fault := 1; fault <= 5; fault++ {
					expected[workload{entry, "degraded", fault}] = true
				}
			}
		}
	}
	for _, s := range rows {
		k := workload{s.Entry, s.Variant, s.FaultSource}
		distinct := receipts.take(s.SHA256)
		result := assessLoad(s)
		v.assess(result.Status, "load_result")
		if !distinct || s.Source != source || !expected[k] {
			v.assess("unknown", "load_origin")
			continue
		}
		delete(expected, k)
		v.LoadGroups++
	}
	v.check(len(expected) == 0, "unknown", "load_coverage")
}

func (v *GateEvidence) observe(p *gatePacket, profile, source string) {
	o := p.Observations
	manual := profile != "parallel"
	external := profile == "tracking" || profile == "required" || profile == "lab" || profile == "all"
	observed := observeEvidence(*o, p.Until, manual, external)
	observed.Source = source
	v.Observations = &observed
	v.assess(observed.Status, "observations")
	if manual {
		for _, s := range []string{"work", "flows", "sessions", "access", "rosters"} {
			v.check(slices.Contains(o.ExpectedSources, s), "unknown", "active_source")
		}
	} else {
		v.check(len(o.Transitions) == 0 && o.ExpectedTransitions == 0 && len(o.Comparisons) == 0 && o.ExpectedSets == 0 && len(o.ExpectedSources) == 0, "unknown", "unrelated_evidence")
	}
	tracking, required := false, false
	for _, t := range o.Transitions {
		for _, s := range []*clockSample{t.Verified, t.Read, t.External, t.Miss, t.Foreground} {
			if s != nil {
				v.check(!s.At.Before(p.From) && !s.At.After(p.Until), "unknown", "observation_window")
			}
		}
	}
	for _, t := range observed.verified {
		if t.Kind == "tracking" {
			tracking = true
		}
		if t.Kind == "required" && t.Delivered && t.Version != 0 {
			required = true
		}
	}
	if source == "engineering" || source == "drill" {
		v.check(!external || tracking, "unknown", "tracking_missing")
		v.check(profile != "required" && profile != "all" || required, "unknown", "execution_missing")
	}
}

func (v *GateEvidence) history(p *gatePacket, source string, d gateBrief, receipts gateReceipts) {
	h := p.History
	v.check(receipts.take(h.ApprovalSHA256), "unknown", "approval_evidence")
	for _, day := range h.Days {
		v.check(receipts.take(day.SHA256), "unknown", "day_evidence")
	}
	v.check(h.From.Equal(p.From) && h.Until.Equal(p.Until) && h.RulesSHA256 == d.Binding.RulesSHA256, "unknown", "history_binding")
	result := measureHistory(*h, d.AsOf, source, d.Profile)
	v.History = &result
	v.assess(result.Status, "history")
}

func (r *GateReport) packet(d gateBrief, p *gatePacket, source string, want bool, receipts gateReceipts) *GateEvidence {
	if p == nil {
		r.check(!want, "unknown", "missing_"+source)
		return nil
	}
	v := &GateEvidence{}
	v.assess("pass", "")
	v.check(want && p.Binding == d.Binding && p.Source == source, "unknown", "packet_binding")
	v.check(receipts.take(p.SHA256) && independent(p.Runner, p.Reviewer) && p.Verified && p.Complete && measuredCount(p.Incidents), "unknown", "packet_evidence")
	v.check(p.Incidents == nil || *p.Incidents <= 0, "stop", "safety_incident")
	v.check(validInstant(p.From) && validInstant(p.Until) && p.From.Before(p.Until) && !p.Until.After(d.AsOf), "unknown", "packet_window")
	manual := d.Profile != "parallel"
	parallel := !manual || d.Profile == "all"
	trial := source == "trial"
	daily := source == "baseline" || trial && manual && p.History != nil
	executions := parallel && (source == "engineering" || trial)
	v.check((p.History != nil) == daily && (p.Observations != nil) != daily && (p.Trial != nil) == (manual && trial && !daily) &&
		(len(p.Groups) > 0) == executions && p.Cycle == (trial && !manual), "unknown", "evidence_kind")
	v.loads(p.Loads, source, manual, receipts)
	if p.Observations != nil {
		v.observe(p, d.Profile, source)
	}
	if p.History != nil {
		v.history(p, source, d, receipts)
	}
	if len(p.Groups) > 0 {
		result := parallelEvidence(p.Groups)
		result.Source = source
		v.Execution = &result
		v.assess(result.Status, "execution")
	}
	if t := p.Trial; t != nil {
		v.check(t.From.Equal(p.From) && t.Until.Equal(p.Until), "unknown", "trial_window")
		var obs Observations
		if v.Observations != nil {
			obs = *v.Observations
		}
		result := measureTrial(*t, d.AsOf, d.Profile, obs)
		result.Observations = nil
		v.Trial = &result
		v.assess(result.Status, "trial")
	}
	r.assess(v.Status, source)
	return v
}
