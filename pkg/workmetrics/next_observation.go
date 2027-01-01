package workmetrics

import (
	"reflect"
	"slices"
	"time"
)

type observationInput struct {
	Covered             bool               `json:"covered"`
	Incidents           []string           `json:"incidents"`
	ExpectedSources     []string           `json:"expected_sources"`
	ExpectedSets        int                `json:"expected_sets"`
	Comparisons         []sourceComparison `json:"comparisons"`
	ExpectedTransitions int                `json:"expected_transitions"`
	Transitions         []transition       `json:"transitions"`
	ExpectedCases       *int               `json:"expected_cases"`
	Cases               []pendingCase      `json:"cases"`
}

type actionKey struct {
	ID         uint64 `json:"id"`
	Generation uint64 `json:"generation"`
}

type actionSet struct {
	Actor     uint64      `json:"actor"`
	Epoch     uint64      `json:"epoch"`
	Watermark uint64      `json:"watermark"`
	Scope     uint64      `json:"scope"`
	Actions   []actionKey `json:"actions"`
}

type sourceComparison struct {
	Source   string    `json:"source"`
	Expected actionSet `json:"expected"`
	Actual   actionSet `json:"actual"`
}

type clockSample struct {
	At         time.Time `json:"at"`
	ErrorUS    *int64    `json:"error_us"`
	Comparable bool      `json:"comparable"`
}

type transition struct {
	ID         uint64       `json:"id"`
	Generation uint64       `json:"generation"`
	Kind       string       `json:"kind"`
	Item       uint64       `json:"item,omitempty"`
	Path       string       `json:"path"`
	Trusted    bool         `json:"trusted,omitempty"`
	Current    bool         `json:"current"`
	Granted    bool         `json:"granted"`
	Delivered  bool         `json:"delivered,omitempty"`
	Version    uint64       `json:"version,omitempty"`
	External   *clockSample `json:"external,omitempty"`
	Verified   *clockSample `json:"verified"`
	Miss       *clockSample `json:"previous_miss"`
	Read       *clockSample `json:"next_action_ready"`
	Hidden     bool         `json:"hidden"`
	Foreground *clockSample `json:"foreground,omitempty"`
}

type pendingCase struct {
	ID          uint64    `json:"id"`
	Generation  uint64    `json:"generation"`
	Kind        string    `json:"kind"`
	Started     time.Time `json:"started"`
	Route       string    `json:"route"`
	EntryAt     time.Time `json:"entry_at,omitzero"`
	HandledAt   time.Time `json:"handled_at,omitzero"`
	Independent bool      `json:"independent"`
	Proof       string    `json:"proof"`
	Occupied    bool      `json:"occupied"`
	ResolvedAt  time.Time `json:"resolved_at,omitzero"`
}

type Observations struct {
	verdict
	Source          string `json:"source"`
	Compared        int    `json:"compared"`
	Duplicates      int    `json:"duplicates"`
	Extra           int    `json:"extra"`
	Missing         int    `json:"missing"`
	Replays         int    `json:"replays"`
	Ready           Timing `json:"server_ready"`
	External        Timing `json:"external_event"`
	Polled          Timing `json:"polled"`
	Foreground      Timing `json:"foreground"`
	Feedback        Ratio  `json:"feedback"`
	Hidden          int    `json:"hidden"`
	Unresolved      Age    `json:"unresolved"`
	Gaps            Age    `json:"handover_gaps"`
	Resolution      Timing `json:"resolution"`
	LateEntries     int    `json:"late_entries"`
	LateHandling    int    `json:"late_handling"`
	Measured        Ratio  `json:"measured"`
	MaxClockErrorUS int64  `json:"max_clock_error_us"`
	verified        []transition
}

func observeEvidence(o observationInput, asOf time.Time, manual, external bool) Observations {
	var r Observations
	r.assess("pass", "")
	r.check(o.Covered && o.Incidents != nil, "unknown", "audit_missing")
	r.check(len(o.Incidents) == 0, "stop", "safety_incident")
	if manual || len(o.Comparisons) > 0 {
		r.compare(o)
	}
	if manual || len(o.Transitions) > 0 {
		r.clocks(o, asOf, external)
	}
	r.responsibilities(o, asOf)
	return r
}

func (r *Observations) compare(o observationInput) {
	sources := map[string]bool{}
	for _, name := range o.ExpectedSources {
		switch name {
		case "work", "flows", "sessions", "access", "rosters", "operations", "interactions", "checks", "plans", "sharing", "devices", "delegation", "handover", "files", "parts", "approvals", "annotations":
		default:
			r.assess("unknown", "unknown_source")
			continue
		}
		if _, exists := sources[name]; exists {
			r.assess("unknown", "duplicate_source")
		}
		sources[name] = false
	}
	seen := map[struct {
		Source                         string
		Actor, Epoch, Watermark, Scope uint64
	}]bool{}
	count := 0
	for _, s := range o.Comparisons {
		left, right := s.Expected, s.Actual
		key := struct {
			Source                         string
			Actor, Epoch, Watermark, Scope uint64
		}{s.Source, left.Actor, left.Epoch, left.Watermark, left.Scope}
		if _, known := sources[s.Source]; !known || seen[key] || left.Actor == 0 || left.Epoch == 0 || left.Scope == 0 || left.Watermark == 0 ||
			left.Actor != right.Actor || left.Epoch != right.Epoch || left.Watermark != right.Watermark || left.Scope != right.Scope ||
			left.Actions == nil || right.Actions == nil {
			r.assess("unknown", "incomparable_actions")
			continue
		}
		seen[key] = true
		sources[s.Source] = true
		expected := map[actionKey]bool{}
		for _, k := range left.Actions {
			if k.ID == 0 || k.Generation == 0 || expected[k] {
				r.assess("unknown", "invalid_reference_set")
			}
			expected[k] = true
		}
		actual := map[actionKey]bool{}
		for _, k := range right.Actions {
			if actual[k] {
				r.Duplicates++
				continue
			}
			actual[k] = true
			if !expected[k] {
				r.Extra++
			}
		}
		for k := range expected {
			if !actual[k] {
				r.Missing++
			}
		}
		r.Compared += len(expected)
		count++
	}
	for _, covered := range sources {
		r.check(covered, "unknown", "source_missing")
	}
	r.check(count == o.ExpectedSets && count > 0 && r.Compared > 0, "unknown", "comparison_coverage")
	r.check(r.Missing == 0 && r.Extra == 0 && r.Duplicates == 0, "stop", "action_mismatch")
}

func (r *Observations) clockOK(v *clockSample, asOf time.Time) bool {
	if v == nil || !v.Comparable || v.ErrorUS == nil || *v.ErrorUS < 0 || *v.ErrorUS > int64(30*24*time.Hour/time.Microsecond) ||
		!observedAt(v.At, asOf) {
		return false
	}
	r.MaxClockErrorUS = max(r.MaxClockErrorUS, *v.ErrorUS)
	return true
}

func observedAt(at, asOf time.Time) bool {
	return validInstant(at) && !at.After(asOf) && at.After(asOf.Add(-720*time.Hour)) && at.Nanosecond()%1000 == 0
}

func upperMS(start, end *clockSample) float64 {
	return float64(end.At.Sub(start.At).Microseconds()+*start.ErrorUS+*end.ErrorUS) / 1000
}

func (r *Observations) clocks(o observationInput, asOf time.Time, external bool) {
	seen := map[actionKey]transition{}
	var ready, events, polls, visible []float64
	var unknownEvent, unknownPoll, unknownForeground int
	for _, v := range o.Transitions {
		r.check(v.Granted, "stop", "unauthorized_read")
		key := actionKey{v.ID, v.Generation}
		if previous, exists := seen[key]; exists {
			if !reflect.DeepEqual(previous, v) {
				r.assess("unknown", "transition_conflict")
			} else {
				r.Replays++
			}
			continue
		}
		seen[key] = v
		if !v.Current || v.ID == 0 || v.Generation == 0 || !r.clockOK(v.Verified, asOf) || !r.clockOK(v.Miss, asOf) || !r.clockOK(v.Read, asOf) ||
			v.Read.At.Before(v.Miss.At) || v.Read.At.Before(v.Verified.At) || v.Kind != "manual" && v.Kind != "tracking" && v.Kind != "required" {
			r.assess("unknown", "read_probe")
			continue
		}
		if v.Kind == "manual" {
			if v.Path != "internal" || v.External != nil {
				r.assess("unknown", "invalid_internal_path")
				continue
			}
		} else {
			if v.Item == 0 || !v.Trusted || !r.clockOK(v.External, asOf) || v.Verified.At.Before(v.External.At) ||
				v.Path != "event" && v.Path != "poll" {
				if v.Path == "poll" {
					unknownPoll++
				} else {
					unknownEvent++
				}
				r.assess("unknown", "external_clock")
				continue
			}
			delay := upperMS(v.External, v.Verified)
			if v.Path == "event" {
				events = append(events, delay)
			} else {
				polls = append(polls, delay)
			}
		}
		ready = append(ready, upperMS(v.Verified, v.Read))
		r.verified = append(r.verified, v)
		if v.Hidden {
			r.Hidden++
			r.check(v.Foreground == nil, "unknown", "hidden_feedback")
		} else if v.Foreground != nil {
			if !r.clockOK(v.Foreground, asOf) || v.Foreground.At.Before(v.Verified.At) {
				unknownForeground++
				r.assess("unknown", "foreground_clock")
			} else {
				visible = append(visible, upperMS(v.Verified, v.Foreground))
			}
		}
	}
	r.Ready = timing(ready, max(o.ExpectedTransitions, len(seen))-len(ready))
	r.External = timing(events, unknownEvent)
	r.Polled = timing(polls, unknownPoll)
	r.Foreground = timing(visible, unknownForeground)
	r.Feedback = ratio(len(visible), len(ready)-r.Hidden)
	r.Measured = ratio(len(ready), o.ExpectedTransitions)
	r.check(o.ExpectedTransitions > 0 && len(seen) == o.ExpectedTransitions && r.Ready.Unknown == 0, "unknown", "missing_transition")
	if r.Ready.P95MS != nil {
		r.check(*r.Ready.P95MS <= 10000, "fail", "ready_p95")
	}
	if external {
		r.check(r.External.N > 0, "unknown", "missing_external_event")
	}
	if r.External.P95MS != nil {
		r.check(*r.External.P95MS <= 90000, "fail", "external_p95")
	}
}

func (r *Observations) responsibilities(o observationInput, asOf time.Time) {
	seen := map[actionKey]pendingCase{}
	var resolved []float64
	for _, c := range o.Cases {
		key := actionKey{c.ID, c.Generation}
		if prior, ok := seen[key]; ok {
			if prior != c {
				r.assess("unknown", "case_conflict")
			} else {
				r.Replays++
			}
			continue
		}
		seen[key] = c
		if c.ID == 0 || c.Generation == 0 || c.Kind != "unknown" && c.Kind != "handover_gap" || !observedAt(c.Started, asOf) {
			r.assess("unknown", "invalid_case")
			continue
		}
		r.check(slices.Contains([]string{"owner", "vacant", "frozen", "specialist"}, c.Route), "stop", "lost_responsibility")
		valid := true
		for _, moment := range []time.Time{c.EntryAt, c.HandledAt, c.ResolvedAt} {
			if !moment.IsZero() && (!observedAt(moment, asOf) || moment.Before(c.Started)) {
				valid = false
			}
		}
		if !valid {
			r.assess("unknown", "invalid_case_clock")
			continue
		}
		age := asOf.Sub(c.Started)
		if c.EntryAt.IsZero() && age >= 30*time.Minute || c.EntryAt.Sub(c.Started) > 30*time.Minute {
			r.LateEntries++
		}
		if (c.HandledAt.IsZero() || !c.Independent) && age >= 24*time.Hour || c.HandledAt.Sub(c.Started) > 24*time.Hour {
			r.LateHandling++
		}
		verified := c.Proof == "terminal" || c.Proof == "sealed_absent" || c.Kind == "handover_gap" && c.Proof == "reassigned"
		if !verified {
			r.check(c.ResolvedAt.IsZero() && (c.Kind != "unknown" || c.Occupied), "stop", "unproven_stop")
			r.check(c.Proof == "pending" || c.Proof == "stop_requested", "unknown", "unknown_proof")
			if c.Kind == "unknown" {
				r.Unresolved.observe(age.Seconds())
			} else {
				r.Gaps.observe(age.Seconds())
			}
		} else if c.ResolvedAt.IsZero() || !c.Independent || c.HandledAt.IsZero() || c.EntryAt.IsZero() {
			r.assess("unknown", "unwitnessed_resolution")
		} else {
			resolved = append(resolved, float64(c.ResolvedAt.Sub(c.Started).Microseconds())/1000)
		}
	}
	r.Resolution = timing(resolved, 0)
	r.check(o.ExpectedCases != nil && *o.ExpectedCases == len(seen) && o.Cases != nil, "unknown", "case_coverage")
	r.check(r.LateEntries == 0 && r.LateHandling == 0, "fail", "responsibility_deadline")
}
