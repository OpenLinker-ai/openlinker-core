package workmetrics

import (
	"cmp"
	"io"
	"math"
	"slices"
	"time"
)

type durationBin struct {
	LowerUS int64 `json:"lower_us"`
	UpperUS int64 `json:"upper_us"`
	Count   int   `json:"count"`
}

type IntervalTiming struct {
	N             int    `json:"n"`
	MedianLowerUS *int64 `json:"median_lower_us"`
	MedianUpperUS *int64 `json:"median_upper_us"`
	P95LowerUS    *int64 `json:"p95_lower_us"`
	P95UpperUS    *int64 `json:"p95_upper_us"`
}

func mergedDuration(bins []durationBin) (IntervalTiming, bool) {
	var t IntervalTiming
	for _, b := range bins {
		if b.LowerUS < 0 || b.UpperUS < b.LowerUS || b.UpperUS > math.MaxInt64/1000 || b.Count < 1 || b.Count > math.MaxInt/100-t.N {
			return IntervalTiming{}, false
		}
		t.N += b.Count
	}
	ordered := slices.Clone(bins)
	at := func(rank int, value func(durationBin) int64) *int64 {
		slices.SortFunc(ordered, func(a, b durationBin) int { return cmp.Compare(value(a), value(b)) })
		for _, b := range ordered {
			rank -= b.Count
			if rank <= 0 {
				v := value(b)
				return &v
			}
		}
		return nil
	}
	lo := func(b durationBin) int64 { return b.LowerUS }
	hi := func(b durationBin) int64 { return b.UpperUS }
	median, p95 := (t.N+1)/2, (t.N*95+99)/100
	t.MedianLowerUS, t.MedianUpperUS = at(median, lo), at(median, hi)
	t.P95LowerUS, t.P95UpperUS = at(p95, lo), at(p95, hi)
	return t, true
}

func (v *verdict) boundedP95(t IntervalTiming, limit int64, name string) {
	if t.P95LowerUS == nil || t.P95UpperUS == nil {
		v.assess("unknown", name)
	} else if *t.P95LowerUS > limit {
		v.assess("fail", name)
	} else if *t.P95UpperUS > limit {
		v.assess("unknown", name)
	}
}

type historyDocument struct {
	Schema  int          `json:"schema"`
	Source  string       `json:"source"`
	Profile string       `json:"profile"`
	AsOf    time.Time    `json:"as_of"`
	History historyInput `json:"history"`
}

type historyInput struct {
	From           time.Time    `json:"from"`
	Until          time.Time    `json:"until"`
	ApprovedAt     time.Time    `json:"approved_at"`
	ApprovalSHA256 string       `json:"approval_sha256"`
	RulesSHA256    string       `json:"rules_sha256"`
	Class          uint64       `json:"class"`
	Cycle          bool         `json:"cycle"`
	Tracking       bool         `json:"tracking,omitempty"`
	Days           []historyDay `json:"days"`
}

type historyDay struct {
	Date        string       `json:"date"`
	RulesSHA256 string       `json:"rules_sha256"`
	SHA256      string       `json:"sha256"`
	Complete    bool         `json:"complete"`
	Independent bool         `json:"independent"`
	Missing     *int         `json:"missing"`
	Incidents   *int         `json:"incidents"`
	Late        *int         `json:"late"`
	Measured    *int         `json:"measured"`
	Expected    *int         `json:"expected"`
	Baseline    *dailyCohort `json:"baseline,omitempty"`
	Pilot       *dailyCohort `json:"pilot,omitempty"`
	Control     *dailyCohort `json:"control,omitempty"`
	Probes      *dailyProbes `json:"probes,omitempty"`
	Groups      *int         `json:"groups,omitempty"`
}

type dailyCohort struct {
	Covered       bool          `json:"covered"`
	Items         int           `json:"items"`
	Actions       int           `json:"actions"`
	CrossGroup    int           `json:"cross_group"`
	CrossDay      int           `json:"cross_day"`
	Unfinished    *int          `json:"unfinished"`
	OldestSeconds *int          `json:"oldest_seconds,omitempty"`
	Tracking      int           `json:"tracking"`
	Required      int           `json:"required"`
	Handling      []durationBin `json:"handling"`
}

type dailyProbes struct {
	Expected   int           `json:"expected"`
	Ready      []durationBin `json:"ready"`
	Event      []durationBin `json:"event"`
	Poll       []durationBin `json:"poll"`
	Foreground []durationBin `json:"foreground"`
	Hidden     int           `json:"hidden"`
}

type HistoryReport struct {
	verdict
	Source     string         `json:"source"`
	Days       int            `json:"days"`
	Coverage   Ratio          `json:"coverage"`
	Groups     int            `json:"groups"`
	Baseline   DailyGroup     `json:"baseline"`
	Pilot      DailyGroup     `json:"pilot"`
	Control    DailyGroup     `json:"control"`
	Ready      IntervalTiming `json:"server_ready"`
	Event      IntervalTiming `json:"external_event"`
	Poll       IntervalTiming `json:"polled"`
	Foreground IntervalTiming `json:"foreground"`
	Feedback   Ratio          `json:"feedback"`
	Hidden     int            `json:"hidden"`
	Reference  string         `json:"median_improvement_20_percent"`
}

type DailyGroup struct {
	Items      int            `json:"items"`
	Actions    int            `json:"actions"`
	Tracking   int            `json:"tracking"`
	Required   int            `json:"required"`
	CrossGroup int            `json:"cross_group"`
	CrossDay   int            `json:"cross_day"`
	Pending    Age            `json:"pending"`
	Handling   IntervalTiming `json:"handling"`
	bins       []durationBin
}

func digestOK(s string) bool {
	if len(s) != 64 {
		return false
	}
	nonzero := false
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
		if c != '0' {
			nonzero = true
		}
	}
	return nonzero
}

func measuredCount(n *int) bool { return n != nil && *n >= 0 && *n <= 1_000_000_000 }

func (g *DailyGroup) append(d *dailyCohort) bool {
	if d == nil || !d.Covered || !measuredCount(&d.Items) || !measuredCount(&d.Actions) || !measuredCount(d.Unfinished) ||
		!measuredCount(&d.Tracking) || !measuredCount(&d.Required) || d.CrossDay < 0 || d.CrossDay > d.Actions || d.CrossGroup < 0 || d.CrossGroup > d.Actions ||
		d.Handling == nil || *d.Unfinished > 0 && !measuredCount(d.OldestSeconds) || *d.Unfinished == 0 && d.OldestSeconds != nil {
		return false
	}
	t, ok := mergedDuration(d.Handling)
	if !ok || t.N != d.Actions {
		return false
	}
	g.Items += d.Items
	g.Actions += d.Actions
	g.CrossDay += d.CrossDay
	g.CrossGroup += d.CrossGroup
	g.Tracking += d.Tracking
	g.Required += d.Required
	g.Pending = Age{Count: *d.Unfinished}
	if d.OldestSeconds != nil {
		age := float64(*d.OldestSeconds)
		g.Pending.OldestSeconds = &age
	}
	g.bins = append(g.bins, d.Handling...)
	return true
}

func (p *dailyProbes) append(d *dailyProbes) bool {
	if d == nil || d.Ready == nil || d.Event == nil || d.Poll == nil || d.Foreground == nil || !measuredCount(&d.Expected) || d.Hidden < 0 || d.Hidden > d.Expected {
		return false
	}
	ready, ok := mergedDuration(d.Ready)
	event, ev := mergedDuration(d.Event)
	poll, po := mergedDuration(d.Poll)
	feedback, fg := mergedDuration(d.Foreground)
	if !ok || !ev || !po || !fg || ready.N != d.Expected || event.N+poll.N > ready.N || feedback.N > ready.N-d.Hidden {
		return false
	}
	p.Ready = append(p.Ready, d.Ready...)
	p.Event = append(p.Event, d.Event...)
	p.Poll = append(p.Poll, d.Poll...)
	p.Foreground = append(p.Foreground, d.Foreground...)
	p.Hidden += d.Hidden
	return true
}

func measureHistory(h historyInput, asOf time.Time, source, profile string) HistoryReport {
	r := HistoryReport{Source: source, Days: len(h.Days), Reference: "unknown"}
	r.assess("pass", "")
	r.check(validInstant(h.From) && validInstant(h.Until) && h.From.Equal(h.From.Truncate(24*time.Hour)) &&
		h.From.Before(h.Until) && !h.Until.After(asOf) && h.From.AddDate(0, 0, r.Days).Equal(h.Until), "unknown", "day_coverage")
	r.check(validInstant(h.ApprovedAt) && !h.ApprovedAt.After(h.From) && digestOK(h.ApprovalSHA256) && digestOK(h.RulesSHA256), "unknown", "aggregate_approval")
	r.check(profile == "parallel" || h.Class != 0, "unknown", "item_class")
	seen := map[string]bool{h.ApprovalSHA256: true}
	var measured, expected int
	var probes dailyProbes
	for index, d := range h.Days {
		r.check(d.Date == h.From.AddDate(0, 0, index).Format(time.DateOnly) && digestOK(d.SHA256) && !seen[d.SHA256] && d.RulesSHA256 == h.RulesSHA256 && d.Complete && d.Independent, "unknown", "day_witness")
		seen[d.SHA256] = true
		r.check(measuredCount(d.Missing) && *d.Missing == 0 && measuredCount(d.Incidents) && measuredCount(d.Late), "unknown", "day_audit")
		r.check(d.Incidents == nil || *d.Incidents <= 0, "stop", "safety_incident")
		r.check(d.Late == nil || *d.Late <= 0, "fail", "responsibility_deadline")
		if measuredCount(d.Measured) && measuredCount(d.Expected) {
			measured += *d.Measured
			expected += *d.Expected
			r.check(*d.Measured == *d.Expected, "unknown", "day_denominator")
		} else {
			r.assess("unknown", "day_denominator")
		}
		if profile == "parallel" {
			if !measuredCount(d.Groups) || d.Baseline != nil || d.Pilot != nil || d.Control != nil || d.Probes != nil {
				r.assess("unknown", "group_coverage")
			} else {
				r.Groups += *d.Groups
			}
			continue
		}
		r.check(d.Groups == nil, "unknown", "misplaced_groups")
		if source == "baseline" {
			r.check(d.Pilot == nil && d.Control == nil && d.Probes == nil && r.Baseline.append(d.Baseline), "unknown", "baseline_day")
		} else {
			r.check(d.Baseline == nil && r.Pilot.append(d.Pilot) && r.Control.append(d.Control), "unknown", "trial_day")
			r.check(probes.append(d.Probes), "unknown", "probe_day")
		}
	}
	r.Coverage = ratio(measured, expected)
	r.check(expected > 0, "unknown", "missing_denominator")
	for _, g := range []*DailyGroup{&r.Baseline, &r.Pilot, &r.Control} {
		var ok bool
		g.Handling, ok = mergedDuration(g.bins)
		g.bins = nil
		r.check(ok, "unknown", "invalid_distribution")
	}
	if source == "baseline" {
		r.check(r.Days >= 7, "unknown", "seven_days")
		if profile == "parallel" {
			r.check(r.Groups > 0, "unknown", "baseline_groups")
		} else {
			r.check(r.Baseline.Items > 0 && r.Baseline.Actions > 0, "unknown", "baseline_sample")
		}
		return r
	}
	r.check(h.Cycle && r.Pilot.Items >= 30 && r.Control.Items >= 30 && r.Pilot.Actions >= 100 && r.Control.Actions >= 100, "unknown", "trial_sample")
	r.Ready, _ = mergedDuration(probes.Ready)
	r.Event, _ = mergedDuration(probes.Event)
	r.Poll, _ = mergedDuration(probes.Poll)
	r.Foreground, _ = mergedDuration(probes.Foreground)
	r.Hidden = probes.Hidden
	r.Feedback = ratio(r.Foreground.N, r.Ready.N-r.Hidden)
	r.boundedP95(r.Ready, 10_000_000, "ready_p95")
	if profile == "tracking" || profile == "required" || r.Event.N > 0 {
		r.boundedP95(r.Event, 90_000_000, "external_p95")
	}
	r.check(r.Control.Tracking+r.Control.Required == 0 && r.Pilot.Tracking+r.Pilot.Required <= r.Event.N+r.Poll.N, "unknown", "external_proofs")
	r.check((profile == "tracking" || profile == "required") || r.Pilot.Tracking == 0 && !h.Tracking, "unknown", "unexpected_tracking")
	r.check(profile == "required" || r.Pilot.Required == 0, "unknown", "unexpected_execution")
	r.check((profile != "tracking" && !h.Tracking && r.Pilot.Tracking == 0) || r.Pilot.Tracking >= 20, "unknown", "tracking_samples")
	r.check(profile != "required" || r.Pilot.Required >= 20, "unknown", "execution_deliveries")
	a, b := r.Pilot.Handling, r.Control.Handling
	if r.Status == "pass" && a.N > 0 && b.N > 0 && *b.MedianLowerUS > 0 {
		if *a.MedianUpperUS*5 <= *b.MedianLowerUS*4 {
			r.Reference = "met"
		} else if *a.MedianLowerUS*5 > *b.MedianUpperUS*4 {
			r.Reference = "not_met"
		}
	}
	return r
}

func NextHistory(r io.Reader) (HistoryReport, error) {
	var d historyDocument
	if decodeNext(r, &d, 32<<20) != nil || d.Schema != 2 || !validInstant(d.AsOf) || d.Source != "trial" && d.Source != "baseline" ||
		!teamProfile(d.Profile) && !(d.Profile == "parallel" && d.Source == "baseline") {
		return HistoryReport{}, errNextEvidence
	}
	return measureHistory(d.History, d.AsOf, d.Source, d.Profile), nil
}
