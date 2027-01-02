package workmetrics

import (
	"io"
	"slices"
	"time"
)

type gateBrief struct {
	Schema      int           `json:"schema"`
	Stage       string        `json:"stage"`
	Profile     string        `json:"profile"`
	AsOf        time.Time     `json:"as_of"`
	Catalog     string        `json:"catalog"`
	Binding     gateBinding   `json:"binding"`
	Cells       []gateCell    `json:"cells,omitempty"`
	Suites      []gateSuite   `json:"suites,omitempty"`
	Engineering *gatePacket   `json:"engineering,omitempty"`
	Drill       *gatePacket   `json:"drill,omitempty"`
	Baseline    *gatePacket   `json:"baseline,omitempty"`
	Trial       *gatePacket   `json:"trial,omitempty"`
	Signoffs    []gateSignoff `json:"signoffs,omitempty"`
}

type gateBinding struct {
	Profile          string `json:"profile"`
	Epoch            uint64 `json:"epoch"`
	DeploymentSHA256 string `json:"deployment_sha256"`
	BuildSHA256      string `json:"build_sha256"`
	InputsSHA256     string `json:"inputs_sha256"`
	RulesSHA256      string `json:"rules_sha256"`
}

type gateCell struct {
	ID         string      `json:"id"`
	Binding    gateBinding `json:"binding"`
	SHA256     string      `json:"sha256"`
	Scope      string      `json:"scope"`
	Outcome    string      `json:"outcome"`
	Failures   *int        `json:"failures"`
	Skipped    *int        `json:"skipped"`
	Assertions int         `json:"assertions"`
	Runner     uint64      `json:"runner"`
	Reviewer   uint64      `json:"reviewer"`
	Allowed    bool        `json:"allowed"`
	Denied     bool        `json:"denied"`
	Cleanup    bool        `json:"cleanup"`
	Verified   bool        `json:"verified"`
	Race       *bool       `json:"race"`
	Before     int         `json:"before"`
	After      int         `json:"after"`
	Rounds     int         `json:"rounds"`
}

type gateSuite struct {
	Name     string `json:"name"`
	Passed   int    `json:"passed"`
	Failures *int   `json:"failures"`
	Skipped  *int   `json:"skipped"`
	SHA256   string `json:"sha256"`
}

type gateSignoff struct {
	Stage      string      `json:"stage"`
	Binding    gateBinding `json:"binding"`
	At         time.Time   `json:"at"`
	Product    uint64      `json:"product"`
	OnCall     uint64      `json:"on_call"`
	Integrator uint64      `json:"integrator"`
	StopOwner  uint64      `json:"stop_owner"`
	Approved   bool        `json:"approved"`
	SHA256     string      `json:"sha256"`
}

type GateReport struct {
	verdict
	Schema      int           `json:"schema"`
	Profile     string        `json:"profile"`
	Stage       string        `json:"stage"`
	AsOf        time.Time     `json:"as_of"`
	Authorized  bool          `json:"authorized"`
	Expected    int           `json:"expected"`
	Matched     int           `json:"matched"`
	Suites      int           `json:"suites"`
	Engineering *GateEvidence `json:"engineering,omitempty"`
	Drill       *GateEvidence `json:"drill,omitempty"`
	Baseline    *GateEvidence `json:"baseline,omitempty"`
	Trial       *GateEvidence `json:"trial,omitempty"`
}

type gateReceipts map[string]bool

func (receipts gateReceipts) take(digest string) bool {
	if !digestOK(digest) || receipts[digest] {
		return false
	}
	receipts[digest] = true
	return true
}

func (r *GateReport) evidence(d gateBrief, receipts gateReceipts) {
	required := targetCells(d.Profile)
	r.Expected = len(required)
	wanted := map[string]bool{}
	for _, id := range required {
		wanted[id] = true
	}
	ids, files := map[string]int{}, map[string]int{}
	for _, x := range d.Cells {
		ids[x.ID]++
		files[x.SHA256]++
	}
	races := 0
	for _, x := range d.Cells {
		distinct := receipts.take(x.SHA256)
		r.check((x.Failures == nil || *x.Failures <= 0) && x.Outcome != "fail", "fail", "cell_failure")
		if !wanted[x.ID] || ids[x.ID] != 1 || files[x.SHA256] != 1 || !distinct || x.Binding != d.Binding || x.Scope != "product" || !x.Verified ||
			!independent(x.Runner, x.Reviewer) || x.Outcome != "pass" || !cleanRun(x.Failures, x.Skipped) || x.Assertions < 2 ||
			!x.Allowed || !x.Denied || !x.Cleanup || x.Before <= 0 || x.After <= 0 || x.Race == nil ||
			*x.Race && x.Rounds < 100 || !*x.Race && x.Rounds != 0 {
			r.assess("unknown", "cell_evidence")
			continue
		}
		if *x.Race {
			races++
		}
		r.Matched++
	}
	r.check(r.Matched == r.Expected && r.Expected == len(d.Cells) && races > 0, "unknown", "cell_coverage")
	suites := []string{"backend", "hosted_http", "self_http", "hosted_browser", "self_browser", "migration", "restore", "consumers", "compat", "workspace", "isolated", "native", "supplemental", "platform"}
	seen := map[string]bool{}
	for _, s := range d.Suites {
		distinct := receipts.take(s.SHA256)
		r.check(s.Failures == nil || *s.Failures <= 0, "fail", "suite_failure")
		if !slices.Contains(suites, s.Name) || seen[s.Name] || !distinct || !cleanRun(s.Failures, s.Skipped) || s.Passed < 1 {
			r.assess("unknown", "suite_evidence")
			continue
		}
		seen[s.Name] = true
		r.Suites++
	}
	r.check(r.Suites == len(suites) && len(d.Suites) == len(suites), "unknown", "suite_coverage")
}

func independent(a, b uint64) bool { return a > 0 && b > 0 && a != b }

func cleanRun(failures, skipped *int) bool {
	return failures != nil && *failures == 0 && skipped != nil && *skipped == 0
}

func (r *GateReport) signoffs(d gateBrief, receipts gateReceipts) {
	stages := []string{"engineering", "pilot", "expansion"}
	n := slices.Index(stages, d.Stage) + 1
	r.check(n > 0 && len(d.Signoffs) == n, "unknown", "signoff_coverage")
	marks := make(map[string]time.Time)
	for _, s := range d.Signoffs {
		pos := slices.Index(stages, s.Stage)
		prior := marks[s.Stage]
		distinct := receipts.take(s.SHA256)
		r.check(pos >= 0 && pos < n && prior.IsZero() && s.Approved && s.Binding == d.Binding && distinct && validInstant(s.At) && !s.At.After(d.AsOf) &&
			s.StopOwner > 0 && independent(s.OnCall, s.Product) && independent(s.Integrator, s.Product) && independent(s.Integrator, s.OnCall), "unknown", "signoff")
		marks[s.Stage] = s.At
	}
	for i, stage := range stages[:n] {
		at := marks[stage]
		r.check(validInstant(at) && (i == 0 || !at.Before(marks[stages[i-1]])), "unknown", "signoff_order")
	}
	for _, p := range []*gatePacket{d.Engineering, d.Drill} {
		if p != nil {
			r.check(!marks["engineering"].Before(p.Until), "unknown", "engineering_review")
		}
	}
	if p := d.Baseline; p != nil {
		r.check(!marks["pilot"].Before(p.Until), "unknown", "pilot_review")
	}
	if p := d.Trial; p != nil {
		r.check(!marks["pilot"].After(p.From) && !marks["expansion"].Before(p.Until), "unknown", "trial_review")
	}
}

func assessGate(d gateBrief) GateReport {
	r := GateReport{Schema: 2, Profile: d.Profile, Stage: d.Stage, AsOf: d.AsOf}
	r.assess("pass", "")
	b := d.Binding
	receipts := gateReceipts{}
	r.check(d.Catalog == nextCatalogSHA256 && b.Profile == d.Profile && b.Epoch > 0 && digestOK(b.DeploymentSHA256) && digestOK(b.BuildSHA256) && digestOK(b.InputsSHA256) && digestOK(b.RulesSHA256), "unknown", "input_binding")
	r.evidence(d, receipts)
	r.Engineering = r.packet(d, d.Engineering, "engineering", true, receipts)
	r.Drill = r.packet(d, d.Drill, "drill", true, receipts)
	r.Baseline = r.packet(d, d.Baseline, "baseline", d.Stage != "engineering", receipts)
	r.Trial = r.packet(d, d.Trial, "trial", d.Stage == "expansion", receipts)
	if d.Baseline != nil && d.Trial != nil {
		r.check(!d.Trial.From.Before(d.Baseline.Until), "unknown", "overlap")
		if h := d.Baseline.History; h != nil {
			if t := d.Trial.History; t != nil {
				r.check(t.Class == h.Class, "unknown", "item_class")
			}
			if t := d.Trial.Trial; t != nil {
				r.check(t.Class == h.Class, "unknown", "item_class")
			}
		}
	}
	r.signoffs(d, receipts)
	return r
}

func NextGate(reader io.Reader) (GateReport, error) {
	var d gateBrief
	if decodeNext(reader, &d, 128<<20) != nil || d.Schema != 2 || !validInstant(d.AsOf) || targetTask[d.Profile] == "" ||
		d.Stage != "engineering" && d.Stage != "pilot" && d.Stage != "expansion" ||
		d.Stage != "engineering" && (d.Profile == "lab" || d.Profile == "all") {
		return GateReport{}, errNextEvidence
	}
	return assessGate(d), nil
}
