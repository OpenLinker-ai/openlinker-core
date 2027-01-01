package workmetrics

type LoadSample struct {
	SHA256        string   `json:"sha256"`
	Source        string   `json:"source"`
	Entry         string   `json:"entry"`
	Variant       string   `json:"variant"`
	Page          string   `json:"page"`
	Sent          int      `json:"sent"`
	Total         int      `json:"total"`
	Concurrency   int      `json:"concurrency"`
	Actions       int      `json:"actions_per_login"`
	Sources       int      `json:"sources"`
	StableMS      int64    `json:"stable_ms"`
	FaultSource   int      `json:"fault_source"`
	Complete      int      `json:"complete"`
	Partial       int      `json:"partial"`
	Reject        int      `json:"reject"`
	Errors        int      `json:"error"`
	Timeout       int      `json:"timeout"`
	Usable        int      `json:"usable"`
	CompleteP95MS *float64 `json:"complete_p95_ms,omitempty"`
	MaxMS         *float64 `json:"max_ms,omitempty"`
	RowStatus     string   `json:"row_status"`
}

func assessLoad(s LoadSample) verdict {
	var v verdict
	v.assess("pass", "")
	switch s.RowStatus {
	case "pass", "stop", "unknown", "fail":
		v.assess(s.RowStatus, "observation_rows")
	default:
		v.assess("unknown", "observation_rows")
	}
	v.check(digestOK(s.SHA256) && (s.Entry == "hosted" || s.Entry == "self") &&
		(s.Variant == "normal" && s.Source == "engineering" || (s.Variant == "degraded" || s.Variant == "authority") && s.Source == "drill"), "unknown", "load_origin")
	v.check(s.Page == "first", "unknown", "not_first_page")
	if s.Variant == "authority" {
		v.check(s.Complete <= 0 && s.Partial <= 0 && s.Usable <= 0, "stop", "uncertain_authority")
	} else {
		v.check(s.Total >= 1000 && s.Concurrency >= 100 && s.Actions >= 200 && s.Sources == 5 && s.StableMS >= 900000, "unknown", "workload")
	}
	v.check(s.Variant == "degraded" && s.FaultSource > 0 && s.FaultSource <= 5 || s.Variant != "degraded" && s.FaultSource == 0, "unknown", "fault_source")
	if s.MaxMS == nil || !durationOK(*s.MaxMS) {
		v.assess("unknown", "missing_time")
	} else if s.Variant != "normal" {
		v.check(*s.MaxMS <= 2000, "fail", "two_second_limit")
	}
	for _, count := range []int{s.Sent, s.Total, s.Complete, s.Partial, s.Reject, s.Errors, s.Timeout, s.Usable} {
		if !measuredCount(&count) {
			v.assess("unknown", "denominator_mismatch")
			return v
		}
	}
	if s.Total == 0 || s.Total != s.Sent || s.Complete+s.Partial+s.Reject+s.Errors+s.Timeout != s.Total || s.Usable > s.Partial {
		v.assess("unknown", "denominator_mismatch")
		return v
	}
	n, failed := int64(s.Total), int64(s.Errors)+int64(s.Timeout)
	switch s.Variant {
	case "normal":
		v.check(int64(s.Complete)*1000 >= 995*n, "fail", "complete_rate")
		v.check(failed*1000 <= n, "fail", "error_budget")
		if s.CompleteP95MS == nil || !durationOK(*s.CompleteP95MS) {
			v.assess("unknown", "no_complete_latency")
		} else {
			v.check(*s.CompleteP95MS <= 800, "fail", "complete_p95")
			v.check(s.MaxMS != nil && *s.CompleteP95MS <= *s.MaxMS, "unknown", "duration_order")
		}
	case "degraded":
		v.check(int64(s.Usable)*100 >= 99*n, "fail", "partial_usability")
		v.check(failed == 0, "fail", "error_budget")
	case "authority":
		v.check(s.Reject == s.Total, "fail", "must_reject")
	}
	return v
}
