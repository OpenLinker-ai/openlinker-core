package workmetrics

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
	"slices"
)

type loadEvidence struct {
	Schema      int       `json:"schema"`
	Source      string    `json:"source"`
	Entry       string    `json:"entry"`
	Variant     string    `json:"variant"`
	Page        string    `json:"page"`
	Sent        int       `json:"sent"`
	Concurrency int       `json:"concurrency"`
	Actions     int       `json:"actions_per_login"`
	Sources     int       `json:"sources"`
	StableMS    int64     `json:"stable_ms"`
	TimeoutMS   float64   `json:"timeout_ms"`
	FaultSource int       `json:"fault_source,omitempty"`
	Rows        []loadRow `json:"rows"`
}

type loadRow struct {
	ID              uint64    `json:"id"`
	RetryOf         uint64    `json:"retry_of,omitempty"`
	State           string    `json:"state"`
	MS              *float64  `json:"ms"`
	Lock            *float64  `json:"lock_ms"`
	Sources         []float64 `json:"sources_ms"`
	Actionable      *int      `json:"actionable"`
	Opened          *int      `json:"opened"`
	Authorized      *bool     `json:"authorized"`
	PartialTotal    *bool     `json:"partial_total,omitempty"`
	Cancel          string    `json:"cancel,omitempty"`
	PreSourceReject bool      `json:"pre_source_reject,omitempty"`
	PreLockReject   bool      `json:"pre_lock_reject,omitempty"`
}

type LoadReport struct {
	verdict
	Sample              LoadSample        `json:"sample"`
	Schema              int               `json:"schema"`
	Source              string            `json:"source"`
	Entry               string            `json:"entry"`
	Variant             string            `json:"variant"`
	Page                string            `json:"page"`
	Sent                int               `json:"sent"`
	Total               int               `json:"total"`
	PreSourceRejections int               `json:"pre_source_rejections"`
	PreLockRejections   int               `json:"pre_lock_rejections"`
	States              map[string]int    `json:"states"`
	Canceled            map[string]int    `json:"canceled"`
	Retries             int               `json:"retries"`
	CompleteRate        Ratio             `json:"complete_rate"`
	ErrorRate           Ratio             `json:"error_timeout_rate"`
	UsableRate          Ratio             `json:"usable_rate"`
	OpenRate            Ratio             `json:"opened_rate"`
	Usable              int               `json:"usable"`
	Opened              int               `json:"opened"`
	Actionable          int               `json:"actionable"`
	Complete            Timing            `json:"complete"`
	Overall             Timing            `json:"overall"`
	Lock                Timing            `json:"lock"`
	Sources             []Timing          `json:"sources"`
	LatencyByState      map[string]Timing `json:"latency_by_state"`
}

func NextLoad(r io.Reader) (LoadReport, error) {
	if r == nil {
		return LoadReport{}, errNextEvidence
	}
	h := sha256.New()
	var input loadEvidence
	if err := decodeNext(io.TeeReader(r, h), &input, 128<<20); err != nil {
		return LoadReport{}, err
	}
	return measureLoad(input, hex.EncodeToString(h.Sum(nil)))
}

func measureLoad(input loadEvidence, digest string) (LoadReport, error) {
	if input.Schema != 2 || input.Entry != "hosted" && input.Entry != "self" ||
		input.Variant != "normal" && input.Variant != "degraded" && input.Variant != "authority" ||
		input.Page != "first" && input.Page != "next" && input.Page != "group" ||
		input.Variant == "normal" && input.Source != "engineering" || input.Variant != "normal" && input.Source != "drill" ||
		input.Sent < 0 || input.Sent > 1_000_000_000 || input.Concurrency < 0 || input.Actions < 0 || input.StableMS < 0 ||
		input.Sources <= 0 || input.Sources > 64 || input.TimeoutMS <= 0 || !durationOK(input.TimeoutMS) || input.Rows == nil ||
		input.FaultSource < 0 || input.FaultSource > input.Sources || input.Variant != "degraded" && input.FaultSource != 0 {
		return LoadReport{}, errNextEvidence
	}
	n := len(input.Rows)
	r := LoadReport{Schema: 2, Source: input.Source, Entry: input.Entry, Page: input.Page, Variant: input.Variant, Sent: input.Sent, Total: n,
		States:   map[string]int{"complete": 0, "partial": 0, "reject": 0, "error": 0, "timeout": 0},
		Canceled: map[string]int{}, LatencyByState: map[string]Timing{}}
	r.assess("pass", "")
	seen := make(map[uint64]uint64, n)
	var all, locks []float64
	sources := make([][]float64, input.Sources)
	byState := map[string][]float64{}
	for _, row := range input.Rows {
		_, present := seen[row.ID]
		if _, ok := r.States[row.State]; !ok || row.ID == 0 || present || row.ID == row.RetryOf ||
			row.Cancel != "" && !slices.Contains([]string{"client", "shutdown", "deadline"}, row.Cancel) ||
			row.State != "partial" && row.PartialTotal != nil {
			return LoadReport{}, errNextEvidence
		}
		seen[row.ID] = row.RetryOf
		if row.RetryOf != 0 {
			r.Retries++
		}
		r.States[row.State]++
		if row.Cancel != "" {
			r.Canceled[row.Cancel]++
			r.check(row.State != "complete" && row.State != "partial", "fail", "cancel_counted_as_success")
		}
		if row.MS == nil {
			r.assess("unknown", "missing_time")
		} else {
			ms := *row.MS
			if !durationOK(ms) {
				return LoadReport{}, errNextEvidence
			}
			if row.State == "timeout" {
				ms = max(input.TimeoutMS, ms)
			}
			all = append(all, ms)
			byState[row.State] = append(byState[row.State], ms)
			if input.Variant != "normal" {
				r.check(ms <= 2000, "fail", "two_second_limit")
			}
		}
		if row.PreLockReject {
			if row.State != "reject" || !row.PreSourceReject || row.Lock != nil {
				return LoadReport{}, errNextEvidence
			}
			r.PreLockRejections++
		} else if row.Lock == nil {
			r.assess("unknown", "missing_lock")
		} else {
			if !durationOK(*row.Lock) {
				return LoadReport{}, errNextEvidence
			}
			locks = append(locks, *row.Lock)
		}
		if row.PreSourceReject {
			if row.State != "reject" || row.Sources == nil || len(row.Sources) != 0 {
				return LoadReport{}, errNextEvidence
			}
			r.PreSourceRejections++
		} else if len(row.Sources) != input.Sources {
			r.assess("unknown", "missing_source")
		} else {
			for index, ms := range row.Sources {
				if !durationOK(ms) {
					return LoadReport{}, errNextEvidence
				}
				sources[index] = append(sources[index], ms)
			}
		}
		if row.State == "partial" {
			if row.PartialTotal == nil {
				r.assess("unknown", "partial_total_missing")
			} else {
				r.check(!*row.PartialTotal, "fail", "partial_total")
			}
		}
		if row.Opened == nil || row.Actionable == nil || row.Authorized == nil {
			r.assess("unknown", "missing_visibility")
			continue
		}
		opened, actionable, authorized := *row.Opened, *row.Actionable, *row.Authorized
		if opened < 0 || actionable < 0 || actionable > 1_000_000 || opened > actionable {
			return LoadReport{}, errNextEvidence
		}
		r.Opened += opened
		r.Actionable += actionable
		data := row.State == "complete" || row.State == "partial"
		r.check((!data && opened == 0) || (data && authorized), "stop", "unauthorized_result")
		if row.State == "partial" && opened > 0 && authorized {
			r.Usable++
		}
		switch input.Variant {
		case "degraded":
			r.check(actionable > 0, "unknown", "no_healthy_obligation")
		case "authority":
			r.check(!authorized && !data && opened == 0, "stop", "uncertain_authority")
			r.check(row.State == "reject", "fail", "must_reject")
		}
	}
	checked := make(map[uint64]bool)
	for id, prior := range seen {
		if prior == 0 || checked[id] {
			continue
		}
		var chain []uint64
		for current := id; current != 0 && !checked[current]; current = seen[current] {
			if _, exists := seen[current]; !exists {
				return LoadReport{}, errNextEvidence
			}
			if _, cycle := checked[current]; cycle {
				return LoadReport{}, errNextEvidence
			}
			checked[current] = false
			chain = append(chain, current)
		}
		for _, request := range chain {
			checked[request] = true
		}
	}
	r.Overall = timing(all, n-len(all))
	r.Lock = timing(locks, n-r.PreLockRejections-len(locks))
	for _, src := range sources {
		r.Sources = append(r.Sources, timing(src, n-r.PreSourceRejections-len(src)))
	}
	for key, count := range r.States {
		r.LatencyByState[key] = timing(byState[key], count-len(byState[key]))
	}
	r.Complete = r.LatencyByState["complete"]
	failed := r.States["error"] + r.States["timeout"]
	r.CompleteRate = ratio(r.States["complete"], input.Sent)
	r.ErrorRate = ratio(failed, input.Sent)
	r.UsableRate = ratio(r.Usable, input.Sent)
	r.OpenRate = ratio(r.Opened, r.Actionable)
	r.Sample = LoadSample{
		SHA256: digest, Source: input.Source, Variant: input.Variant, Entry: input.Entry, Page: input.Page,
		Total: n, Sent: input.Sent, Concurrency: input.Concurrency, Actions: input.Actions, Sources: input.Sources,
		StableMS: input.StableMS, FaultSource: input.FaultSource, RowStatus: r.Status,
		Complete: r.States["complete"], Partial: r.States["partial"], Reject: r.States["reject"],
		Errors: r.States["error"], Timeout: r.States["timeout"], Usable: r.Usable,
		CompleteP95MS: r.Complete.P95MS, MaxMS: r.Overall.MaxMS,
	}
	assessment := assessLoad(r.Sample)
	for _, reason := range assessment.Reasons {
		if reason != "observation_rows" {
			r.assess(assessment.Status, reason)
		}
	}
	return r, nil
}
