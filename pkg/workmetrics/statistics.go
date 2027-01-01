package workmetrics

import (
	"slices"
	"time"
)

type Age struct {
	Count         int      `json:"count"`
	OldestSeconds *float64 `json:"oldest_seconds"`
}

func (a *Age) observe(seconds float64) {
	a.Count++
	if a.OldestSeconds == nil || seconds > *a.OldestSeconds {
		a.OldestSeconds = &seconds
	}
}

type Ratio struct {
	Numerator   int    `json:"numerator"`
	Denominator int    `json:"denominator"`
	Status      string `json:"status"`
}

func ratio(num, den int) Ratio {
	status := "observed"
	if den == 0 {
		status = "no_samples"
	}
	return Ratio{Numerator: num, Denominator: den, Status: status}
}

type Distribution struct {
	Status        string   `json:"status"`
	N             int      `json:"n"`
	Omitted       int      `json:"omitted"`
	MedianSeconds *float64 `json:"median_seconds"`
	P90Seconds    *float64 `json:"p90_seconds"`
}

func distribution(us []int64, omitted int) Distribution {
	n := len(us)
	d := Distribution{Status: "no_samples", N: n + omitted, Omitted: omitted}
	if omitted > 0 {
		d.Status = "partial"
		return d
	}
	if n == 0 {
		return d
	}
	slices.Sort(us)
	median := float64(us[(n-1)/2]) / 1e6
	p90 := float64(us[(9*n-1)/10]) / 1e6
	d.Status = "observed"
	d.MedianSeconds = &median
	d.P90Seconds = &p90
	return d
}

type Wait struct {
	Completed  Distribution   `json:"completed"`
	Open       Age            `json:"open"`
	Terminated map[string]int `json:"terminated"`
	samples    []int64
	omitted    int
}

func (w *Wait) finish() {
	w.Completed = distribution(w.samples, w.omitted)
	w.samples = nil
	if w.Terminated == nil {
		w.Terminated = map[string]int{}
	}
}

func (w *Wait) record(start time.Time, end *time.Time, reason string, at time.Time) {
	if !start.Before(at) {
		return
	}
	switch {
	case end != nil && !end.Before(start) && end.Before(at):
		w.samples = append(w.samples, end.Sub(start).Microseconds())
	case reason != "":
		if w.Terminated == nil {
			w.Terminated = map[string]int{}
		}
		w.Terminated[reason]++
	default:
		w.Open.observe(at.Sub(start).Seconds())
	}
}
