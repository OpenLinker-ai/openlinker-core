package workmetrics

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"math"
	"slices"
	"unicode/utf8"
)

var errNextEvidence = errors.New("invalid metric evidence")

func decodeNext(r io.Reader, value any, limit int64) error {
	if r == nil {
		return errNextEvidence
	}
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil || int64(len(data)) > limit || !utf8.Valid(data) {
		return errNextEvidence
	}
	scan := json.NewDecoder(bytes.NewReader(data))
	scan.UseNumber()
	if !nextTokens(scan, 0) {
		return errNextEvidence
	}
	if _, err = scan.Token(); err != io.EOF {
		return errNextEvidence
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if d.Decode(value) != nil {
		return errNextEvidence
	}
	return nil
}

func nextTokens(d *json.Decoder, depth int) bool {
	if depth > 16 {
		return false
	}
	token, err := d.Token()
	if err != nil || token == nil {
		return false
	}
	switch v := token.(type) {
	case json.Delim:
		if v != '[' && v != '{' {
			return false
		}
		seen := map[string]bool{}
		for d.More() {
			if v == '{' {
				key, err := d.Token()
				s, ok := key.(string)
				if err != nil || !ok || len(s) == 0 || len(s) > 64 || seen[s] {
					return false
				}
				for _, ch := range s {
					if (ch < 'a' || ch > 'z') && (ch < '0' || ch > '9') && ch != '_' {
						return false
					}
				}
				seen[s] = true
			}
			if !nextTokens(d, depth+1) {
				return false
			}
		}
		_, err = d.Token()
		return err == nil
	case json.Number:
		_, err := v.Float64()
		return err == nil
	case string:
		return len(v) <= 256
	}
	return true
}

type verdict struct {
	Status  string   `json:"status"`
	Reasons []string `json:"reasons"`
}

func (v verdict) Passed() bool {
	return v.Status == "pass"
}

func (v *verdict) assess(status, reason string) {
	if v.Status == "" {
		v.Status = "pass"
		v.Reasons = []string{}
	}
	if status == "pass" {
		return
	}
	if !slices.Contains(v.Reasons, reason) {
		v.Reasons = append(v.Reasons, reason)
	}
	if v.Status == "pass" || status == "stop" || v.Status == "unknown" && status == "fail" {
		v.Status = status
	}
}

func (v *verdict) check(ok bool, status, reason string) {
	if !ok {
		v.assess(status, reason)
	}
}

type Timing struct {
	N        int      `json:"n"`
	Unknown  int      `json:"unknown"`
	MedianMS *float64 `json:"median_ms"`
	P95MS    *float64 `json:"p95_ms"`
	MaxMS    *float64 `json:"max_ms"`
}

func timing(samples []float64, missing int) Timing {
	n := len(samples)
	t := Timing{N: n, Unknown: missing}
	if n != 0 {
		slices.Sort(samples)
		median, p95, last := samples[(n-1)/2], samples[(95*n-1)/100], samples[n-1]
		t.MedianMS, t.P95MS, t.MaxMS = &median, &p95, &last
	}
	return t
}

func durationOK(ms float64) bool {
	return ms >= 0 && ms <= math.MaxInt64/1e6
}
