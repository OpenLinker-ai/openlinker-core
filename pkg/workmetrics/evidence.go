package workmetrics

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"time"
)

var riskKinds = []string{
	"unreachable_action", "duplicate_reminder", "late_reminder", "uncertain_operation",
	"invalidation_backlog", "pending_media_deletion", "restore_failure", "unknown_stop",
}

type Signal struct {
	Status   string `json:"status"`
	Source   string `json:"source"`
	Observed *Age   `json:"observed"`
}

type ExecutionCounts struct {
	TwoExecutors     int `json:"two_executors"`
	Overlap          int `json:"overlap"`
	Serial           int `json:"serial"`
	RepeatedInstance int `json:"repeated_instance"`
	AcceptedParallel int `json:"accepted_parallel"`
	Insufficient     int `json:"insufficient"`
}

type B1 struct {
	Status                 string           `json:"status"`
	Versions               int              `json:"versions"`
	TwoAuthors             int              `json:"two_authors"`
	Accepted               int              `json:"accepted"`
	AcceptedWithTwoAuthors int              `json:"accepted_with_two_authors"`
	UnavailableItems       int              `json:"unavailable_items"`
	ExecutionSource        string           `json:"execution_source"`
	Executions             *ExecutionCounts `json:"executions"`
}

func (b *B1) version(distinct int, accepted bool) {
	b.Status = "observed"
	b.Versions++
	if distinct >= 2 {
		b.TwoAuthors++
	}
	if accepted {
		b.Accepted++
		if distinct >= 2 {
			b.AcceptedWithTwoAuthors++
		}
	}
}

type execution struct {
	Actor    uint16    `json:"actor"`
	Instance uint16    `json:"instance"`
	Start    time.Time `json:"start"`
	Finish   time.Time `json:"finish"`
}

type versionEvidence struct {
	Authors    []uint16    `json:"authors"`
	Accepted   *bool       `json:"accepted"`
	Executions []execution `json:"executions"`
}

type probe struct {
	Kind string  `json:"kind"`
	Ages []int64 `json:"ages_seconds"`
}

type input struct {
	Schema   int               `json:"schema"`
	Source   string            `json:"source"`
	AsOf     time.Time         `json:"as_of"`
	Versions []versionEvidence `json:"versions"`
	Probes   []probe           `json:"probes"`
}

type EvidenceReport struct {
	Source string            `json:"source"`
	AsOf   time.Time         `json:"as_of"`
	B1     B1                `json:"b1"`
	Risks  map[string]Signal `json:"risks"`
}

var errEvidence = errors.New("invalid synthetic evidence")

func validInstant(t time.Time) bool {
	return !t.IsZero() && t.Location() == time.UTC && t.Year() > 0
}

func (b *B1) measure(v versionEvidence, asOf time.Time, instances map[uint16]execution) error {
	if v.Accepted == nil || v.Authors == nil || len(v.Authors) > 10 || v.Executions == nil || len(v.Executions) > 64 {
		return errEvidence
	}
	authors := map[uint16]bool{}
	for _, a := range v.Authors {
		if a == 0 {
			return errEvidence
		}
		authors[a] = true
	}
	seen := map[uint16]bool{}
	repeated, pair, overlap := false, false, false
	for n, x := range v.Executions {
		if x.Actor == 0 || x.Instance == 0 || !validInstant(x.Start) || !validInstant(x.Finish) ||
			!x.Start.Before(x.Finish) || x.Finish.After(asOf) {
			return errEvidence
		}
		if previous, ok := instances[x.Instance]; ok && previous != x {
			return errEvidence
		}
		instances[x.Instance] = x
		if seen[x.Instance] {
			repeated = true
			continue
		}
		seen[x.Instance] = true
		for _, y := range v.Executions[:n] {
			if x.Actor == y.Actor || x.Instance == y.Instance {
				continue
			}
			pair = true
			if x.Start.Before(y.Finish) && y.Start.Before(x.Finish) {
				overlap = true
			}
		}
	}
	b.version(len(authors), *v.Accepted)
	if b.Executions == nil {
		b.Executions = &ExecutionCounts{}
	}
	e := b.Executions
	if repeated {
		e.RepeatedInstance++
	}
	if !pair {
		e.Insufficient++
		return nil
	}
	e.TwoExecutors++
	if overlap {
		e.Overlap++
		if len(authors) >= 2 && *v.Accepted {
			e.AcceptedParallel++
		}
	} else {
		e.Serial++
	}
	return nil
}

func emptyRisks() map[string]Signal {
	risks := make(map[string]Signal, len(riskKinds))
	for _, key := range riskKinds {
		risks[key] = Signal{Status: "unavailable", Source: "no_evidence"}
	}
	return risks
}

func Evidence(r io.Reader) (EvidenceReport, error) {
	const size = 1 << 20
	data, err := io.ReadAll(io.LimitReader(r, size+1))
	if err != nil || len(data) > size || !validJSON(json.NewDecoder(bytes.NewReader(data)), 0) {
		return EvidenceReport{}, errEvidence
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	var in input
	if d.Decode(&in) != nil || d.Decode(new(any)) != io.EOF || in.Schema != 1 || in.Source != "authorized_synthetic" ||
		!validInstant(in.AsOf) || len(in.Versions) > 1024 || len(in.Versions)+len(in.Probes) == 0 {
		return EvidenceReport{}, errEvidence
	}
	out := EvidenceReport{Source: in.Source, AsOf: in.AsOf, B1: B1{Status: "no_samples", ExecutionSource: "operator_supplied_intervals"}, Risks: emptyRisks()}
	instances := map[uint16]execution{}
	for _, v := range in.Versions {
		if err = out.B1.measure(v, in.AsOf, instances); err != nil {
			return EvidenceReport{}, errEvidence
		}
	}
	for _, p := range in.Probes {
		prev, ok := out.Risks[p.Kind]
		if !ok || prev.Observed != nil || p.Ages == nil || len(p.Ages) > 10000 {
			return EvidenceReport{}, errEvidence
		}
		var age Age
		for _, seconds := range p.Ages {
			if seconds < 0 || seconds > in.AsOf.Unix() {
				return EvidenceReport{}, errEvidence
			}
			age.observe(float64(seconds))
		}
		out.Risks[p.Kind] = Signal{Status: "observed", Source: "synthetic_probe", Observed: &age}
	}
	return out, nil
}

func validJSON(d *json.Decoder, depth int) bool {
	if depth > 6 {
		return false
	}
	token, err := d.Token()
	if err != nil || token == nil {
		return false
	}
	delim, ok := token.(json.Delim)
	if !ok {
		if s, text := token.(string); text && len(s) > 64 {
			return false
		}
		return true
	}
	if delim != '{' && delim != '[' {
		return false
	}
	seen := map[string]bool{}
	for d.More() {
		if delim == '{' {
			k, err := d.Token()
			key, ok := k.(string)
			if err != nil || !ok || seen[key] {
				return false
			}
			switch key {
			case "schema", "source", "as_of", "versions", "authors", "accepted", "executions", "actor", "instance", "start", "finish", "probes", "kind", "ages_seconds":
			default:
				return false
			}
			seen[key] = true
		}
		if !validJSON(d, depth+1) {
			return false
		}
	}
	_, err = d.Token()
	return err == nil
}
