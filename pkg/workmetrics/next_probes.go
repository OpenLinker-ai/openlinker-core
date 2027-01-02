package workmetrics

import (
	"io"
	"time"
)

func NextParallel(r io.Reader) (ExecutionReport, error) {
	var in struct {
		Schema int              `json:"schema"`
		Source string           `json:"source"`
		Groups []executionGroup `json:"groups"`
	}
	if decodeNext(r, &in, 24<<20) != nil || in.Schema != 2 || in.Source != "engineering" && in.Source != "trial" || in.Groups == nil {
		return ExecutionReport{}, errNextEvidence
	}
	result := parallelEvidence(in.Groups)
	result.Source = in.Source
	return result, nil
}

func NextProbes(r io.Reader) (Observations, error) {
	var in struct {
		Schema  int              `json:"schema"`
		Source  string           `json:"source"`
		Profile string           `json:"profile"`
		AsOf    time.Time        `json:"as_of"`
		Input   observationInput `json:"observations"`
	}
	if decodeNext(r, &in, 64<<20) != nil || in.Schema != 2 || !validInstant(in.AsOf) ||
		in.Source != "engineering" && in.Source != "drill" && in.Source != "trial" ||
		in.Source == "trial" && (in.Profile == "lab" || in.Profile == "all") {
		return Observations{}, errNextEvidence
	}
	switch in.Profile {
	case "team", "snapshot", "session", "files", "comments", "device", "tracking", "required", "lab", "all", "parallel":
	default:
		return Observations{}, errNextEvidence
	}
	result := observeEvidence(in.Input, in.AsOf, in.Profile != "parallel", in.Profile == "tracking" || in.Profile == "required" || in.Profile == "all")
	result.Source = in.Source
	return result, nil
}
