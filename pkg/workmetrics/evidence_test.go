package workmetrics

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const evidenceHeader = `{"schema":1,"source":"authorized_synthetic","as_of":"2026-12-25T00:00:00Z",`
const intervalA = `{"actor":1,"instance":11,"start":"2026-12-01T00:00:00Z","finish":"2026-12-04T00:00:00Z"}`
const intervalB = `{"actor":2,"instance":12,"start":"2026-12-03T00:00:00Z","finish":"2026-12-06T00:00:00Z"}`

func TestEvidenceSeparatesConsentDecisionAndVerifiedParallelism(t *testing.T) {
	accepted := `{"authors":[1,2],"accepted":true,"executions":[`
	versions := []string{
		accepted + intervalA + "," + intervalB + `]}`,
		accepted + intervalA + "," + strings.NewReplacer("12-03", "12-04", `"instance":12`, `"instance":13`).Replace(intervalB) + `]}`,
		accepted + intervalA + "," + intervalA + `]}`,
		accepted + intervalA + "," + strings.NewReplacer(`"actor":2`, `"actor":1`, `"instance":12`, `"instance":14`).Replace(intervalB) + `]}`,
		accepted + `]}`,
		`{"authors":[1,1],"accepted":true,"executions":[]}`,
		`{"authors":[1,2],"accepted":false,"executions":[` + intervalA + "," + intervalB + `]}`,
		accepted + intervalA + `]}`,
		accepted + intervalB + `]}`,
	}
	report, err := Evidence(strings.NewReader(evidenceHeader + `"versions":[` + strings.Join(versions, ",") + `]}`))
	require.NoError(t, err)
	require.Equal(t, "authorized_synthetic", report.Source)
	require.Equal(t, 9, report.B1.Versions)
	require.Equal(t, 8, report.B1.TwoAuthors)
	require.Equal(t, 8, report.B1.Accepted)
	require.Equal(t, 7, report.B1.AcceptedWithTwoAuthors)
	require.NotNil(t, report.B1.Executions)
	require.Equal(t, ExecutionCounts{TwoExecutors: 3, Overlap: 2, Serial: 1, RepeatedInstance: 1, AcceptedParallel: 1, Insufficient: 6}, *report.B1.Executions)
	data, err := json.Marshal(report)
	require.NoError(t, err)
	for _, private := range []string{`"actor"`, `"instance"`, `"start"`, `"finish"`, `"authors"`, "2026-12-03"} {
		require.NotContains(t, string(data), private)
	}
}

func TestEvidenceProbesNeedExplicitObservation(t *testing.T) {
	report, err := Evidence(strings.NewReader(evidenceHeader + `"probes":[{"kind":"unreachable_action","ages_seconds":[0,23,19]},{"kind":"restore_failure","ages_seconds":[]}]}`))
	require.NoError(t, err)
	require.Len(t, report.Risks, 8)
	require.Equal(t, 3, report.Risks["unreachable_action"].Observed.Count)
	require.Equal(t, 23.0, *report.Risks["unreachable_action"].Observed.OldestSeconds)
	require.Zero(t, report.Risks["restore_failure"].Observed.Count)
	require.Nil(t, report.Risks["restore_failure"].Observed.OldestSeconds)
	require.Nil(t, report.Risks["uncertain_operation"].Observed)
	require.Equal(t, "unavailable", report.Risks["uncertain_operation"].Status)
	require.Equal(t, "no_samples", report.B1.Status)
}

func TestEvidenceStrictInput(t *testing.T) {
	good := evidenceHeader + `"versions":[{"authors":[1,2],"accepted":true,"executions":[` + intervalA + "," + intervalB + `]}]}`
	for name, bad := range map[string]string{
		"not authorized":          strings.Replace(good, "authorized_synthetic", "private-input", 1),
		"unknown schema":          strings.Replace(good, `"schema":1`, `"schema":2`, 1),
		"missing as of":           `{"schema":1,"source":"authorized_synthetic","versions":[]}`,
		"duplicate":               strings.Replace(good, `"actor":1`, `"actor":1,"actor":2`, 1),
		"case ignored":            strings.Replace(good, `"actor":1`, `"Actor":1`, 1),
		"nested text":             strings.Replace(good, `"actor":1`, `"text":"private-input","actor":1`, 1),
		"instance id":             strings.Replace(good, `"instance":11`, `"instance":"private-input"`, 1),
		"no ordinal":              strings.Replace(good, `"actor":1`, `"actor":0`, 1),
		"identity":                strings.Replace(good, `"actor":1`, `"actor":65536`, 1),
		"missing decision":        strings.Replace(good, `"accepted":true,`, "", 1),
		"missing author evidence": strings.Replace(good, `"authors":[1,2],`, "", 1),
		"contradictory instance":  strings.Replace(good, `"instance":12`, `"instance":11`, 1),
		"missing start":           strings.Replace(good, `"start":"2026-12-01T00:00:00Z",`, "", 1),
		"zero length":             strings.Replace(good, "12-01", "12-04", 1),
		"reversed":                strings.Replace(good, "12-01", "12-05", 1),
		"future":                  strings.Replace(good, "12-06", "12-26", 1),
		"non UTC":                 strings.Replace(good, "Z", "+00:00", 1),
		"not whole JSON":          good + "{}",
		"empty":                   evidenceHeader + `"probes":[]}`,
		"unknown incident":        evidenceHeader + `"probes":[{"kind":"private-input","ages_seconds":[]}]}`,
		"null age":                evidenceHeader + `"probes":[{"kind":"unknown_stop","ages_seconds":[null]}]}`,
		"no evidence":             evidenceHeader + `"probes":[{"kind":"unknown_stop"}]}`,
		"duplicate probes":        evidenceHeader + `"probes":[{"kind":"unknown_stop","ages_seconds":[]},{"kind":"unknown_stop","ages_seconds":[2]}]}`,
		"negative age":            evidenceHeader + `"probes":[{"kind":"unknown_stop","ages_seconds":[-1]}]}`,
		"overlong":                good + strings.Repeat(" ", 1<<20),
	} {
		t.Run(name, func(t *testing.T) {
			got, err := Evidence(strings.NewReader(bad))
			require.Error(t, err)
			require.NotContains(t, err.Error(), "private-input")
			require.Empty(t, got)
		})
	}
}
