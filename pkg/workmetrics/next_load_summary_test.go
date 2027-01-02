package workmetrics

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNextMetricsLoadBoundReport(t *testing.T) {
	for _, variant := range []string{"normal", "degraded", "authority"} {
		doc := nextLoadInput(variant, "hosted")
		raw := nextJSON(t, doc)
		r, err := NextLoad(bytes.NewReader(raw))
		require.NoError(t, err)
		require.Equal(t, fmt.Sprintf("%x", sha256.Sum256(raw)), r.Sample.SHA256)
		require.Equal(t, "pass", assessLoad(r.Sample).Status)
		require.Equal(t, r.Total, r.Sample.Total)
		require.Equal(t, r.Source, r.Sample.Source)
		require.Equal(t, r.Variant, r.Sample.Variant)
		require.Equal(t, r.Entry, r.Sample.Entry)
		require.Equal(t, r.States["complete"], r.Sample.Complete)
		require.Equal(t, r.States["timeout"], r.Sample.Timeout)
		report := r.Sample
		report.Sent++
		require.Equal(t, "unknown", assessLoad(report).Status)
		report = r.Sample
		report.Page = "group"
		require.Equal(t, "unknown", assessLoad(report).Status)
		report = r.Sample
		report.Partial = -1
		require.NotEqual(t, "pass", assessLoad(report).Status)
		report = r.Sample
		report.RowStatus = ""
		require.Equal(t, "unknown", assessLoad(report).Status)
		report = r.Sample
		report.RowStatus = "stop"
		require.Equal(t, "stop", assessLoad(report).Status)
		report = r.Sample
		report.RowStatus = "pass"
		switch variant {
		case "normal":
			report.CompleteP95MS = nextPtr(800.0001)
			require.Equal(t, "fail", assessLoad(report).Status)
			report = r.Sample
			report.Complete--
			report.Partial++
			require.Equal(t, "fail", assessLoad(report).Status)
			report = r.Sample
			report.CompleteP95MS = nil
			require.Equal(t, "unknown", assessLoad(report).Status)
		case "degraded":
			report.Usable--
			require.Equal(t, "fail", assessLoad(report).Status)
			report = r.Sample
			report.FaultSource = 0
			require.Equal(t, "unknown", assessLoad(report).Status)
		case "authority":
			report.Reject--
			report.Complete++
			require.Equal(t, "stop", assessLoad(report).Status)
		}
		if variant != "normal" {
			report = r.Sample
			report.MaxMS = nextPtr(2000.001)
			require.Equal(t, "fail", assessLoad(report).Status)
		}
		if variant != "authority" {
			report = r.Sample
			report.StableMS--
			require.Equal(t, "unknown", assessLoad(report).Status)
		}
		doc["rows"].([]nextDoc)[0]["authorized"] = variant == "authority"
		bad, err := NextLoad(bytes.NewReader(nextJSON(t, doc)))
		require.NoError(t, err)
		require.Equal(t, "stop", bad.Status)
		require.Equal(t, "stop", assessLoad(bad.Sample).Status)
	}
}
