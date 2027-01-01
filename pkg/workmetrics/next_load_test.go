package workmetrics

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

type nextDoc = map[string]any

func nextJSON(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	require.NoError(t, err)
	return data
}

func nextLoadInput(variant, entry string) nextDoc {
	source := "engineering"
	doc := nextDoc{
		"schema": 2, "entry": entry, "variant": variant, "page": "first", "sent": 1000,
		"concurrency": 100, "actions_per_login": 200, "sources": 5, "stable_ms": 900000, "timeout_ms": 2500,
	}
	if variant != "normal" {
		source = "drill"
	}
	if variant == "degraded" {
		doc["fault_source"] = 1
	}
	doc["source"] = source
	rows := make([]nextDoc, 1000)
	for i := range rows {
		row := nextDoc{"id": i + 1, "state": "complete", "ms": 800, "lock_ms": 0.1, "sources_ms": []float64{10, 11, 12, 13, 14},
			"actionable": 2, "opened": 1, "authorized": true}
		switch variant {
		case "normal":
			if i == 999 {
				row["state"] = "error"
				row["opened"] = 0
				row["authorized"] = false
			}
			if i >= 995 && i < 999 {
				row["state"] = "partial"
				row["partial_total"] = false
			}
		case "degraded":
			row["state"] = "partial"
			row["partial_total"] = false
			row["ms"] = 2000
			if i >= 990 {
				row["opened"] = 0
			}
		case "authority":
			row["state"] = "reject"
			row["authorized"] = false
			row["ms"] = 2000
			row["opened"] = 0
		}
		rows[i] = row
	}
	doc["rows"] = rows
	return doc
}

func TestNextMetricsLoad(t *testing.T) {
	for _, entry := range []string{"hosted", "self"} {
		for _, variant := range []string{"normal", "degraded", "authority"} {
			doc := nextLoadInput(variant, entry)
			r, err := NextLoad(bytes.NewReader(nextJSON(t, doc)))
			require.NoError(t, err)
			require.Equal(t, "pass", r.Status, r.Reasons)
			require.Equal(t, 1000, r.Total)
			require.Equal(t, 1000, r.States["complete"]+r.States["partial"]+r.States["reject"]+r.States["error"]+r.States["timeout"])
			require.Equal(t, 5, len(r.Sources))
			require.Equal(t, 0.1, *r.Lock.P95MS)
			require.Equal(t, 14.0, *r.Sources[4].P95MS)
			require.Equal(t, 2000, r.Actionable)
			switch variant {
			case "normal":
				require.Equal(t, 995, r.States["complete"])
				require.Equal(t, 800.0, *r.Complete.P95MS)
				require.Equal(t, 1, r.States["error"])
			case "degraded":
				require.Equal(t, 990, r.Usable)
				require.Equal(t, 990, r.Opened)
				require.Nil(t, r.Complete.P95MS)
			case "authority":
				require.Equal(t, 1000, r.States["reject"])
			}
		}
	}
}

func TestNextMetricsLoadDenominatorsAndClocks(t *testing.T) {
	for _, tc := range []struct {
		name    string
		variant string
		edit    func(nextDoc, []nextDoc)
	}{
		{"short sample", "normal", func(d nextDoc, r []nextDoc) { d["sent"] = 999; d["rows"] = r[:999] }},
		{"missing timeout", "normal", func(d nextDoc, r []nextDoc) { d["sent"] = 1001 }},
		{"duplicated request", "normal", func(_ nextDoc, r []nextDoc) { r[1]["id"] = 1 }},
		{"missing observation", "normal", func(_ nextDoc, r []nextDoc) { delete(r[1], "ms") }},
		{"missing lock", "normal", func(_ nextDoc, r []nextDoc) { delete(r[1], "lock_ms") }},
		{"missing source", "normal", func(_ nextDoc, r []nextDoc) { r[1]["sources_ms"] = []int{1, 2, 3, 4} }},
		{"short stable run", "normal", func(d nextDoc, _ []nextDoc) { d["stable_ms"] = 899999 }},
		{"less users", "normal", func(d nextDoc, _ []nextDoc) { d["concurrency"] = 99 }},
		{"less actions", "normal", func(d nextDoc, _ []nextDoc) { d["actions_per_login"] = 199 }},
		{"less sources", "normal", func(d nextDoc, _ []nextDoc) { d["sources"] = 4 }},
		{"second page", "normal", func(d nextDoc, _ []nextDoc) { d["page"] = "next" }},
		{"inside group", "normal", func(d nextDoc, _ []nextDoc) { d["page"] = "group" }},
		{"normal mislabeled", "normal", func(d nextDoc, _ []nextDoc) { d["source"] = "trial" }},
		{"not complete", "normal", func(_ nextDoc, r []nextDoc) { r[0]["state"] = "partial"; r[0]["partial_total"] = false }},
		{"rejection missing", "normal", func(_ nextDoc, r []nextDoc) { r[0]["state"] = "reject"; r[0]["opened"] = 0; r[0]["authorized"] = false }},
		{"failure above budget", "normal", func(_ nextDoc, r []nextDoc) {
			r[995]["state"] = "timeout"
			r[995]["opened"] = 0
			delete(r[995], "partial_total")
		}},
		{"full percentile one microsecond", "normal", func(_ nextDoc, r []nextDoc) {
			for i := range 50 {
				r[i]["ms"] = 800.001
			}
		}},
		{"cancel counted as complete", "normal", func(_ nextDoc, r []nextDoc) { r[10]["cancel"] = "client" }},
		{"negative time", "normal", func(_ nextDoc, r []nextDoc) { r[0]["ms"] = -0.001 }},
		{"slow healthy", "degraded", func(_ nextDoc, r []nextDoc) { r[1]["ms"] = 2000.001 }},
		{"no open", "degraded", func(_ nextDoc, r []nextDoc) { r[1]["opened"] = 0 }},
		{"partial denominator", "degraded", func(_ nextDoc, r []nextDoc) { r[1]["partial_total"] = true }},
		{"incomplete authority", "degraded", func(_ nextDoc, r []nextDoc) { delete(r[1], "authorized") }},
		{"unverified opening", "degraded", func(_ nextDoc, r []nextDoc) { r[1]["authorized"] = false }},
		{"no source", "degraded", func(d nextDoc, _ []nextDoc) { delete(d, "fault_source") }},
		{"forged opening", "degraded", func(_ nextDoc, r []nextDoc) { r[1]["opened"] = 4 }},
		{"error", "degraded", func(_ nextDoc, r []nextDoc) { r[999]["state"] = "error"; delete(r[999], "partial_total") }},
		{"no obligation", "degraded", func(_ nextDoc, r []nextDoc) { r[999]["actionable"] = 0 }},
		{"slow deny", "authority", func(_ nextDoc, r []nextDoc) { r[9]["ms"] = 2000.001 }},
		{"collapsed failure", "authority", func(_ nextDoc, r []nextDoc) { r[9]["state"] = "error" }},
		{"unknown class", "authority", func(_ nextDoc, r []nextDoc) { r[9]["state"] = "unknown" }},
		{"access", "authority", func(_ nextDoc, r []nextDoc) { r[9]["state"] = "complete"; r[9]["opened"] = 1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			doc := nextLoadInput(tc.variant, "self")
			tc.edit(doc, doc["rows"].([]nextDoc))
			report, err := NextLoad(bytes.NewReader(nextJSON(t, doc)))
			if err == nil {
				require.NotEqual(t, "pass", report.Status)
				require.NotEmpty(t, report.Reasons)
			}
		})
	}
	doc := nextLoadInput("normal", "hosted")
	rows := doc["rows"].([]nextDoc)
	for i := range 49 {
		rows[i]["ms"] = 800.001
	}
	report, err := NextLoad(bytes.NewReader(nextJSON(t, doc)))
	require.NoError(t, err)
	require.Equal(t, "pass", report.Status)
	require.Equal(t, 800.0, *report.Complete.P95MS)
	for i := range 51 {
		rows[i]["state"] = "timeout"
		rows[i]["ms"] = 1
		rows[i]["opened"] = 0
		rows[i]["cancel"] = "deadline"
		rows[i]["retry_of"] = 100
	}
	report, err = NextLoad(bytes.NewReader(nextJSON(t, doc)))
	require.NoError(t, err)
	require.Equal(t, "fail", report.Status)
	require.Equal(t, 51, report.States["timeout"])
	require.Equal(t, 51, report.Retries)
	require.Equal(t, 51, report.Canceled["deadline"])
	require.Equal(t, 2500.0, *report.Overall.P95MS)
	require.Equal(t, 800.0, *report.Complete.P95MS)
	require.NotContains(t, string(nextJSON(t, report)), "retry_of")
}

func TestNextMetricsStrictInput(t *testing.T) {
	good := string(nextJSON(t, nextLoadInput("authority", "self")))
	for _, bad := range []string{
		"", "{}", "null", good + good, good + " null",
		strings.Replace(good, `"schema":2`, `"schema":null`, 1),
		strings.Replace(good, `"schema":2`, `"Schema":2`, 1),
		strings.Replace(good, `"schema":2`, `"schema":2,"schema":2`, 1),
		strings.Replace(good, `"id":1,`, `"id":1,"id":2,`, 1),
		strings.Replace(good, `"state":`, `"private":"unsafe","state":`, 1),
		strings.Replace(good, `"ms":2000`, `"ms":1e500`, 1),
		strings.Replace(good, `"ms":2000`, `"ms":null`, 1),
		strings.Replace(good, `"ms":2000`, `"ms":NaN`, 1),
		strings.Repeat("[", 30) + strings.Repeat("]", 30),
	} {
		_, err := NextLoad(strings.NewReader(bad))
		require.Error(t, err)
		require.NotContains(t, err.Error(), "unsafe")
	}
	_, err := Evidence(strings.NewReader(good))
	require.Error(t, err)
}

func TestNextMetricsLoadEarlyDenialAndRetries(t *testing.T) {
	doc := nextLoadInput("authority", "hosted")
	rows := doc["rows"].([]nextDoc)
	for _, r := range rows {
		delete(r, "lock_ms")
		r["sources_ms"] = []int{}
		r["pre_source_reject"] = true
		r["pre_lock_reject"] = true
	}
	r, err := NextLoad(bytes.NewReader(nextJSON(t, doc)))
	require.NoError(t, err)
	require.Equal(t, "pass", r.Status)
	require.Nil(t, r.Lock.P95MS)
	require.Nil(t, r.Sources[1].P95MS)
	require.Zero(t, r.Lock.Unknown)
	var result nextDoc
	require.NoError(t, json.Unmarshal(nextJSON(t, r), &result))
	require.EqualValues(t, 1000, result["pre_source_rejections"])
	require.EqualValues(t, 1000, result["pre_lock_rejections"])
	for _, bad := range []func([]nextDoc){
		func(rows []nextDoc) { rows[5]["state"] = "partial"; rows[5]["partial_total"] = false },
		func(rows []nextDoc) { rows[5]["sources_ms"] = []float64{0, 0, 0, 0, 0} },
		func(rows []nextDoc) { rows[5]["lock_ms"] = 0 },
		func(rows []nextDoc) { rows[5]["retry_of"] = 7; rows[6]["retry_of"] = 6 },
	} {
		c := nextDoc{}
		require.NoError(t, json.Unmarshal(nextJSON(t, doc), &c))
		copyRows := make([]nextDoc, len(rows))
		for i, v := range c["rows"].([]any) {
			copyRows[i] = v.(nextDoc)
		}
		bad(copyRows)
		got, err := NextLoad(bytes.NewReader(nextJSON(t, c)))
		if err == nil {
			require.NotEqual(t, "pass", got.Status)
		}
	}
}
