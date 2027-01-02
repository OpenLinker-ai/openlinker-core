package workmetrics

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func nextParallelSamples() []executionGroup {
	var input []executionGroup
	for _, consumer := range []string{"node", "plugin"} {
		for _, mode := range []string{"workspace", "isolated"} {
			for _, transport := range []string{"ws", "pull"} {
				for _, parallel := range []int{1, 2} {
					start := int64(140)
					if parallel == 1 {
						start = 155
					}
					id := uint64(len(input) + 1)
					g := executionGroup{ID: id, Workload: 1, Consumer: consumer, Mode: mode, Transport: transport, Parallelism: parallel,
						Verified: true, Reconnected: true, Revoked: true,
						Slots: []workSlot{
							{Slot: 1, Actor: 1, Instance: 1, Attempt: id * 2, StartUS: 50, FinishUS: 200, Comparable: true, State: "succeeded",
								Reserved: nextPtr(int64(3)), Consumed: nextPtr(int64(1)), Refunded: nextPtr(int64(2)), Spans: []workSpan{
									{Kind: "barrier", StartUS: 50, EndUS: 110}, {Kind: "work", StartUS: 110, EndUS: 150, ErrorUS: nextPtr(int64(2))},
									{Kind: "upload", StartUS: 150, EndUS: 200}}},
							{Slot: 2, Actor: 1, Instance: 2, Attempt: id*2 + 1, StartUS: 50, FinishUS: 210, Comparable: true, State: "succeeded",
								Reserved: nextPtr(int64(3)), Consumed: nextPtr(int64(3)), Refunded: nextPtr(int64(0)), Spans: []workSpan{
									{Kind: "queue", StartUS: 50, EndUS: start}, {Kind: "work", StartUS: start, EndUS: 190, ErrorUS: nextPtr(int64(3))}}},
						}}
					input = append(input, g)
				}
			}
		}
	}
	return input
}

func TestNextMetricsParallelBoundedOverlap(t *testing.T) {
	groups := nextParallelSamples()
	r := parallelEvidence(groups)
	require.Equal(t, "pass", r.Status, r.Reasons)
	require.Equal(t, 16, r.Groups)
	require.Equal(t, 32, r.Slots)
	require.Equal(t, 1, r.Actors)
	require.Equal(t, 2, r.Instances)
	require.Equal(t, 32, r.Attempts)
	require.Equal(t, 8, r.Parallel)
	require.Equal(t, 8, r.Serial)
	require.Equal(t, 32, r.Active.N)
	require.Equal(t, 32, r.Work.N)
	require.Equal(t, int64(96), r.Reserved)
	require.Equal(t, int64(64), r.Consumed)
	require.Equal(t, int64(32), r.Refunded)
	require.Equal(t, 32, r.Results["succeeded"])
	require.Equal(t, int64(5), *r.Paths[0].ParallelLowerUS)
	require.Equal(t, int64(15), *r.Paths[0].ParallelUpperUS)
	require.Equal(t, int64(0), *r.Paths[0].SerialUpperUS)
	for i := range groups {
		groups[i].Slots[1].Actor = 2
	}
	r = parallelEvidence(groups)
	require.Equal(t, "pass", r.Status, r.Reasons)
	require.Equal(t, 2, r.Actors)
	require.Equal(t, 2, r.Instances)
}

func TestNextMetricsParallelMissingUncertainAndWaiting(t *testing.T) {
	for _, tc := range []struct {
		name   string
		edit   func([]executionGroup)
		status string
	}{
		{"missing one transmission", func(g []executionGroup) { g[1].Transport = "" }, "unknown"},
		{"wrong workload", func(g []executionGroup) { g[1].Workload = 2 }, "unknown"},
		{"double count", func(g []executionGroup) { g[1].ID = g[0].ID }, "unknown"},
		{"same instance", func(g []executionGroup) { g[1].Slots[1].Instance = 1 }, "unknown"},
		{"no reconnect", func(g []executionGroup) { g[0].Reconnected = false }, "unknown"},
		{"revocation missing", func(g []executionGroup) { g[0].Revoked = false }, "unknown"},
		{"missing clock", func(g []executionGroup) { g[1].Slots[1].Spans[1].ErrorUS = nil }, "unknown"},
		{"uncomparable", func(g []executionGroup) { g[0].Slots[0].Comparable = false }, "unknown"},
		{"negative span", func(g []executionGroup) { g[0].Slots[1].Spans[1].EndUS = 100 }, "unknown"},
		{"limits straddle zero", func(g []executionGroup) { g[1].Slots[1].Spans[1].StartUS = 145 }, "unknown"},
		{"serial may overlap", func(g []executionGroup) { g[0].Slots[1].Spans[1].StartUS = 154; g[0].Slots[1].Spans[0].EndUS = 154 }, "unknown"},
		{"only barrier", func(g []executionGroup) { g[1].Slots[1].Spans[1].Kind = "barrier" }, "unknown"},
		{"attempt reused", func(g []executionGroup) { g[1].Slots[1].Attempt = g[0].Slots[1].Attempt }, "unknown"},
		{"serial observed overlap", func(g []executionGroup) { g[0].Slots[1].Spans[1].StartUS = 140; g[0].Slots[1].Spans[0].EndUS = 140 }, "fail"},
		{"workspace absent", func(g []executionGroup) { g[3].Mode = "isolated" }, "unknown"},
		{"missing budget", func(g []executionGroup) { g[0].Slots[1].Refunded = nil }, "unknown"},
		{"double refund", func(g []executionGroup) { g[1].Slots[1].Refunded = nextPtr(int64(1)) }, "fail"},
		{"failed result", func(g []executionGroup) { g[0].Slots[1].State = "failed" }, "fail"},
		{"gap in actual work", func(g []executionGroup) {
			g[1].Slots[0].Spans = []workSpan{
				{Kind: "work", StartUS: 50, EndUS: 90, ErrorUS: nextPtr(int64(1))},
				{Kind: "wait", StartUS: 90, EndUS: 195},
				{Kind: "work", StartUS: 195, EndUS: 200, ErrorUS: nextPtr(int64(1))}}
		}, "fail"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			groups := nextParallelSamples()
			tc.edit(groups)
			r := parallelEvidence(groups)
			require.Equal(t, tc.status, r.Status, r.Reasons)
		})
	}
	require.Equal(t, "unknown", parallelEvidence(nil).Status)
	require.Equal(t, "unknown", parallelEvidence(nextParallelSamples()[:15]).Status)
}
