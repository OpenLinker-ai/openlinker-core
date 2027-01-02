package workmetrics

import "time"

type FixedExamples struct {
	Source   string    `json:"source"`
	AsOf     time.Time `json:"as_of"`
	Fixed    Summary   `json:"fixed"`
	Boundary Summary   `json:"boundary"`
	Handoffs Handoffs  `json:"handoffs"`
	Overlap  B1        `json:"overlap"`
	Touching B1        `json:"touching"`
}

func fixedDay(n int) *time.Time {
	t := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(n) * 24 * time.Hour)
	return &t
}

func fixedHandoffCohort() []itemFact {
	return []itemFact{{Published: *fixedDay(-4), Lead: fixedDay(-4), Offers: []offerFact{
		{Kind: "replacement", Issued: *fixedDay(-3)},
		{Kind: "replacement", Issued: *fixedDay(-2), Accepted: fixedDay(-1), Delivered: fixedDay(0)},
		{Kind: "replacement", Issued: *fixedDay(1), Accepted: fixedDay(2)},
	}}}
}

func Examples() FixedExamples {
	day := fixedDay
	p := *day(0)
	at := *day(15)
	rows := []itemFact{
		{Published: p, People: 3, Lead: day(1), Closure: "accepted", Closed: day(3), Deliveries: []deliveryFact{
			{Version: 1, At: *day(2), Closed: day(3), Result: "accepted"},
		}},
		{Published: p, People: 2, Self: true, Lead: day(0), Closure: "accepted", Closed: day(5), Deliveries: []deliveryFact{
			{Version: 1, At: *day(1), Closed: day(2), Result: "changes_requested"},
			{Version: 2, At: *day(4), Closed: day(5), Result: "accepted"},
		}},
		{Published: p, People: 1, Closure: "canceled", Closed: day(4)},
		{Published: p, People: 3, Lead: day(3), Deliveries: []deliveryFact{
			{Version: 1, At: *day(4), Closed: day(5), Result: "withdrawn"},
		}},
		{Published: *day(1), People: 1, Frozen: day(8)},
		{Published: *day(2), People: 3, Lead: day(4), Closure: "accepted", Closed: day(6), Deliveries: []deliveryFact{
			{Version: 1, At: *day(5), Closed: day(6), Result: "accepted"},
		}},
	}
	fixed := summarize(rows, at)
	rows[0].Closed = day(14)
	rows[0].Deliveries[0].Closed = day(14)
	boundary := summarize(rows, at)
	h := summarize(fixedHandoffCohort(), at)
	parallel := func(start int) B1 {
		accepted := true
		b := B1{ExecutionSource: "synthetic_intervals"}
		v := versionEvidence{Authors: []uint16{1, 2}, Accepted: &accepted, Executions: []execution{
			{Actor: 1, Instance: 1, Start: *day(1), Finish: *day(4)},
			{Actor: 2, Instance: 2, Start: *day(start), Finish: *day(6)},
		}}
		if err := b.measure(v, at, map[uint16]execution{}); err != nil {
			panic(err)
		}
		return b
	}
	return FixedExamples{Source: "fixed_synthetic", AsOf: at, Fixed: fixed, Boundary: boundary, Handoffs: h.Handoffs, Overlap: parallel(3), Touching: parallel(4)}
}
