package workmetrics

import "time"

const window = 14 * 24 * time.Hour

type Outcomes struct {
	Accepted     int `json:"accepted"`
	UserCanceled int `json:"user_canceled"`
	SystemClosed int `json:"system_closed"`
	Frozen       int `json:"frozen"`
	Open         int `json:"open"`
}

type FirstVersion struct {
	All              Ratio `json:"all"`
	Decided          Ratio `json:"decided"`
	ChangesRequested int   `json:"changes_requested"`
	Withdrawn        int   `json:"withdrawn"`
	OtherVoid        int   `json:"other_void"`
	Pending          int   `json:"pending"`
}

type Participation struct {
	One               int         `json:"one"`
	Two               int         `json:"two"`
	Three             int         `json:"three"`
	More              int         `json:"more"`
	Unknown           int         `json:"unknown"`
	OwnerReviews      int         `json:"owner_reviews"`
	SelfLed           int         `json:"self_led"`
	ChangedLead       int         `json:"changed_lead"`
	ChangedReviewer   int         `json:"changed_reviewer"`
	AuthorizedAuthors map[int]int `json:"authorized_authors"`
}

type Waits struct {
	Lead              Wait             `json:"external_lead"`
	SelfZero          int              `json:"self_zero"`
	Submission        Wait             `json:"submission"`
	Decision          Wait             `json:"decision"`
	Resubmission      Wait             `json:"resubmission"`
	Actions           map[string]*Wait `json:"actions"`
	ActionUnavailable int              `json:"action_unavailable_items"`
}

type Handoffs struct {
	Accepted        Ratio `json:"accepted"`
	Delivered       Ratio `json:"delivered"`
	AfterTransition Ratio `json:"after_transition"`
	Immature        Age   `json:"immature"`
	Removed         int   `json:"emergency_removed"`
	Initial         int   `json:"initial"`
	Vacancies       int   `json:"vacancies"`
	SelfLed         int   `json:"self_led"`
	IncompleteItems int   `json:"incomplete_items"`
}

type Summary struct {
	Accepted14    Ratio         `json:"accepted_14d"`
	Immature      Age           `json:"immature"`
	NeverLed      int           `json:"never_led"`
	Outcomes      Outcomes      `json:"outcomes"`
	First         FirstVersion  `json:"first_version"`
	Participation Participation `json:"participation"`
	Waits         Waits         `json:"waits"`
	Handoffs      Handoffs      `json:"handoffs"`
	B1            B1            `json:"b1"`
}

type deliveryFact struct {
	Version int
	At      time.Time
	Closed  *time.Time
	Result  string
	Authors int
}

type offerFact struct {
	Kind      string
	Issued    time.Time
	Accepted  *time.Time
	Delivered *time.Time
}

type actionFact struct {
	Kind    string
	Samples []int64
	Omitted int
	Since   *time.Time
}

type itemFact struct {
	Published                                             time.Time
	Closure                                               string
	Closed, Frozen, Lead                                  *time.Time
	People, Authors, Removed                              int
	Parent                                                bool
	Self, OwnerReviews, ChangedLead, ChangedReviewer      bool
	AuthorUnavailable, ActionUnavailable, OfferIncomplete bool
	Deliveries                                            []deliveryFact
	Offers                                                []offerFact
	Actions                                               []actionFact
}

func within(t *time.Time, from, until time.Time) bool {
	return t != nil && !t.Before(from) && t.Before(until)
}

func (i itemFact) terminal(end time.Time) string {
	if within(i.Closed, i.Published, end) {
		switch i.Closure {
		case "accepted":
			return "accepted"
		case "canceled":
			return "user_canceled"
		case "governance_closed", "owner_lost":
			return "system_closed"
		}
	}
	return ""
}

func (d deliveryFact) result(until time.Time) string {
	if within(d.Closed, d.At, until) {
		return d.Result
	}
	return ""
}

func (f *FirstVersion) record(result string) {
	f.All.Denominator++
	switch result {
	case "accepted":
		f.All.Numerator++
	case "changes_requested":
		f.ChangesRequested++
	case "withdrawn":
		f.Withdrawn++
	case "void":
		f.OtherVoid++
	default:
		f.Pending++
	}
}

func (h *Handoffs) add(i itemFact, at time.Time) {
	h.Removed += i.Removed
	if i.Self {
		h.SelfLed++
	}
	if i.OfferIncomplete {
		h.IncompleteItems++
	}
	for _, o := range i.Offers {
		if !within(&o.Issued, i.Published, at) {
			continue
		}
		switch o.Kind {
		case "vacancy":
			h.Vacancies++
		case "initial":
			h.Initial++
		case "replacement":
			end := o.Issued.Add(window)
			if end.After(at) {
				h.Immature.observe(at.Sub(o.Issued).Seconds())
				continue
			}
			h.Accepted.Denominator++
			if within(o.Accepted, o.Issued, end) {
				h.Accepted.Numerator++
				if within(o.Delivered, *o.Accepted, end) {
					h.Delivered.Numerator++
				}
			}
		}
	}
}

func (p *Participation) add(i itemFact) {
	switch i.People {
	case 0:
		p.Unknown++
	case 1:
		p.One++
	case 2:
		p.Two++
	case 3:
		p.Three++
	default:
		p.More++
	}
	if i.Self {
		p.SelfLed++
	}
	if i.OwnerReviews {
		p.OwnerReviews++
	}
	if i.ChangedLead {
		p.ChangedLead++
	}
	if i.ChangedReviewer {
		p.ChangedReviewer++
	}
	if !i.AuthorUnavailable {
		p.AuthorizedAuthors[i.Authors]++
	}
}

func (w *Waits) actions(i itemFact, at time.Time) {
	if i.ActionUnavailable {
		w.ActionUnavailable++
	}
	for _, a := range i.Actions {
		wait := w.Actions[a.Kind]
		if wait == nil {
			wait = &Wait{}
			w.Actions[a.Kind] = wait
		}
		wait.samples = append(wait.samples, a.Samples...)
		wait.omitted += a.Omitted
		if a.Since != nil && !a.Since.After(at) {
			wait.Open.observe(at.Sub(*a.Since).Seconds())
		}
	}
}

func newSummary() Summary {
	return Summary{
		Participation: Participation{AuthorizedAuthors: map[int]int{}},
		Waits:         Waits{Actions: map[string]*Wait{}},
		B1:            B1{Status: "no_samples", ExecutionSource: "no_authorized_intervals"},
	}
}

func (s *Summary) add(i itemFact, at time.Time) {
	if i.Published.IsZero() || !i.Published.Before(at) {
		return
	}
	s.Handoffs.add(i, at)
	s.Waits.actions(i, at)
	if i.AuthorUnavailable {
		s.B1.UnavailableItems++
	} else if i.Parent || i.Authors > 0 {
		for _, d := range i.Deliveries {
			if within(&d.At, i.Published, at) {
				s.B1.version(d.Authors, d.result(at) == "accepted")
			}
		}
	}
	end := i.Published.Add(window)
	if end.After(at) {
		s.Immature.observe(at.Sub(i.Published).Seconds())
		return
	}
	s.Accepted14.Denominator++
	switch i.terminal(end) {
	case "accepted":
		s.Outcomes.Accepted++
	case "user_canceled":
		s.Outcomes.UserCanceled++
	case "system_closed":
		s.Outcomes.SystemClosed++
	default:
		if within(i.Frozen, i.Published, end) {
			s.Outcomes.Frozen++
		} else {
			s.Outcomes.Open++
		}
	}
	if !within(i.Lead, i.Published, end) {
		s.NeverLed++
	}
	s.Participation.add(i)
	reason := i.terminal(at)
	if i.Self && i.Lead != nil && i.Published.Equal(*i.Lead) {
		s.Waits.SelfZero++
	} else {
		s.Waits.Lead.record(i.Published, i.Lead, reason, at)
	}
	var first, changes *time.Time
	for _, d := range i.Deliveries {
		if !within(&d.At, i.Published, at) {
			continue
		}
		if d.Version == 1 {
			first = &d.At
			if d.At.Before(end) {
				s.First.record(d.result(end))
			}
		}
		if changes != nil {
			s.Waits.Resubmission.record(*changes, &d.At, reason, at)
			changes = nil
		}
		result := d.result(at)
		switch result {
		case "changes_requested", "accepted":
			s.Waits.Decision.record(d.At, d.Closed, "", at)
			if result == "changes_requested" {
				changes = d.Closed
			}
		case "withdrawn", "void":
			s.Waits.Decision.record(d.At, nil, result, at)
		default:
			s.Waits.Decision.record(d.At, nil, reason, at)
		}
	}
	if changes != nil {
		s.Waits.Resubmission.record(*changes, nil, reason, at)
	}
	if within(i.Lead, i.Published, at) {
		s.Waits.Submission.record(*i.Lead, first, reason, at)
	}
}

func (s *Summary) finish() {
	s.Accepted14 = ratio(s.Outcomes.Accepted, s.Accepted14.Denominator)
	f := &s.First
	f.All = ratio(f.All.Numerator, f.All.Denominator)
	f.Decided = ratio(f.All.Numerator, f.All.Numerator+f.ChangesRequested)
	h := &s.Handoffs
	h.Accepted = ratio(h.Accepted.Numerator, h.Accepted.Denominator)
	h.Delivered = ratio(h.Delivered.Numerator, h.Accepted.Denominator)
	h.AfterTransition = ratio(h.Delivered.Numerator, h.Accepted.Numerator)
	if h.IncompleteItems > 0 {
		for _, r := range []*Ratio{&h.Accepted, &h.Delivered, &h.AfterTransition} {
			if r.Denominator > 0 {
				r.Status = "partial"
			}
		}
	}
	s.Waits.Lead.finish()
	s.Waits.Submission.finish()
	s.Waits.Decision.finish()
	s.Waits.Resubmission.finish()
	for _, w := range s.Waits.Actions {
		w.finish()
	}
	if s.B1.UnavailableItems > 0 {
		s.B1.Status = "partial"
	}
}

func summarize(rows []itemFact, at time.Time) Summary {
	s := newSummary()
	for _, i := range rows {
		s.add(i, at)
	}
	s.finish()
	return s
}
