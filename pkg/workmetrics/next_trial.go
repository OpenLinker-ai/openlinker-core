package workmetrics

import (
	"cmp"
	"io"
	"math"
	"slices"
	"time"
)

type trialDocument struct {
	Schema       int              `json:"schema"`
	Source       string           `json:"source"`
	Profile      string           `json:"profile"`
	AsOf         time.Time        `json:"as_of"`
	Trial        trialInput       `json:"trial"`
	Observations observationInput `json:"observations"`
}

type trialInput struct {
	From            time.Time     `json:"from"`
	Until           time.Time     `json:"until"`
	Class           uint64        `json:"class"`
	Cycle           bool          `json:"cycle"`
	Stable          bool          `json:"stable"`
	Covered         bool          `json:"covered"`
	CostsCovered    bool          `json:"costs_covered"`
	Tracking        bool          `json:"tracking,omitempty"`
	ExpectedItems   int           `json:"expected_items"`
	ExpectedEffects int           `json:"expected_effects"`
	Items           []trialItem   `json:"items"`
	Effects         []trialEffect `json:"effects"`
}

type trialItem struct {
	ID      uint64    `json:"id"`
	Class   uint64    `json:"class"`
	Opened  time.Time `json:"opened"`
	Until   time.Time `json:"until"`
	Cohort  string    `json:"cohort"`
	Rebuild string    `json:"rebuild"`
}

type trialEffect struct {
	ID          uint64    `json:"id"`
	Generation  uint64    `json:"generation"`
	Item        uint64    `json:"item"`
	Kind        string    `json:"kind"`
	Effect      string    `json:"effect,omitempty"`
	ActorCohort string    `json:"actor_cohort,omitempty"`
	Role        string    `json:"role,omitempty"`
	Entry       string    `json:"entry,omitempty"`
	At          time.Time `json:"at,omitzero"`
	Since       time.Time `json:"since,omitzero"`
	Version     uint64    `json:"version,omitempty"`
	Fee         int64     `json:"fee,omitempty"`
}

type TrialReport struct {
	verdict
	Source         string        `json:"source"`
	Pilot          TrialGroup    `json:"pilot"`
	Control        TrialGroup    `json:"control"`
	ItemCoverage   Ratio         `json:"item_coverage"`
	EffectCoverage Ratio         `json:"effect_coverage"`
	Replays        int           `json:"replays"`
	Tracking       int           `json:"tracking"`
	Required       int           `json:"required"`
	Reference      string        `json:"median_improvement_20_percent"`
	Observations   *Observations `json:"observations,omitempty"`
}

type TrialGroup struct {
	Items           int            `json:"items"`
	Actions         int            `json:"actions"`
	CrossGroup      int            `json:"cross_group_actions"`
	CrossDay        int            `json:"cross_day"`
	UnknownRebuilds int            `json:"unknown_rebuilds"`
	Handling        Timing         `json:"handling"`
	Pending         Age            `json:"pending"`
	ByActor         []ActorGroup   `json:"by_actor"`
	Outcomes        map[string]int `json:"outcome_items"`
	Events          map[string]int `json:"events"`
	PerItem         CostReport     `json:"per_item"`
	PerAccepted     CostReport     `json:"per_accepted_version"`
	delays          []float64
	strata          map[actorKey]*ActorGroup
}

type ActorGroup struct {
	Cohort   string `json:"cohort"`
	Role     string `json:"role"`
	Entry    string `json:"entry"`
	CrossDay int    `json:"cross_day"`
	Handling Timing `json:"handling"`
	Pending  Age    `json:"pending"`
	delays   []float64
}

type actorKey struct{ cohort, role, entry string }
type itemVersion struct{ item, version uint64 }

type Costs struct {
	Admissions  int `json:"admissions"`
	Starts      int `json:"starts"`
	Fees        int `json:"fees"`
	Permissions int `json:"permissions"`
}

type CostReport struct {
	Admissions   Ratio   `json:"admissions"`
	Starts       Ratio   `json:"starts"`
	Fees         Ratio   `json:"fees"`
	Permissions  Ratio   `json:"permissions"`
	Distribution []Costs `json:"distribution"`
}

func (r *CostReport) add(c Costs) bool {
	n := r.Admissions.Denominator + 1
	if c.Fees > math.MaxInt-r.Fees.Numerator {
		return false
	}
	r.Admissions = ratio(r.Admissions.Numerator+c.Admissions, n)
	r.Starts = ratio(r.Starts.Numerator+c.Starts, n)
	r.Fees = ratio(r.Fees.Numerator+c.Fees, n)
	r.Permissions = ratio(r.Permissions.Numerator+c.Permissions, n)
	r.Distribution = append(r.Distribution, c)
	return true
}

func (c *Costs) record(f trialEffect) bool {
	switch f.Kind {
	case "admission":
		c.Admissions++
	case "start":
		c.Starts++
	case "permission":
		c.Permissions++
	case "fee":
		if f.Fee < 0 || f.Fee > int64(math.MaxInt-c.Fees) {
			return false
		}
		c.Fees += int(f.Fee)
	}
	return true
}

func (r *CostReport) finish() {
	if r.Admissions.Denominator == 0 {
		r.Admissions = ratio(0, 0)
		r.Starts = r.Admissions
		r.Fees = r.Admissions
		r.Permissions = r.Admissions
		r.Distribution = []Costs{}
		return
	}
	slices.SortFunc(r.Distribution, func(a, b Costs) int {
		return cmp.Or(cmp.Compare(a.Admissions, b.Admissions), cmp.Compare(a.Starts, b.Starts), cmp.Compare(a.Fees, b.Fees), cmp.Compare(a.Permissions, b.Permissions))
	})
}

func newTrialGroup() TrialGroup {
	return TrialGroup{Events: map[string]int{}, Outcomes: map[string]int{}, strata: map[actorKey]*ActorGroup{}}
}

func (g *TrialGroup) handling(f trialEffect, opened, until time.Time) bool {
	if f.ActorCohort != "pilot" && f.ActorCohort != "control" || !slices.Contains([]string{"owner", "lead", "reviewer", "candidate", "operator", "approver", "author", "member"}, f.Role) ||
		!slices.Contains([]string{"hosted", "self", "standard", "next"}, f.Entry) || !validInstant(f.Since) || f.Since.Before(opened) || !f.Since.Before(until) || f.Since.Nanosecond()%1000 != 0 {
		return false
	}
	if f.Kind == "handled" && (f.At.Before(f.Since) || !slices.Contains([]string{"assigned", "appointed", "offer_accepted", "answered", "answer_checked", "followed_up", "delivered", "revised", "changes_requested", "accepted", "canceled", "decision", "permission_resolved", "reassigned", "verified", "released", "corrected"}, f.Effect)) {
		return false
	}
	key := actorKey{f.ActorCohort, f.Role, f.Entry}
	a := g.strata[key]
	if a == nil {
		a = &ActorGroup{Cohort: f.ActorCohort, Role: f.Role, Entry: f.Entry}
		g.strata[key] = a
	}
	if f.Kind == "pending" {
		age := until.Sub(f.Since).Seconds()
		g.Pending.observe(age)
		a.Pending.observe(age)
		return true
	}
	g.Actions++
	if f.Since.UTC().Truncate(24*time.Hour) != f.At.UTC().Truncate(24*time.Hour) {
		g.CrossDay++
		a.CrossDay++
	}
	ms := float64(f.At.Sub(f.Since).Microseconds()) / 1000
	g.delays = append(g.delays, ms)
	a.delays = append(a.delays, ms)
	return true
}

func (g *TrialGroup) finish() {
	g.Handling = timing(g.delays, 0)
	g.delays = nil
	g.ByActor = []ActorGroup{}
	for _, s := range g.strata {
		s.Handling = timing(s.delays, 0)
		s.delays = nil
		g.ByActor = append(g.ByActor, *s)
	}
	g.strata = nil
	slices.SortFunc(g.ByActor, func(a, b ActorGroup) int {
		return cmp.Or(cmp.Compare(a.Cohort, b.Cohort), cmp.Compare(a.Role, b.Role), cmp.Compare(a.Entry, b.Entry))
	})
	g.PerItem.finish()
	g.PerAccepted.finish()
}

type enrolledItem struct {
	trialItem
	group    *TrialGroup
	costs    Costs
	accepted uint64
	outcomes map[string]bool
}

type trialLedger struct {
	items      map[uint64]*enrolledItem
	versions   map[itemVersion]Costs
	deliveries map[itemVersion]time.Time
}

func (ledger *trialLedger) record(f trialEffect, until time.Time) bool {
	i := ledger.items[f.Item]
	if i == nil || f.ID == 0 || f.Generation == 0 || (f.Kind != "fee" && f.Fee != 0) || (f.Kind != "handled" && f.Effect != "") {
		return false
	}
	if f.Kind == "pending" {
		if !f.At.IsZero() {
			return false
		}
	} else if !validInstant(f.At) || f.At.Before(i.Opened) || !f.At.Before(until) || f.At.Nanosecond()%1000 != 0 {
		return false
	}
	g := i.group
	key := itemVersion{f.Item, f.Version}
	switch f.Kind {
	case "handled", "pending":
		if !g.handling(f, i.Opened, until) {
			return false
		}
		if f.Kind == "handled" && i.Cohort != f.ActorCohort {
			g.CrossGroup++
		}
	case "admission", "start", "permission", "fee":
		a := i.costs
		b := ledger.versions[key]
		if !a.record(f) || !b.record(f) {
			return false
		}
		i.costs = a
		if f.Version != 0 {
			ledger.versions[key] = b
		}
	case "accepted", "delivered", "changes_requested", "canceled", "overdue", "window_reconsent", "recreated_after_exhaustion", "old_execution_pending":
		if f.Kind == "accepted" {
			if f.Version == 0 || i.accepted != 0 || i.outcomes["canceled"] {
				return false
			}
			i.accepted = f.Version
		} else if f.Kind == "delivered" {
			if _, exists := ledger.deliveries[key]; exists || f.Version == 0 {
				return false
			}
			ledger.deliveries[key] = f.At
		} else if f.Kind == "canceled" && i.accepted != 0 {
			return false
		}
		if !i.outcomes[f.Kind] {
			i.outcomes[f.Kind] = true
			g.Outcomes[f.Kind]++
		}
	case "responsibility_changed", "read", "reminder", "retry", "wakeup", "device_accepted", "device_unknown", "rerun", "delivery_corrected":
	default:
		return false
	}
	g.Events[f.Kind]++
	return true
}

func (r *TrialReport) external(in trialInput, profile string, o Observations, ledger trialLedger) {
	matched := map[itemVersion]bool{}
	tracking := profile == "tracking" || in.Tracking
	for _, t := range o.verified {
		if t.Kind == "manual" {
			continue
		}
		i := ledger.items[t.Item]
		if i == nil || t.Verified.At.Before(i.Opened) || !t.Read.At.Before(in.Until) {
			r.assess("unknown", "external_window")
			continue
		}
		if i.Cohort != "pilot" {
			continue
		}
		if t.Kind == "tracking" {
			tracking = true
			r.Tracking++
			continue
		}
		key := itemVersion{t.Item, t.Version}
		delivered, ok := ledger.deliveries[key]
		if t.Delivered && ok && !delivered.Before(t.Verified.At) && !matched[key] {
			r.Required++
			matched[key] = true
		}
	}
	r.check(!tracking || profile == "tracking" || profile == "required", "unknown", "unexpected_tracking")
	r.check(profile == "required" || r.Required == 0, "unknown", "unexpected_execution")
	r.check(!tracking || r.Tracking >= 20, "unknown", "tracking_samples")
	r.check(profile != "required" || r.Required >= 20, "unknown", "execution_deliveries")
}

func measureTrial(in trialInput, asOf time.Time, profile string, obs Observations) TrialReport {
	r := TrialReport{Source: "trial", Pilot: newTrialGroup(), Control: newTrialGroup(), Reference: "unknown"}
	r.assess("pass", "")
	if obs.Status != "" {
		r.Observations = &obs
		r.assess(obs.Status, "observations")
	}
	r.check(validInstant(asOf) && observedAt(in.From, asOf) && validInstant(in.Until) && !in.Until.After(asOf) && in.From.Before(in.Until), "unknown", "trial_window")
	r.check(in.Cycle && in.Stable && in.Covered && in.CostsCovered, "unknown", "trial_coverage")
	ledger := trialLedger{items: map[uint64]*enrolledItem{}, versions: map[itemVersion]Costs{}, deliveries: map[itemVersion]time.Time{}}
	for _, i := range in.Items {
		if i.ID == 0 || i.Class == 0 || i.Class != in.Class || ledger.items[i.ID] != nil || !observedAt(i.Opened, asOf) || i.Opened.Before(in.From) || !i.Opened.Before(in.Until) ||
			!validInstant(i.Until) || !i.Until.After(asOf) || !slices.Contains([]string{"none", "linked", "unknown"}, i.Rebuild) || i.Cohort != "pilot" && i.Cohort != "control" {
			r.assess("unknown", "invalid_enrollment")
			continue
		}
		g := &r.Pilot
		if i.Cohort == "control" {
			g = &r.Control
		}
		g.Items++
		if i.Rebuild == "unknown" {
			g.UnknownRebuilds++
		}
		ledger.items[i.ID] = &enrolledItem{trialItem: i, group: g, outcomes: map[string]bool{}}
	}
	seen := map[actionKey]trialEffect{}
	valid := 0
	for _, e := range in.Effects {
		key := actionKey{e.ID, e.Generation}
		if prior, exists := seen[key]; exists {
			if e == prior {
				r.Replays++
			} else {
				r.assess("unknown", "effect_conflict")
			}
			continue
		}
		seen[key] = e
		if !ledger.record(e, in.Until) {
			r.assess("unknown", "invalid_effect")
			continue
		}
		valid++
	}
	for _, i := range in.Items {
		entry := ledger.items[i.ID]
		if entry == nil || entry.trialItem != i {
			continue
		}
		r.check(entry.group.PerItem.add(entry.costs), "unknown", "invalid_cost")
		if entry.accepted != 0 {
			key := itemVersion{i.ID, entry.accepted}
			_, delivered := ledger.deliveries[key]
			r.check(delivered && entry.group.PerAccepted.add(ledger.versions[key]), "unknown", "accepted_version")
		}
	}
	r.ItemCoverage = ratio(len(ledger.items), max(0, in.ExpectedItems))
	r.EffectCoverage = ratio(valid, max(0, in.ExpectedEffects))
	r.check(in.ExpectedItems > 0 && in.ExpectedItems == len(ledger.items) && in.ExpectedEffects > 0 && in.ExpectedEffects == valid, "unknown", "trial_denominators")
	r.external(in, profile, obs, ledger)
	r.Pilot.finish()
	r.Control.finish()
	r.check(r.Pilot.Items >= 30 && r.Control.Items >= 30 && r.Pilot.Actions >= 100 && r.Control.Actions >= 100, "unknown", "trial_sample")
	if r.Status == "pass" && r.Control.Handling.MedianMS != nil && *r.Control.Handling.MedianMS > 0 && r.Pilot.Handling.MedianMS != nil {
		r.Reference = "not_met"
		if *r.Pilot.Handling.MedianMS*5 <= *r.Control.Handling.MedianMS*4 {
			r.Reference = "met"
		}
	}
	return r
}

func teamProfile(p string) bool {
	switch p {
	case "team", "tracking", "required", "snapshot", "session", "files", "comments", "device":
		return true
	}
	return false
}

func NextTrial(r io.Reader) (TrialReport, error) {
	var doc trialDocument
	if decodeNext(r, &doc, 64<<20) != nil || doc.Schema != 2 || doc.Source != "trial" || !teamProfile(doc.Profile) || !validInstant(doc.AsOf) {
		return TrialReport{}, errNextEvidence
	}
	obs := observeEvidence(doc.Observations, doc.AsOf, true, doc.Profile == "tracking" || doc.Profile == "required")
	return measureTrial(doc.Trial, doc.AsOf, doc.Profile, obs), nil
}
