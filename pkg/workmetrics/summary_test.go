package workmetrics

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func checkFraction(t *testing.T, got Ratio, num, den int) {
	t.Helper()
	require.Equal(t, num, got.Numerator)
	require.Equal(t, den, got.Denominator)
	if den == 0 {
		require.Equal(t, "no_samples", got.Status)
	} else {
		require.Equal(t, "observed", got.Status)
	}
}

func TestV3FixedExamples(t *testing.T) {
	got := Examples()
	s := got.Fixed
	checkFraction(t, s.Accepted14, 2, 5)
	require.Equal(t, 1, s.Immature.Count)
	require.Equal(t, 13.0*86400, *s.Immature.OldestSeconds)
	require.Equal(t, 2, s.NeverLed)
	require.Equal(t, Outcomes{Accepted: 2, UserCanceled: 1, Frozen: 1, Open: 1}, s.Outcomes)
	checkFraction(t, s.First.All, 1, 3)
	checkFraction(t, s.First.Decided, 1, 2)
	require.Equal(t, 1, s.First.ChangesRequested)
	require.Equal(t, 1, s.First.Withdrawn)
	require.Zero(t, s.First.OtherVoid)
	require.Zero(t, s.First.Pending)
	require.Equal(t, 2, s.Waits.Lead.Completed.N)
	require.Equal(t, 86400.0, *s.Waits.Lead.Completed.MedianSeconds)
	require.Equal(t, 259200.0, *s.Waits.Lead.Completed.P90Seconds)
	require.Equal(t, 1, s.Waits.SelfZero)
	require.Equal(t, 1, s.Waits.Lead.Open.Count)
	require.Equal(t, 1, s.Waits.Lead.Terminated["user_canceled"])
	require.Equal(t, 3, s.Waits.Submission.Completed.N)
	require.Equal(t, 3, s.Waits.Decision.Completed.N)
	require.Equal(t, 1, s.Waits.Decision.Terminated["withdrawn"])
	require.Equal(t, 1, s.Waits.Resubmission.Completed.N)
	require.Equal(t, 172800.0, *s.Waits.Resubmission.Completed.MedianSeconds)
	checkFraction(t, got.Boundary.Accepted14, 1, 5)
	checkFraction(t, got.Boundary.First.Decided, 0, 1)
	require.Equal(t, 1, got.Boundary.First.Pending)
	checkFraction(t, got.Handoffs.Accepted, 2, 3)
	checkFraction(t, got.Handoffs.Delivered, 1, 3)
	checkFraction(t, got.Handoffs.AfterTransition, 1, 2)
	require.Equal(t, 1, got.Overlap.Executions.Overlap)
	require.Equal(t, 1, got.Overlap.Executions.AcceptedParallel)
	require.Zero(t, got.Touching.Executions.Overlap)
	require.Equal(t, 1, got.Touching.Executions.Serial)
}

func TestCohortMaturityAndExactWindowEnd(t *testing.T) {
	p := time.Date(2026, 3, 1, 0, 0, 0, 0, time.FixedZone("plus8", 8*3600))
	end := p.Add(336 * time.Hour)
	early := end.Add(-time.Microsecond)
	lead := p.Add(24 * time.Hour)
	next := end.Add(time.Hour)
	rows := []itemFact{
		{Published: p, People: 2, Lead: &p, Closed: &early, Closure: "accepted", Deliveries: []deliveryFact{{Version: 1, At: p, Closed: &early, Result: "accepted"}}},
		{Published: p, People: 3, Lead: &lead, Closed: &end, Closure: "accepted", Deliveries: []deliveryFact{{Version: 1, At: lead, Closed: &end, Result: "accepted"}}},
		{Published: p, People: 4, Lead: &end, Closed: &next, Closure: "accepted", Deliveries: []deliveryFact{{Version: 1, At: end, Closed: &next, Result: "accepted"}}},
		{Published: p, People: 1, Closed: &early, Closure: "governance_closed"},
		{Published: p, People: 1, Frozen: &lead, Closed: &next, Closure: "owner_lost"},
		{Published: p, People: 1, Frozen: &end},
		{Published: p, People: 2, Lead: &lead, Deliveries: []deliveryFact{{Version: 1, At: lead, Closed: &early, Result: "void"}}},
		{Published: p.Add(time.Microsecond), People: 1},
		{Published: next, People: 1},
		{},
	}
	s := summarize(rows, end)
	checkFraction(t, s.Accepted14, 1, 7)
	require.Equal(t, 1, s.Immature.Count)
	require.Equal(t, Outcomes{Accepted: 1, SystemClosed: 1, Frozen: 1, Open: 4}, s.Outcomes)
	require.Equal(t, 4, s.NeverLed)
	checkFraction(t, s.First.All, 1, 3)
	checkFraction(t, s.First.Decided, 1, 1)
	require.Equal(t, 1, s.First.Pending)
	require.Equal(t, 1, s.First.OtherVoid)
	require.Equal(t, 1, s.Waits.Decision.Terminated["void"])
	require.Equal(t, 0.0, *s.Waits.Submission.Completed.MedianSeconds)
	require.Equal(t, 1, s.Participation.More)
}

func TestEmptyAndIncompleteObservations(t *testing.T) {
	s := summarize(nil, time.Now())
	checkFraction(t, s.Accepted14, 0, 0)
	checkFraction(t, s.First.All, 0, 0)
	checkFraction(t, s.First.Decided, 0, 0)
	checkFraction(t, s.Handoffs.Accepted, 0, 0)
	checkFraction(t, s.Handoffs.AfterTransition, 0, 0)
	require.Equal(t, "no_samples", s.Waits.Lead.Completed.Status)
	require.Nil(t, s.Waits.Lead.Completed.MedianSeconds)
	require.Nil(t, s.Waits.Lead.Completed.P90Seconds)
	require.Nil(t, s.Waits.Lead.Open.OldestSeconds)
	require.Nil(t, s.B1.Executions)
	p := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	a := p.Add(time.Hour)
	stamp := p.Add(20 * 24 * time.Hour)
	later := stamp.Add(time.Hour)
	s = summarize([]itemFact{
		{Published: p, Lead: &a, People: 2},
		{Published: p, Lead: &a, People: 2, Deliveries: []deliveryFact{{Version: 1, At: a, Closed: &later, Result: "accepted"}}},
		{Published: p, Lead: &a, People: 3, Deliveries: []deliveryFact{{Version: 1, At: a, Closed: &a, Result: "changes_requested"}}},
	}, stamp)
	for _, w := range []Wait{s.Waits.Submission, s.Waits.Decision, s.Waits.Resubmission} {
		require.Equal(t, 1, w.Open.Count)
		require.Equal(t, stamp.Sub(a).Seconds(), *w.Open.OldestSeconds)
	}
	require.Equal(t, 1, s.First.Pending)
	checkFraction(t, s.First.Decided, 0, 1)
}

func TestNearestRankAndOverflow(t *testing.T) {
	d := distribution([]int64{5, 2, 3, 10, 4, 6, 9, 7, 1, 8}, 0)
	require.Equal(t, 10, d.N)
	require.Equal(t, 0.000005, *d.MedianSeconds)
	require.Equal(t, 0.000009, *d.P90Seconds)
	capped := distribution([]int64{1, 2}, 3)
	require.Equal(t, "partial", capped.Status)
	require.Equal(t, 5, capped.N)
	require.Equal(t, 3, capped.Omitted)
	require.Nil(t, capped.MedianSeconds)
	require.Nil(t, capped.P90Seconds)
}

func TestHandoffsKeepEachInviteWindowAndExactTerm(t *testing.T) {
	p := time.Date(2026, 2, 2, 0, 0, 0, 0, time.UTC)
	issue := p.Add(16 * 24 * time.Hour)
	end := issue.Add(14 * 24 * time.Hour)
	future := issue.Add(time.Microsecond)
	start := issue.Add(2 * time.Hour)
	early := end.Add(-time.Microsecond)
	got := summarize([]itemFact{{Published: p, People: 4, Lead: &p, Removed: 2, Offers: []offerFact{
		{Kind: "replacement", Issued: issue},
		{Kind: "replacement", Issued: issue, Accepted: &start, Delivered: &end},
		{Kind: "replacement", Issued: issue, Accepted: &start, Delivered: &early},
		{Kind: "replacement", Issued: future, Accepted: &start, Delivered: &early},
		{Kind: "vacancy", Issued: issue, Accepted: &start, Delivered: &early},
		{Kind: "initial", Issued: issue, Accepted: &start, Delivered: &early},
	}}}, end).Handoffs
	checkFraction(t, got.Accepted, 2, 3)
	checkFraction(t, got.Delivered, 1, 3)
	checkFraction(t, got.AfterTransition, 1, 2)
	require.Equal(t, 1, got.Immature.Count)
	require.Equal(t, 1, got.Vacancies)
	require.Equal(t, 1, got.Initial)
	require.Equal(t, 2, got.Removed)
}

func TestCoverageAndActionsStayIndependent(t *testing.T) {
	p := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
	at := p.Add(17 * 24 * time.Hour)
	start := at.Add(-10 * time.Second)
	s := summarize([]itemFact{
		{Published: p, People: 3, Authors: 2, Lead: &p, Self: true, OwnerReviews: true, ChangedLead: true, ChangedReviewer: true, Deliveries: []deliveryFact{
			{Version: 1, At: p, Closed: &p, Result: "changes_requested", Authors: 2}, {Version: 2, At: p, Closed: &p, Result: "accepted", Authors: 1},
		}, Actions: []actionFact{{Kind: "review", Samples: []int64{1000000, 3000000}}, {Kind: "review", Since: &start}}},
		{Published: p, People: 2, AuthorUnavailable: true, ActionUnavailable: true, OfferIncomplete: true, Deliveries: []deliveryFact{{Version: 1, At: p, Closed: &p, Result: "accepted"}}},
		{Published: start, People: 1, Actions: []actionFact{{Kind: "answer", Since: &start}}},
	}, at)
	require.Equal(t, 1, s.Participation.OwnerReviews)
	require.Equal(t, 1, s.Participation.ChangedLead)
	require.Equal(t, 1, s.Participation.ChangedReviewer)
	require.Equal(t, 1, s.Participation.AuthorizedAuthors[2])
	require.Equal(t, 1, s.Waits.SelfZero)
	require.Equal(t, 1, s.Waits.ActionUnavailable)
	require.Equal(t, 1, s.Handoffs.IncompleteItems)
	require.Equal(t, 1, s.Waits.Actions["answer"].Open.Count)
	require.Equal(t, 10.0, *s.Waits.Actions["review"].Open.OldestSeconds)
	require.Equal(t, 1.0, *s.Waits.Actions["review"].Completed.MedianSeconds)
	require.Equal(t, 3.0, *s.Waits.Actions["review"].Completed.P90Seconds)
	require.Equal(t, 1, s.B1.UnavailableItems)
	require.Equal(t, "partial", s.B1.Status)
	require.Equal(t, 2, s.B1.Versions)
	require.Equal(t, 1, s.B1.Accepted)
	require.Equal(t, 1, s.B1.TwoAuthors)
	require.Zero(t, s.B1.AcceptedWithTwoAuthors)
	require.Nil(t, s.B1.Executions)
}

func TestParentVersionCoverageIsIndependentOfMaturity(t *testing.T) {
	p := time.Date(2026, 5, 7, 0, 0, 0, 0, time.UTC)
	at := p.Add(30 * 24 * time.Hour)
	recent := at.Add(-24 * time.Hour)
	rows := []itemFact{
		{Published: p, People: 2, Lead: &p, Deliveries: []deliveryFact{{Version: 1, At: p, Closed: &p, Result: "accepted"}}},
		{Published: recent, People: 3, Lead: &recent, Authors: 2, Deliveries: []deliveryFact{{Version: 1, At: recent, Closed: &recent, Result: "accepted", Authors: 2}}},
	}
	got := summarize(rows, at)
	require.Equal(t, 1, got.Immature.Count)
	require.Equal(t, 1, got.B1.Versions)
	require.Equal(t, 1, got.B1.AcceptedWithTwoAuthors)
	require.Equal(t, 1, got.B1.TwoAuthors)
	require.Equal(t, 1, got.B1.Accepted)
	checkFraction(t, got.Accepted14, 0, 1)
}

func TestHandoffRetainedOnlyNeverClaimsCompleteDenominator(t *testing.T) {
	p := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	later := p.Add(time.Hour)
	h := summarize([]itemFact{{
		Published: p, People: 4, OfferIncomplete: true, Offers: []offerFact{{Kind: "replacement", Issued: p, Accepted: &later, Delivered: &later}},
	}}, p.Add(45*24*time.Hour)).Handoffs
	require.Equal(t, 1, h.IncompleteItems)
	for _, r := range []Ratio{h.Accepted, h.Delivered, h.AfterTransition} {
		require.Equal(t, 1, r.Numerator)
		require.Equal(t, 1, r.Denominator)
		require.Equal(t, "partial", r.Status)
	}
}

func TestFixedHandoffCohortUsesReportedInstant(t *testing.T) {
	report := Examples()
	invitations := fixedHandoffCohort()
	require.Equal(t, report.Handoffs, summarize(invitations, report.AsOf).Handoffs)
	previous := summarize(invitations, report.AsOf.Add(-time.Microsecond)).Handoffs
	checkFraction(t, previous.Accepted, 1, 2)
	checkFraction(t, previous.Delivered, 1, 2)
	checkFraction(t, previous.AfterTransition, 1, 1)
	require.Equal(t, 1, previous.Immature.Count)
	require.Equal(t, (window - time.Microsecond).Seconds(), *previous.Immature.OldestSeconds)
}
