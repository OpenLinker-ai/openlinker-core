package collaboration

import (
	"fmt"
	"slices"
	"testing"
)

func TestReviewCoverageRequiresOrderedFrozenCriteria(t *testing.T) {
	marks := []string{"met", "unmet", "unchecked"}
	for _, first := range marks {
		for _, second := range marks {
			findings := []any{
				map[string]any{"criterion_id": "K7", "result": first},
				map[string]any{"criterion_id": "K1", "result": second},
			}
			for _, selected := range [][]any{
				{}, {"K7"}, {"K1"}, {"K7", "K1"}, {"K1", "K7"}, {"K7", "K7"}, {"K1", "K1"},
				{"K7", "K1", "foreign"}, {nil}, {true}, {map[string]any{"id": "K7"}}, {"foreign"},
			} {
				full := slices.Equal(selected, []any{"K7", "K1"})
				firstOnly := slices.Equal(selected, []any{"K7"})
				secondOnly := slices.Equal(selected, []any{"K1"})
				accept := full && first == "met" && second == "met"
				change := full || firstOnly && second == "met" || secondOnly && first == "met"
				for kind, want := range map[string]bool{"accepted": accept, "changes_requested": change, "void": false} {
					if got := reviewCoverage(findings, kind, selected); got != want {
						t.Fatalf("%v %v %s %v got %v want %v", first, second, kind, selected, got, want)
					}
				}
			}
		}
	}
	for _, bad := range [][]any{
		{}, {nil}, {"K1"}, {map[string]any{"criterion_id": "K1", "result": "yes"}},
		{map[string]any{"criterion_id": "K1", "result": "met"}, map[string]any{"criterion_id": "K1", "result": "met"}},
	} {
		if reviewCoverage(bad, "changes_requested", []any{"K1"}) || reviewCoverage(bad, "accepted", []any{"K1"}) {
			t.Fatalf("accepted corrupt findings %v", bad)
		}
	}
}

func reviewsTestMembers(count int) []reviewMember {
	var result []reviewMember
	for pos := 1; pos <= count; pos++ {
		result = append(result, reviewMember{
			slot: fmt.Sprintf("R%d", pos), term: fmt.Sprintf("T%d", pos),
			user: fmt.Sprintf("U%d", pos), epoch: 2, version: 1,
		})
	}
	return result
}

func TestReviewUnanimousEveryOrder(t *testing.T) {
	for count := 2; count <= 5; count++ {
		permutations := 0
		var visit func([]reviewMember, int)
		visit = func(members []reviewMember, cast int) {
			if cast == count {
				permutations++
				return
			}
			for n, seat := range members {
				if seat.vote != "" {
					if _, ok := reviewVoteOutcome(members, seat.term, "accepted"); ok {
						t.Fatal("a seat voted twice")
					}
					continue
				}
				if got, ok := reviewVoteOutcome(members, seat.term, "changes_requested"); !ok || got != "changes_requested" {
					t.Fatalf("rejection did not decide: %v %v", got, ok)
				}
				want := "recorded"
				if cast == count-1 {
					want = "accepted"
				}
				if got, ok := reviewVoteOutcome(members, seat.term, "accepted"); !ok || got != want {
					t.Fatalf("unexpected vote %d/%d: %v %v", cast+1, count, got, ok)
				}
				next := slices.Clone(members)
				next[n].vote = "accepted"
				next[n].version = 2
				visit(next, cast+1)
			}
		}
		visit(reviewsTestMembers(count), 0)
		if permutations != []int{0, 0, 2, 6, 24, 120}[count] {
			t.Fatalf("incomplete voter order coverage: %d", permutations)
		}
	}
}

func TestReviewUnanimousRejectsInvalidSeatsAndPriorVerdicts(t *testing.T) {
	for name, mutate := range map[string]func([]reviewMember){
		"repeat user":     func(s []reviewMember) { s[2].user = s[0].user },
		"repeat term":     func(s []reviewMember) { s[2].term = s[0].term },
		"empty term":      func(s []reviewMember) { s[1].term = "" },
		"empty user":      func(s []reviewMember) { s[1].user = "" },
		"missing epoch":   func(s []reviewMember) { s[2].epoch = 0 },
		"repeat slot":     func(s []reviewMember) { s[1].slot = "R3" },
		"wrong slot":      func(s []reviewMember) { s[2].slot = "L" },
		"old vote":        func(s []reviewMember) { s[0].vote = "accepted" },
		"missing vote":    func(s []reviewMember) { s[1].version = 2 },
		"already decided": func(s []reviewMember) { s[0].vote = "changes_requested"; s[0].version = 2 },
		"invalid vote":    func(s []reviewMember) { s[0].vote = "approve"; s[0].version = 2 },
	} {
		t.Run(name, func(t *testing.T) {
			members := reviewsTestMembers(3)
			mutate(members)
			if verdict, ok := reviewVoteOutcome(members, "T3", "accepted"); ok || verdict != "" {
				t.Fatalf("invalid membership accepted: %v %t", verdict, ok)
			}
		})
	}
	for _, n := range []int{0, 1, 6} {
		if _, ok := reviewVoteOutcome(reviewsTestMembers(n), "T1", "accepted"); ok {
			t.Errorf("allowed %d seats", n)
		}
	}
	for _, bad := range [][2]string{{"foreign", "accepted"}, {"", "changes_requested"}, {"T2", "void"}, {"T1", "recorded"}} {
		if _, ok := reviewVoteOutcome(reviewsTestMembers(3), bad[0], bad[1]); ok {
			t.Fatalf("allowed %v", bad)
		}
	}
}
