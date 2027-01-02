package collaboration

import (
	"strings"
	"testing"
)

func reviewsFixtureDraft() M {
	return M{
		"summary": "三仓巡检",
		"findings": []any{
			M{"criterion_id": "K7", "result": "met", "evidence": "仓 A、B、C", "evidence_ref": nil},
			M{"criterion_id": "K1", "result": "unchecked", "evidence": "仓 C 待复测", "evidence_ref": "REF-1"},
		},
		"source_ref": nil, "extensions": M{},
	}
}

func TestReviewDraftShapeAndDisclosureLimits(t *testing.T) {
	brief := M{"criteria": []any{M{"id": "K7", "text": "范围"}, M{"id": "K1", "text": "复测"}}}
	valid := reviewsFixtureDraft()
	if !reviewDraftValid(brief, valid) {
		t.Fatal("manual delivery rejected")
	}
	valid["summary"] = strings.Repeat("仓", 4000)
	first := list(valid, "findings")[0].(M)
	first["evidence"] = strings.Repeat("🐝", 2000)
	first["evidence_ref"] = strings.Repeat("甲", 128)
	valid["source_ref"] = id()
	if !reviewDraftValid(brief, valid) {
		t.Fatal("valid code point limits rejected")
	}
	for _, key := range []string{"summary", "source_ref", "extensions", "findings"} {
		input := reviewsFixtureDraft()
		delete(input, key)
		if reviewDraftValid(brief, input) {
			t.Errorf("missing %s", key)
		}
	}
	for _, key := range []string{"criterion_id", "result", "evidence", "evidence_ref"} {
		input := reviewsFixtureDraft()
		delete(list(input, "findings")[0].(M), key)
		if reviewDraftValid(brief, input) {
			t.Errorf("missing %s", key)
		}
	}
	for name, change := range map[string]func(M, []any, M){
		"input overrun":      func(d M, a []any, f M) { d["run_id"] = id() },
		"implicit extension": func(d M, a []any, f M) { d["extensions"] = nil },
		"invalid extension":  func(d M, a []any, f M) { d["extensions"] = M{"arbitrary": M{}} },
		"private fact":       func(d M, a []any, f M) { d["extensions"] = M{"source_fact": "x"} },
		"source":             func(d M, a []any, f M) { d["source_ref"] = "foreign" },
		"source type":        func(d M, a []any, f M) { d["source_ref"] = false },
		"missing summary":    func(d M, a []any, f M) { d["summary"] = "  \n " },
		"oversize summary":   func(d M, a []any, f M) { d["summary"] = strings.Repeat("x", 4001) },
		"oversize evidence":  func(d M, a []any, f M) { f["evidence"] = strings.Repeat("仓", 2001) },
		"oversize ref":       func(d M, a []any, f M) { f["evidence_ref"] = strings.Repeat("🌱", 129) },
		"blank evidence":     func(d M, a []any, f M) { f["evidence"] = "　 " },
		"blank ref":          func(d M, a []any, f M) { f["evidence_ref"] = "" },
		"ref type":           func(d M, a []any, f M) { f["evidence_ref"] = false },
		"control char":       func(d M, a []any, f M) { f["evidence"] = "ok\x01" },
		"reordered":          func(d M, a []any, f M) { a[0], a[1] = a[1], a[0] },
		"duplicate":          func(d M, a []any, f M) { a[1] = f },
		"unknown":            func(d M, a []any, f M) { f["criterion_id"] = "K9" },
		"empty":              func(d M, a []any, f M) { d["findings"] = []any{} },
		"short":              func(d M, a []any, f M) { d["findings"] = a[:1] },
		"extra":              func(d M, a []any, f M) { d["findings"] = append(a, f) },
		"wrong type":         func(d M, a []any, f M) { a[1] = false },
		"free text":          func(d M, a []any, f M) { f["result"] = "in progress" },
		"hidden":             func(d M, a []any, f M) { f["actor_term"] = id() },
	} {
		t.Run(name, func(t *testing.T) {
			draft := reviewsFixtureDraft()
			findings := list(draft, "findings")
			change(draft, findings, findings[0].(M))
			if reviewDraftValid(brief, draft) {
				t.Fatal("invalid draft accepted")
			}
		})
	}
}

func TestReviewDecisionTextAndShape(t *testing.T) {
	findings := list(reviewsFixtureDraft(), "findings")
	input := func() M { return M{"outcome": "changes_requested", "criterion_ids": []any{"K1"}, "reason": "复测"} }
	for _, reason := range []any{nil, false, "", "\n ", strings.Repeat("中", 1001), "ok\x00"} {
		d := input()
		d["reason"] = reason
		if reviewDecisionValid(findings, d) {
			t.Errorf("invalid reason %T", reason)
		}
	}
	for _, key := range []string{"outcome", "criterion_ids", "reason"} {
		d := input()
		delete(d, key)
		if reviewDecisionValid(findings, d) {
			t.Errorf("missing %s", key)
		}
	}
	d := input()
	d["reason"] = strings.Repeat("复", 1000)
	if !reviewDecisionValid(findings, d) {
		t.Fatal("valid request rejected")
	}
	d["approval"] = true
	if reviewDecisionValid(findings, d) {
		t.Fatal("extra field accepted")
	}
	findings[1].(M)["result"] = "met"
	if !reviewDecisionValid(findings, input()) {
		t.Fatal("insufficient evidence must be allowed on met")
	}
	d = M{"outcome": "accepted", "criterion_ids": []any{"K7", "K1"}, "reason": nil}
	if !reviewDecisionValid(findings, d) {
		t.Fatal("full acceptance rejected")
	}
	delete(d, "reason")
	if reviewDecisionValid(findings, d) {
		t.Fatal("implicit null reason accepted")
	}
	d["reason"] = "approved"
	if reviewDecisionValid(findings, d) {
		t.Fatal("acceptance with reason accepted")
	}
}
