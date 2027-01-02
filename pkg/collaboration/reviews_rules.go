package collaboration

import "strconv"

func reviewDraftValid(brief, draft M) bool {
	if !exact(draft, "summary", "findings", "source_ref", "extensions") || !validText(str(draft, "summary"), 4000) ||
		draft["source_ref"] != nil && !isID(str(draft, "source_ref")) {
		return false
	}
	ext := obj(draft, "extensions")
	if ext == nil {
		return false
	}
	for key := range ext {
		switch key {
		case "files":
			if list(ext, key) == nil {
				return false
			}
		case "assembly", "flow":
			if obj(ext, key) == nil {
				return false
			}
		default:
			return false
		}
	}
	return reviewFindingsValid(list(brief, "criteria"), list(draft, "findings"))
}

func reviewFindingsValid(criteria, findings []any) bool {
	if len(criteria) == 0 || len(criteria) > 20 || len(findings) != len(criteria) {
		return false
	}
	seen := make(map[string]bool, len(criteria))
	for n, raw := range criteria {
		k, _ := raw.(M)
		name := str(k, "id")
		f, _ := findings[n].(M)
		if name == "" || seen[name] || !exact(f, "criterion_id", "result", "evidence", "evidence_ref") ||
			str(f, "criterion_id") != name || !validText(str(f, "evidence"), 2000) ||
			f["evidence_ref"] != nil && !validText(str(f, "evidence_ref"), 128) {
			return false
		}
		switch str(f, "result") {
		case "met", "unmet", "unchecked":
		default:
			return false
		}
		seen[name] = true
	}
	return true
}

func reviewDecisionValid(findings []any, decision M) bool {
	if !exact(decision, "outcome", "criterion_ids", "reason") {
		return false
	}
	outcome := str(decision, "outcome")
	if outcome == "accepted" && decision["reason"] != nil ||
		outcome == "changes_requested" && !validText(str(decision, "reason"), 1000) {
		return false
	}
	return reviewCoverage(findings, outcome, list(decision, "criterion_ids"))
}

func reviewCoverage(findings []any, outcome string, selected []any) bool {
	if outcome != "accepted" && outcome != "changes_requested" || len(selected) == 0 ||
		len(selected) > len(findings) || len(findings) > 20 {
		return false
	}
	seen := make(map[string]bool, len(findings))
	next := 0
	for _, raw := range findings {
		f, _ := raw.(M)
		name, result := str(f, "criterion_id"), str(f, "result")
		if name == "" || seen[name] || result != "met" && result != "unmet" && result != "unchecked" {
			return false
		}
		seen[name] = true
		if outcome == "accepted" && result != "met" {
			return false
		}
		if next < len(selected) && selected[next] == name {
			next++
			continue
		}
		if outcome == "accepted" || result != "met" {
			return false
		}
	}
	return next == len(selected)
}

type reviewMember struct {
	slot, term, user string
	epoch, version   int64
	vote             string
}

func reviewVoteOutcome(members []reviewMember, voter, outcome string) (string, bool) {
	if len(members) < 2 || len(members) > 5 || outcome != "accepted" && outcome != "changes_requested" {
		return "", false
	}
	users, terms := map[string]bool{}, map[string]bool{}
	remaining := 0
	for n, seat := range members {
		if seat.slot != "R"+strconv.Itoa(n+1) || seat.term == "" || seat.user == "" || seat.epoch < 1 ||
			users[seat.user] || terms[seat.term] {
			return "", false
		}
		users[seat.user], terms[seat.term] = true, true
		switch {
		case seat.vote == "" && seat.version == 1:
			remaining++
		case seat.vote == "accepted" && seat.version == 2 && seat.term != voter:
		default:
			return "", false
		}
	}
	if !terms[voter] {
		return "", false
	}
	if outcome == "accepted" && remaining > 1 {
		return "recorded", true
	}
	return outcome, true
}
