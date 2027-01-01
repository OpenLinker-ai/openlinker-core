package collaboration

import (
	"slices"
	"strings"
)

func partsCriteria(brief M) []string {
	criteria := list(brief, "criteria")
	ids := make([]string, len(criteria))
	for j, v := range criteria {
		row, _ := v.(M)
		ids[j] = str(row, "id")
	}
	return ids
}

func partsStrings(values []any) ([]string, bool) {
	if values == nil {
		return nil, false
	}
	output := make([]string, 0, len(values))
	seen := make(map[string]bool, len(values))
	for _, v := range values {
		text, ok := v.(string)
		if !ok || text == "" || seen[text] {
			return nil, false
		}
		seen[text] = true
		output = append(output, text)
	}
	return output, true
}

func partsParseRanges(input any) ([]partsRange, error) {
	array, ok := input.([]any)
	if !ok {
		return nil, fail(422, "invalid_ranges")
	}
	out := make([]partsRange, 0, len(array))
	for _, entry := range array {
		row, _ := entry.(M)
		r := partsRange{str(row, "field"), str(row, "criterion_id"), num(row, "start"), num(row, "end")}
		if !exact(row, "field", "criterion_id", "start", "end") ||
			r.start < 0 || r.start >= r.end ||
			!(r.field == "summary" && row["criterion_id"] == nil && r.end <= 4000 ||
				r.field == "evidence" && r.criterion != "" && r.end <= 2000) {
			return nil, fail(422, "invalid_ranges")
		}
		out = append(out, r)
	}
	return out, nil
}

func partsChildRanges(input M, ref string, linked bool) ([]partsRange, error) {
	if !exact(input, "link_ref", "ranges", "sole_author", "can_disclose") {
		return nil, fail(422, "invalid_child_declaration")
	}
	if str(input, "link_ref") != ref {
		return nil, fail(409, "part_detached")
	}
	ranges, err := partsParseRanges(input["ranges"])
	if err != nil {
		return nil, err
	}
	if len(ranges) > 0 && !linked {
		return nil, fail(409, "part_detached")
	}
	if input["sole_author"] != (len(ranges) > 0) || input["can_disclose"] != (len(ranges) > 0) {
		return nil, fail(422, "invalid_child_declaration")
	}
	return ranges, nil
}

func partsFields(summary string, findings []any) []partsField {
	fields := make([]partsField, 1, len(findings)+1)
	fields[0].text = summary
	for _, raw := range findings {
		finding, _ := raw.(M)
		fields = append(fields, partsField{str(finding, "criterion_id"), str(finding, "evidence")})
	}
	return fields
}

func partsSegments(fields []partsField, ranges, grants []partsRange) ([]any, error) {
	text, valid := partsSlice(fields, ranges, grants)
	if !valid {
		return nil, fail(422, "invalid_ranges")
	}
	out := make([]any, len(text))
	for j, s := range ranges {
		if strings.TrimSpace(text[j]) == "" {
			return nil, fail(422, "invalid_ranges")
		}
		entry := M{"field": s.field, "criterion_id": nil, "start": s.start, "end": s.end, "text": text[j]}
		if s.criterion != "" {
			entry["criterion_id"] = s.criterion
		}
		out[j] = entry
	}
	return out, nil
}

func partsValidateDraft(draft M, criteria []string) error {
	rows := make([]any, len(criteria))
	for j, k := range criteria {
		rows[j] = M{"id": k}
	}
	extensions := obj(draft, "extensions")
	if _, included := extensions["assembly"]; included || obj(extensions, "flow") != nil || !reviewDraftValid(M{"criteria": rows}, draft) {
		return fail(422, "invalid_assembly_draft")
	}
	refs, err := fileReferences(extensions)
	if err != nil {
		return err
	}
	for _, ref := range refs {
		if !slices.Contains(criteria, ref.CriterionID) {
			return fail(422, "invalid_file_list")
		}
	}
	if len(canonical(draft)) > maxInput {
		return fail(413, "too_large")
	}
	return nil
}
