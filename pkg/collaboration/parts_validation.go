package collaboration

import "slices"

func partsInputShape(c *command, i *item) error {
	m := c.input
	if c.opRef != "" && len(m) == 0 {
		return nil
	}
	if c.kind == "part.purpose" {
		if !exact(m, "owner_term", "purpose") || !isID(str(m, "owner_term")) || !validText(str(m, "purpose"), 1000) {
			return fail(422, "invalid_purpose")
		}
		return nil
	}
	if !isID(str(m, "lead_term")) {
		return fail(422, "invalid_part")
	}
	switch c.kind {
	case "part.confirm":
		if !exact(m, "lead_term", "purpose_ref", "link_ref") || !isID(str(m, "purpose_ref")) || !validText(str(m, "link_ref"), 128) {
			return fail(422, "invalid_purpose")
		}
	case "part.create":
		ids, ok := partsStrings(list(m, "criterion_ids"))
		if !exact(m, "lead_term", "criterion_ids", "requirement") || !ok || !partsOrderedCriteria(partsCriteria(i.Brief), ids) || !validText(str(m, "requirement"), 1000) {
			return fail(422, "invalid_part")
		}
	case "part.child":
		if !exact(m, "lead_term", "generation", "draft", "purpose", "accept_dual_role") ||
			m["accept_dual_role"] != true || num(m, "generation") < 1 || !validText(str(m, "purpose"), 1000) {
			return fail(422, "invalid_child")
		}
		_, err := validateDraft(obj(m, "draft"))
		return err
	case "part.detach":
		if !exact(m, "lead_term", "generation") || num(m, "generation") < 1 {
			return fail(422, "invalid_part")
		}
	case "assembly.create", "assembly.edit":
		selections := list(m, "selections")
		if !exact(m, "lead_term", "target_version", "draft", "selections") || num(m, "target_version") < 1 || len(selections) < 1 || len(selections) > 10 {
			return fail(422, "invalid_assembly_draft")
		}
		if err := partsValidateDraft(obj(m, "draft"), partsCriteria(i.Brief)); err != nil {
			return err
		}
		parts, versions := map[string]bool{}, map[string]bool{}
		for _, raw := range selections {
			row, _ := raw.(M)
			part, delivery := str(row, "part_id"), str(row, "delivery_id")
			if !exact(row, "part_id", "generation", "delivery_id", "purpose", "ranges") || !validText(str(row, "purpose"), 1000) ||
				!isID(part) || !isID(delivery) || num(row, "generation") < 1 || parts[part] || versions[delivery] {
				return fail(422, "invalid_selections")
			}
			ranges, err := partsParseRanges(row["ranges"])
			if err != nil || len(ranges) == 0 {
				return fail(422, "invalid_ranges")
			}
			parts[part], versions[delivery] = true, true
		}
	case "assembly.request":
		ids, ok := partsStrings(list(m, "part_ids"))
		if !exact(m, "lead_term", "content_rev", "part_ids") || num(m, "content_rev") < 1 || !ok || len(ids) < 1 || len(ids) > 10 {
			return fail(422, "invalid_selections")
		}
		for _, part := range ids {
			if !isID(part) {
				return fail(422, "invalid_selections")
			}
		}
	case "assembly.abandon":
		if !exact(m, "lead_term", "content_rev") || num(m, "content_rev") < 1 {
			return fail(422, "invalid_draft")
		}
	default:
		return fail(422, "invalid_operation")
	}
	return nil
}

func partsPermissionShape(c *command) error {
	m := c.input
	if c.opRef != "" && len(m) == 0 {
		return nil
	}
	if !isID(str(m, "draft_id")) || num(m, "content_rev") < 1 || !validText(str(m, "disclosure_ref"), 128) {
		return fail(422, "invalid_permission")
	}
	if _, present := m["mute"]; present {
		if _, ok := m["mute"].(bool); !ok || c.kind == "inclusion.agree" || !exact(m, "draft_id", "content_rev", "disclosure_ref", "mute") {
			return fail(422, "invalid_permission")
		}
	} else if !exact(m, "draft_id", "content_rev", "disclosure_ref") {
		return fail(422, "invalid_permission")
	}
	return nil
}

func partsCommentShape(c *command, i *item) error {
	m := c.input
	if c.opRef != "" && len(m) == 0 {
		return nil
	}
	if c.kind == "comment.resolve" {
		if !exact(m, "actor_term") || !isID(str(c.target, "comment_id")) {
			return fail(422, "invalid_comment")
		}
		return nil
	}
	mentions, ok := partsStrings(list(m, "mentions"))
	if !exact(m, "actor_term", "criterion_id", "reply_to", "text", "mentions") ||
		!slices.Contains(partsCriteria(i.Brief), str(m, "criterion_id")) || !validText(str(m, "text"), 1000) ||
		!ok || len(mentions) > 7 || m["reply_to"] != nil && !isID(str(m, "reply_to")) {
		return fail(422, "invalid_comment")
	}
	for _, target := range mentions {
		if !isID(target) {
			return fail(422, "invalid_comment")
		}
	}
	return nil
}
