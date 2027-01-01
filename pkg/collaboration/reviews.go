package collaboration

func init() {
	const root = "/items/:item_id"
	const single = root + "/reviews/:review_id"
	const consensus = root + "/rounds/:round_id"
	const deliveries = root + "/deliveries"
	addRead("/eligible-runs", "sources", reviewEligibleRuns)
	addRead(deliveries, "", reviewList)
	addRead(deliveries+"/:delivery_id", "", reviewRead)
	addRead(deliveries+"/:delivery_id/body", "", reviewRead)
	addRead(single, "", reviewRead)
	addRead(consensus, "", reviewRead)
	addAction("delivery.preview", "POST", root+"/previews", 201, "J", "", reviewPrepare)
	addAction("delivery.submit", "POST", deliveries, 201, "J", "", reviewPrepare)
	addAction("review.decide", "POST", single+"/decision", 200, "J", "", reviewAnswer)
	addAction("review.withdraw", "POST", single+"/withdraw", 200, "J", "", reviewAnswer)
	addAction("round.vote", "POST", consensus+"/votes", 200, "V", "consensus", reviewAnswer)
	addAction("round.withdraw", "POST", consensus+"/withdraw", 200, "J", "", reviewAnswer)
	allowFinishing("round.vote")
	allowDrain("delivery.preview", "delivery.submit", "review.decide", "review.withdraw", "round.vote", "round.withdraw")
	onChange(reviewRoundEvent)
	for _, kind := range []string{"delivery.preview", "delivery.submit"} {
		addGuard(kind, reviewLeadGuard)
	}
	for _, kind := range []string{"review.decide", "review.withdraw", "round.vote", "round.withdraw"} {
		addGuard(kind, reviewAnswerGuard)
	}
}

func reviewLeadGuard(c *command, result M) error {
	i, err := c.myItem(str(c.target, "item_id"))
	if err != nil {
		return err
	}
	if i.cleared(c.now) {
		return fail(404, "unavailable")
	}
	if result != nil && c.kind == "delivery.submit" && str(result, "delivery_id") != "" {
		ok, err := c.visibleDelivery(i, str(result, "delivery_id"))
		if err != nil {
			return err
		}
		if !ok {
			return fail(404, "unavailable")
		}
		return nil
	}
	lead := c.mine(i, "L")
	if lead == nil || c.termID != "" && c.termID != lead.ID {
		return fail(404, "unavailable")
	}
	if err = requiredLegacyGuard(c, i, c.kind); err != nil {
		return err
	}
	if c.opRef == "" || len(c.input) > 0 {
		if !reviewDeliveryShape(c.kind, c.input) {
			return fail(422, "invalid_delivery")
		}
		if str(c.input, "lead_term") != lead.ID {
			return fail(409, "role_conflict")
		}
	}
	c.bind(i.ID, lead.ID)
	return nil
}

func reviewDeliveryShape(kind string, input M) bool {
	if obj(input, "draft") == nil || !isID(str(input, "lead_term")) {
		return false
	}
	if kind == "delivery.preview" {
		return exact(input, "lead_term", "draft")
	}
	return kind == "delivery.submit" && exact(input, "lead_term", "draft", "preview_id", "confirmation") &&
		isID(str(input, "preview_id")) && obj(input, "confirmation") != nil
}

func (c *command) reviewRoster(i *item) error {
	conflict := fail(409, "role_conflict")
	if i.Frozen {
		return fail(409, "frozen")
	}
	if i.cleared(c.now) || i.ClosedAt != nil || i.BriefRef == "" || i.ReviewerCount < 1 || i.ReviewerCount > 5 ||
		i.ReviewMode != "single" && i.ReviewMode != "unanimous" || (i.ReviewMode == "single") != (i.ReviewerCount == 1) ||
		i.Mode != "request" && i.Mode != "self" || i.Policy != "assignable" && i.Policy != "independent" ||
		i.Mode == "self" && i.Policy != "independent" {
		return conflict
	}
	if i.ReviewMode == "unanimous" && c.feature("consensus") == "disabled" {
		return fail(409, "review_unavailable")
	}
	owner, lead := i.seat("O"), i.seat("L")
	if owner == nil || owner.UserID != i.OwnerID || lead == nil || lead.UserID == owner.UserID && i.Mode != "self" ||
		int64(len(i.Terms)) != i.ReviewerCount+2 {
		return conflict
	}
	users := map[string]bool{lead.UserID: true}
	reviewers := make([]string, 0, i.ReviewerCount)
	for _, slot := range i.slots()[1:] {
		r := i.seat(slot)
		if r == nil || users[r.UserID] || i.Policy == "independent" && r.UserID == owner.UserID {
			return conflict
		}
		users[r.UserID] = true
		reviewers = append(reviewers, r.UserID)
	}
	var disqualified bool
	err := c.tx.QueryRow(c.ctx, `SELECT EXISTS(SELECT 1 FROM work_terms
		WHERE item_id=$1 AND slot='L' AND user_id=ANY($2::uuid[]))`, i.ID, reviewers).Scan(&disqualified)
	if err != nil {
		return err
	}
	if disqualified {
		return conflict
	}
	return nil
}
