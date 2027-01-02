package collaboration

func flowControl(c *command, i *item, f *flowRecord, s *flowStage) error {
	if !exact(c.input, "lead_term", "plan_revision", "generation") {
		return fail(422, "invalid_flow")
	}
	if c.kind == "flow.cancel" {
		return flowSeal(c, f, "closed")
	}
	if f.Status == "stopping" || f.Status == "reconciling" {
		return fail(409, "flow_not_ready")
	}
	if s.Gate.expired(c.now) {
		return fail(410, "gate_expired")
	}
	switch c.kind {
	case "flow.pause":
		if f.Paused {
			return fail(409, "flow_paused")
		}
		f.Paused = true
	case "flow.resume":
		if !f.Paused {
			return fail(409, "flow_not_ready")
		}
		f.Paused = false
	default:
		return fail(422, "invalid_flow")
	}
	if err := flowUpdate(c, f, f.Status); err != nil {
		return err
	}
	if !f.Paused {
		return flowRefresh(c, i, f, true)
	}
	return nil
}

func flowRetry(c *command, i *item, f *flowRecord, origin *flowStage) error {
	if !exact(c.input, "lead_term", "generation", "plan_revision", "stage_id", "stages") {
		return fail(422, "invalid_flow")
	}
	if f.Paused || f.Status == "stopping" || f.Status == "reconciling" || f.Status == "running" || f.Status == "launching" || origin.Ordinal > f.current().Ordinal {
		return fail(409, "flow_not_ready")
	}
	if err := flowCheckCapacity(c); err != nil {
		return err
	}
	var newer bool
	if err := c.tx.QueryRow(c.ctx, `SELECT EXISTS(SELECT FROM work_flows WHERE item_id=$1 AND id<>$2
		AND (created_at>=$3 OR status NOT IN ('completed','stopped','failed_final')))`, i.ID, f.ID, f.Created).Scan(&newer); err != nil {
		return err
	}
	if newer {
		return fail(409, "flow_active")
	}
	if err := flowRequireIdle(c, f); err != nil {
		return err
	}
	start := int(origin.Ordinal - 1)
	raw := list(c.input, "stages")
	if len(raw) != len(f.Stages)-start {
		return fail(422, "invalid_flow")
	}
	for _, s := range f.Stages[:start] {
		if s.Status != "success" {
			return fail(409, "generation_changed")
		}
	}
	plan, err := flowStagePlan(c, f, start, raw)
	if err != nil {
		return err
	}
	if _, err = c.tx.Exec(c.ctx, `UPDATE work_gates g SET status='closed',version=g.version+1 FROM work_stages s
		WHERE g.stage_id=s.id AND s.flow_id=$1 AND s.is_current AND s.ordinal>=$2 AND g.status IN ('pending','answered')`, f.ID, origin.Ordinal); err != nil {
		return err
	}
	if _, err = c.tx.Exec(c.ctx, `UPDATE work_launches SET state='sealed',observed_at=clock_timestamp()
		WHERE flow_id=$1 AND ordinal>=$2 AND state='reserved'`, f.ID, origin.Ordinal); err != nil {
		return err
	}
	if _, err = c.tx.Exec(c.ctx, `UPDATE work_stages SET is_current=false,status=CASE WHEN run_id IS NULL THEN 'superseded' ELSE status END
		WHERE flow_id=$1 AND is_current AND ordinal>=$2`, f.ID, origin.Ordinal); err != nil {
		return err
	}
	f.Revision++
	if err = flowInsertPlan(c, f, start, plan); err != nil {
		return err
	}
	next := "planning"
	if start == 0 {
		if err = flowFirstGate(c, i, f); err != nil {
			return err
		}
		next = "ready_for_executor"
	}
	if err = flowUpdate(c, f, next); err != nil {
		return err
	}
	return flowInvalidatePreview(c, i)
}
