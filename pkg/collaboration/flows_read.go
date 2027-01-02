package collaboration

import (
	"sort"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/OpenLinker-ai/openlinker-core/pkg/workflow"
)

func flowGateProjection(f *flowRecord, s *flowStage) M {
	g := s.Gate
	d := s.Definition
	out := M{"gate_id": g.ID, "stage_id": s.ID, "flow_id": f.ID, "item_id": f.ItemID, "ordinal": s.Ordinal, "generation": s.Generation,
		"round": g.Round, "version": g.Version, "plan_revision": g.Revision, "status": g.Status, "answer_term": nullableID(g.Answer),
		"question": g.Question, "evidence": g.Evidence, "options": g.Options, "choice": g.Choice, "note": g.Note,
		"answer_by": g.AnswerBy, "confirm_by": g.ConfirmBy, "material_until": g.Material,
		"workflow_id": d.WorkflowID, "definition_id": d.DefinitionID, "expected_current_version": d.ExpectedCurrentVersion, "max_attempts": d.MaxAttempts}
	for _, field := range []string{"executor_ref", "answerer_ref", "workflow_owner_ref", "agent_owner_ref", "environment", "retention", "send_note"} {
		out[field] = g.Audience[field]
	}
	return out
}

func flowActions(i *item, f *flowRecord) []string {
	out := []string{}
	if f.Canceled != nil || i.State != "working" || i.NextVersion != f.Delivery {
		return out
	}
	if !flowTerminal(f.Status) {
		out = append(out, "flow.cancel")
	}
	if f.Status == "reconciling" || f.Status == "stopping" || f.Status == "launching" {
		return out
	}
	if f.Paused {
		return append(out, "flow.resume")
	}
	if !flowTerminal(f.Status) {
		out = append(out, "flow.pause")
	}
	if f.Status != "running" {
		out = append(out, "flow.retry")
	}
	switch f.Status {
	case "planning":
		out = append(out, "flow.question")
	case "ready_for_executor":
		out = append(out, "gate.confirm")
	}
	return out
}

func flowView(c *command, i *item, f *flowRecord, access, detail bool) (M, error) {
	t := c.mine(i, "L")
	own := access && t != nil && t.ID == f.Lead && !f.Interrupted && flowDetailEnabled(c)
	out := M{"item_id": f.ItemID, "flow_id": f.ID, "status": f.Status, "blocked": !flowTerminal(f.Status), "paused": f.Paused,
		"version": f.Version, "plan_revision": f.Revision, "is_executor": own}
	if !own || !detail {
		return out, nil
	}
	out["lead_term"], out["session_id"] = f.Lead, f.Session
	out["allowed_actions"] = flowActions(i, f)
	stages := make([]M, 0, len(f.Stages))
	type comparison struct {
		definition uuid.UUID
		workflow   uuid.UUID
		version    int32
		current    int64
	}
	diffs := make(map[comparison]*workflow.WorkDefinitionChanges)
	for _, s := range f.Stages {
		d := s.Definition
		view := M{"stage_id": s.ID, "ordinal": s.Ordinal, "generation": s.Generation, "workflow_id": d.WorkflowID, "definition_id": d.DefinitionID,
			"version": d.Version, "expected_current_version": d.ExpectedCurrentVersion, "input": s.Input, "max_attempts": d.MaxAttempts,
			"status": s.Status, "run_id": nullableID(s.Run), "current_version": s.Current, "gate": nil}
		if s.Current != nil && *s.Current != int64(d.Version) {
			key := comparison{d.DefinitionID, d.WorkflowID, d.Version, *s.Current}
			change, ok := diffs[key]
			if !ok {
				var err error
				change, err = workflow.CompareWorkStage(c.ctx, c.tx, uuid.MustParse(c.actor), d, *s.Current)
				if err != nil {
					return nil, err
				}
				diffs[key] = change
			}
			if change != nil {
				view["definition_changes"] = change
			}
		}
		if g := s.Gate; g != nil {
			if g.Status == "closed" || g.Status == "expired" || g.Status == "rejected" {
				view["gate"] = M{"gate_id": g.ID, "status": g.Status, "round": g.Round, "version": g.Version, "generation": s.Generation}
			} else {
				view["gate"] = flowGateProjection(f, s)
			}
		}
		view["output"] = nil
		if s.Status == "success" && s.Run != "" {
			var raw []byte
			if err := c.tx.QueryRow(c.ctx, `SELECT (SELECT r.output FROM workflow_runs r JOIN workflow_private_runs p ON p.run_id=r.id
				WHERE r.id=$1 AND r.user_id=$2 AND r.status='success')`, s.Run, c.actor).Scan(&raw); err != nil {
				return nil, err
			}
			if len(raw) > 0 {
				var output M
				if err := flowDecode(raw, &output); err != nil {
					return nil, err
				}
				if flowValidateInput(output) {
					shown, err := workflow.ProjectWorkStageOutput(c.ctx, c.tx, uuid.MustParse(c.actor), uuid.MustParse(s.Run), output)
					if err != nil {
						return nil, err
					}
					view["output"] = shown
				}
			}
		}
		stages = append(stages, view)
	}
	out["stages"] = stages
	return out, nil
}

func flowReadItem(c *command) (*item, error) {
	i, err := c.myItem(str(c.target, "item_id"))
	if err != nil {
		return nil, err
	}
	if i.Frozen || i.cleared(c.now) {
		return nil, fail(404, "unavailable")
	}
	return i, nil
}

func flowDetailEnabled(c *command) bool {
	return c.feature("flows") == "on" && c.feature("sessions") == "on" && c.mode == "on"
}

func flowReadOne(c *command, i *item, flowID string, detail bool) (M, error) {
	if !isID(flowID) {
		return nil, fail(404, "unavailable")
	}
	f, access, err := flowForItem(c, i, flowID)
	if err != nil {
		return nil, err
	}
	if flowDetailEnabled(c) {
		if err = flowRefresh(c, i, f, access); err != nil {
			return nil, err
		}
	}
	if flowTerminal(f.Status) {
		l := c.mine(i, "L")
		if l == nil || l.ID != f.Lead {
			return nil, fail(404, "unavailable")
		}
	}
	return flowView(c, i, f, access, detail)
}

func flowDetail(c *command) (M, error) {
	i, err := flowReadItem(c)
	if err != nil {
		return nil, err
	}
	return flowReadOne(c, i, str(c.target, "flow_id"), true)
}

func flowList(c *command) (M, error) {
	i, err := flowReadItem(c)
	if err != nil {
		return nil, err
	}
	var lead any
	if l := c.mine(i, "L"); l != nil {
		lead = l.ID
	}
	ids, err := flowIDs(c, `SELECT id::text FROM work_flows WHERE item_id=$1 AND
		(executor_term=$2 OR status NOT IN ('completed','stopped','failed_final')) ORDER BY created_at DESC,id`, i.ID, lead)
	if err != nil {
		return nil, err
	}
	rows := make([]M, 0, len(ids))
	for _, flowID := range ids {
		m, err := flowReadOne(c, i, flowID, false)
		if flowGone(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		rows = append(rows, m)
	}
	return c.page(rows)
}

func flowReadGate(c *command, gateID string, mine bool) (M, error) {
	if !flowDetailEnabled(c) {
		return nil, fail(404, "unavailable")
	}
	flowID, answer, member, err := flowGateOwner(c, gateID)
	if err != nil {
		return nil, err
	}
	head, err := flowReadHead(c, flowID, false)
	if err != nil {
		return nil, err
	}
	i, err := c.myItem(head.ItemID)
	if err != nil {
		return nil, err
	}
	l, t := c.mine(i, "L"), i.byTerm(answer)
	author := l != nil && head.Lead == l.ID
	answerer := t != nil && t.UserID == c.actor && t.Epoch == c.epoch && member != ""
	if !author && !answerer || mine && !answerer || i.Frozen || i.cleared(c.now) || i.State != "working" || head.Delivery != i.NextVersion {
		return nil, fail(404, "unavailable")
	}
	f, access, err := flowForItem(c, i, flowID)
	if err != nil {
		return nil, err
	}
	if !access || f.Canceled != nil || f.Interrupted || flowTerminal(f.Status) {
		return nil, fail(404, "unavailable")
	}
	s := f.current()
	g := s.Gate
	if g == nil || g.ID != gateID || g.Status != "pending" && g.Status != "answered" || mine && g.Status != "pending" || g.expired(c.now) {
		return nil, fail(404, "unavailable")
	}
	if err = flowVerifyGate(c, i, f, s); err != nil {
		return nil, err
	}
	if err = flowCurrentDefinition(c, i.seat("L").UserID, s); err != nil {
		if p := knownProblem(err); p != nil && p.status == 409 {
			return nil, fail(404, "unavailable")
		}
		return nil, err
	}
	if g.expired(c.now) || i.cleared(c.now) {
		return nil, fail(404, "unavailable")
	}
	return flowGateProjection(f, s), nil
}

func flowGateRead(c *command) (M, error) {
	return flowReadGate(c, str(c.target, "gate_id"), false)
}

func flowGateList(c *command) (M, error) {
	if c.query.Get("view") != "mine" {
		return nil, fail(422, "invalid_view")
	}
	type pending struct {
		ID    string
		Until time.Time
	}
	rs, err := c.tx.Query(c.ctx, `SELECT g.id::text,g.answer_by FROM work_gates g
		JOIN work_terms t ON t.id=g.answer_term AND t.ended_at IS NULL
		JOIN work_stages s ON s.id=g.stage_id AND s.is_current
		JOIN work_flows f ON f.id=s.flow_id AND f.item_id=t.item_id AND f.canceled_at IS NULL AND f.status='waiting_decision'
		WHERE t.user_id=$1 AND t.epoch=$2 AND g.status='pending' AND g.answer_by>clock_timestamp()
		ORDER BY f.item_id,g.id`, c.actor, c.epoch)
	if err != nil {
		return nil, err
	}
	items, err := pgx.CollectRows(rs, pgx.RowToStructByPos[pending])
	if err != nil {
		return nil, err
	}
	results := make(map[string]M, len(items))
	for _, g := range items {
		v, err := flowReadGate(c, g.ID, true)
		if flowGone(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		results[g.ID] = v
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	sort.Slice(items, func(a, b int) bool {
		if items[a].Until.Equal(items[b].Until) {
			return items[a].ID < items[b].ID
		}
		return items[a].Until.Before(items[b].Until)
	})
	rows := make([]M, 0, len(items))
	for _, g := range items {
		if m := results[g.ID]; m != nil && c.now.Before(g.Until) {
			rows = append(rows, m)
		}
	}
	return c.page(rows)
}
