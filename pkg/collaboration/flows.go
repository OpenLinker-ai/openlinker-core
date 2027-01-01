package collaboration

import (
	"bytes"
	"errors"
	"math"
	"sort"
	"strings"

	"github.com/google/uuid"

	"github.com/OpenLinker-ai/openlinker-core/pkg/attachment"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workflow"
)

func init() {
	addRead("/items/:item_id/flows", "flows", flowList)
	addRead("/items/:item_id/flows/:flow_id", "flows", flowDetail)
	addRead("/gates", "flows", flowGateList)
	addRead("/gates/:gate_id", "flows", flowGateRead)
	addAction("flow.create", "POST", "/items/:item_id/flows", 201, "J", "flows", flowCreate)
	addAction("flow.question", "POST", "/flows/:flow_id/stages/:stage_id/questions", 201, "W", "flows", flowExecute)
	addAction("gate.answer", "POST", "/gates/:gate_id/answer", 200, "G", "flows", flowExecute)
	addAction("gate.confirm", "POST", "/gates/:gate_id/confirm", 200, "G", "flows", flowExecute)
	for _, action := range []string{"pause", "resume", "cancel", "retry"} {
		addAction("flow."+action, "POST", "/flows/:flow_id/"+action, 200, "W", "flows", flowExecute)
	}
	for _, kind := range []string{"flow.create", "flow.question", "gate.answer", "gate.confirm", "flow.pause", "flow.resume", "flow.cancel", "flow.retry"} {
		addGuard(kind, flowGuard)
	}
	allowFinishing("flow.cancel")
	allowDrain("flow.cancel")
	onPublish(func(c *command, i *item) error {
		if _, exists := i.Extensions["flow"]; exists {
			return fail(422, "invalid_flow")
		}
		return nil
	})
	onDelivery(flowDelivery)
	onDecision(func(c *command, i *item, deliveryID string) error { return flowRequireSettled(c, i.ID) })
	onChange(flowChange)
	onSessionEnd(flowEndSession)
	onMode(flowMode)
	onTick(flowTick)
}

func flowBlocked(c *command, itemID string) (bool, error) {
	var busy bool
	err := c.tx.QueryRow(c.ctx, `SELECT EXISTS(SELECT FROM work_flows WHERE item_id=$1 AND status NOT IN ('completed','stopped','failed_final'))`, itemID).Scan(&busy)
	return busy, err
}

func flowRequireSettled(c *command, itemID string) error {
	busy, err := flowBlocked(c, itemID)
	if err != nil {
		return err
	}
	if busy {
		return fail(409, "flow_active")
	}
	return nil
}

func flowDelivery(c *command, i *item, draft M, _ string) (M, error) {
	if _, ok := obj(draft, "extensions")["flow"]; ok {
		return nil, fail(422, "invalid_flow")
	}
	if err := flowRequireSettled(c, i.ID); err != nil {
		return nil, err
	}
	return M{}, nil
}

func flowCheckCapacity(c *command) error {
	var blocked bool
	if err := c.tx.QueryRow(c.ctx, `SELECT EXISTS(SELECT FROM work_flow_incidents WHERE closed_at IS NULL
		AND opened_at<=clock_timestamp()-interval '696 hours')`).Scan(&blocked); err != nil {
		return err
	}
	if blocked {
		return fail(503, "stop_handoff_required")
	}
	return nil
}

func flowGateOwner(c *command, gateID string) (flowID, answerID, memberID string, err error) {
	if !isID(gateID) {
		err = fail(404, "unavailable")
		return
	}
	err = c.tx.QueryRow(c.ctx, `SELECT s.flow_id::text,COALESCE(g.answer_term::text,''),COALESCE(g.member_id::text,'')
		FROM work_gates g JOIN work_stages s ON s.id=g.stage_id WHERE g.id=$1`, gateID).Scan(&flowID, &answerID, &memberID)
	return
}

func flowGuard(c *command, result M) error {
	itemID, flowID := str(c.target, "item_id"), str(c.target, "flow_id")
	var answer, member string
	var err error
	if gate := str(c.target, "gate_id"); gate != "" {
		flowID, answer, member, err = flowGateOwner(c, gate)
		if err != nil {
			return err
		}
	}
	if c.kind == "flow.create" && result != nil {
		flowID = str(result, "flow_id")
	}
	var f *flowRecord
	if flowID != "" {
		if !isID(flowID) {
			return fail(404, "unavailable")
		}
		f, err = flowReadHead(c, flowID, false)
		if err != nil {
			return err
		}
		if itemID != "" && itemID != f.ItemID {
			return fail(404, "unavailable")
		}
		itemID = f.ItemID
	}
	i, err := c.myItem(itemID)
	if err != nil {
		return err
	}
	l := i.seat("L")
	if i.Frozen || i.cleared(c.now) || l == nil || i.seat("O") == nil || f != nil && l.ID != f.Lead {
		return fail(404, "unavailable")
	}
	acting := l
	field := "lead_term"
	if c.kind == "gate.answer" {
		acting = i.byTerm(answer)
		field = "answer_term"
		if acting == nil || acting.UserID == l.UserID || member == "" {
			return fail(404, "unavailable")
		}
	}
	if acting.UserID != c.actor || acting.Epoch != c.epoch || c.termID != "" && acting.ID != c.termID || c.itemID != "" && c.itemID != itemID {
		return fail(404, "unavailable")
	}
	if len(c.input) > 0 && str(c.input, field) != acting.ID {
		return fail(404, "unavailable")
	}
	if f != nil && c.kind != "flow.cancel" {
		if f.Incarnation != c.incarnation || f.Interrupted {
			return fail(404, "unavailable")
		}
		user, epoch, required := "", int64(0), ""
		if c.kind == "gate.answer" {
			user, epoch, required = acting.UserID, acting.Epoch, member
		} else if c.kind == "flow.question" && len(c.input) > 0 {
			t := i.byTerm(str(c.input, "answer_term"))
			if t == nil || t.UserID == l.UserID {
				return fail(404, "unavailable")
			}
			user, epoch = t.UserID, t.Epoch
		}
		if _, err = sessionFlowAccess(c, f.Session, l.UserID, l.Epoch, user, epoch, required); err != nil {
			return err
		}
	}
	if c.kind == "flow.create" && len(c.input) > 0 {
		sid := str(c.input, "session_id")
		if !isID(sid) {
			return fail(422, "invalid_flow")
		}
		if _, err = sessionFlowAccess(c, sid, l.UserID, l.Epoch, "", 0, ""); err != nil {
			return err
		}
	}
	c.bind(i.ID, acting.ID)
	return nil
}

func flowValidateInput(v any) bool {
	switch x := v.(type) {
	case M:
		for k, a := range x {
			if attachment.IsAttachmentField(k) || strings.HasPrefix(k, "_openlinker_") || !flowValidateInput(a) {
				return false
			}
		}
	case []any:
		for _, a := range x {
			if !flowValidateInput(a) {
				return false
			}
		}
	}
	return true
}

func flowDependencies(stages []*flowStage) []any {
	out := make([]any, 0, len(stages))
	for _, s := range stages {
		out = append(out, M{"stage_id": s.ID, "ordinal": s.Ordinal, "generation": s.Generation})
	}
	return out
}

func flowStageBinding(c *command, f *flowRecord, s *flowStage) string {
	d := s.Definition
	return c.digest("flow.stage", []any{f.ID, f.Lead, f.Session, f.Incarnation, f.Delivery, s.ID, s.Ordinal, s.Generation, d.WorkflowID, d.DefinitionID, d.Version, d.ExpectedCurrentVersion, d.MaxAttempts, d.Policy, s.Dependencies, s.Input})
}

func flowPolicy(c *command, owner string, s *flowStage) (string, error) {
	if c.runtime == nil {
		return "", fail(503, "engine_unavailable")
	}
	engine := workflow.NewService(c.pool, c.runtime)
	policy, err := engine.CheckWorkStage(c.ctx, c.tx, uuid.MustParse(owner), s.Definition)
	if errors.Is(err, workflow.ErrWorkStageChanged) {
		return "", fail(409, "needs_replan")
	}
	return policy, err
}

func flowStagePlan(c *command, f *flowRecord, start int, raw []any) ([]*flowStage, error) {
	if start < 0 || start > len(f.Stages) || len(raw) < 1 || start+len(raw) > 10 {
		return nil, fail(422, "invalid_flow")
	}
	stages := make([]*flowStage, 0, len(raw))
	for j, v := range raw {
		m, _ := v.(M)
		version, expected, attempts := num(m, "version"), num(m, "expected_current_version"), num(m, "max_attempts")
		wid, definition, input := str(m, "workflow_id"), str(m, "definition_id"), obj(m, "input")
		if !exact(m, "workflow_id", "definition_id", "version", "expected_current_version", "input", "max_attempts") ||
			!isID(wid) || !isID(definition) || version < 1 || version > math.MaxInt32 || expected != version || attempts < 1 || attempts > 10 || input == nil || !flowValidateInput(input) {
			return nil, fail(422, "invalid_flow")
		}
		s := &flowStage{ID: id(), Ordinal: int64(start + j + 1), Generation: 1, Status: "planning", Input: input,
			Definition: workflow.WorkStage{WorkflowID: uuid.MustParse(wid), DefinitionID: uuid.MustParse(definition), Version: int32(version), ExpectedCurrentVersion: int32(expected), MaxAttempts: int32(attempts)}}
		if start+j < len(f.Stages) {
			s.Generation = f.Stages[start+j].Generation + 1
		}
		stages = append(stages, s)
	}
	sorted := append([]*flowStage(nil), stages...)
	sort.Slice(sorted, func(a, b int) bool {
		return bytes.Compare(sorted[a].Definition.WorkflowID[:], sorted[b].Definition.WorkflowID[:]) < 0
	})
	for _, s := range sorted {
		policy, err := flowPolicy(c, c.actor, s)
		if err != nil {
			return nil, err
		}
		s.Definition.Policy = policy
	}
	return stages, nil
}

func flowInsertPlan(c *command, f *flowRecord, start int, stages []*flowStage) error {
	f.Stages = f.Stages[:start]
	for _, s := range stages {
		s.Dependencies = flowDependencies(f.Stages)
		s.Ref = flowStageBinding(c, f, s)
		d := s.Definition
		if _, err := c.tx.Exec(c.ctx, `INSERT INTO work_stages(id,flow_id,ordinal,generation,workflow_id,definition_id,version,expected_current_version,input,input_ref,max_attempts,policy,dependencies)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`, s.ID, f.ID, s.Ordinal, s.Generation, d.WorkflowID, d.DefinitionID, d.Version, d.ExpectedCurrentVersion, s.Input, s.Ref, d.MaxAttempts, d.Policy, s.Dependencies); err != nil {
			return err
		}
		l := flowLaunch{ID: id(), Stage: s.ID, Key: id(), State: "reserved", Ordinal: s.Ordinal, Generation: s.Generation}
		if _, err := c.tx.Exec(c.ctx, `INSERT INTO work_launches(id,deployment,flow_id,ordinal,generation,stage_id,engine_id)
			VALUES($1,$2,$3,$4,$5,$6,$7)`, l.ID, c.deployment, f.ID, s.Ordinal, s.Generation, s.ID, l.Key); err != nil {
			return err
		}
		s.Launch = l
		f.Stages = append(f.Stages, s)
	}
	return nil
}

func flowCreate(c *command) (M, error) {
	m := c.input
	if !exact(m, "lead_term", "session_id", "stages") || str(m, "lead_term") != c.termID {
		return nil, fail(422, "invalid_flow")
	}
	i, err := c.item(c.itemID)
	if err != nil {
		return nil, err
	}
	if i.State != "working" || i.Frozen {
		return nil, fail(409, "flow_closed")
	}
	if err = c.match("J", i.Revision); err != nil {
		return nil, err
	}
	if err = flowCheckCapacity(c); err != nil {
		return nil, err
	}
	if err = flowRequireSettled(c, i.ID); err != nil {
		return nil, err
	}
	f := &flowRecord{ID: id(), ItemID: i.ID, Lead: c.termID, Session: str(m, "session_id"), Version: 1, Revision: 1, Status: "ready_for_executor", Incarnation: c.incarnation, Delivery: i.NextVersion}
	stages, err := flowStagePlan(c, f, 0, list(m, "stages"))
	if err != nil {
		return nil, err
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	if _, err = c.tx.Exec(c.ctx, `INSERT INTO work_flows(id,item_id,executor_term,session_id,incarnation,delivery_version,status,created_at)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8)`, f.ID, i.ID, f.Lead, f.Session, f.Incarnation, f.Delivery, f.Status, c.now); err != nil {
		return nil, err
	}
	if err = flowInsertPlan(c, f, 0, stages); err != nil {
		return nil, err
	}
	if err = flowFirstGate(c, i, f); err != nil {
		return nil, err
	}
	if err = flowInvalidatePreview(c, i); err != nil {
		return nil, err
	}
	return flowResultFor(f, f.Stages[0]), nil
}

func flowExecute(c *command) (M, error) {
	i, err := c.item(c.itemID)
	if err != nil {
		return nil, err
	}
	flowID := str(c.target, "flow_id")
	if gateID := str(c.target, "gate_id"); gateID != "" {
		flowID, _, _, err = flowGateOwner(c, gateID)
		if err != nil {
			return nil, err
		}
	}
	f, access, err := flowForItem(c, i, flowID)
	if err != nil {
		return nil, err
	}
	if !access && c.kind != "flow.cancel" {
		return nil, fail(404, "unavailable")
	}
	if i.State != "working" || i.Frozen || i.NextVersion != f.Delivery || f.Canceled != nil || flowTerminal(f.Status) && c.kind != "flow.retry" {
		return nil, fail(409, "flow_closed")
	}
	s := f.current()
	if c.kind == "gate.answer" || c.kind == "gate.confirm" {
		if s.Gate == nil || s.Gate.ID != str(c.target, "gate_id") || s.Gate.Revision != f.Revision {
			return nil, fail(409, "gate_closed")
		}
		if err = c.match("G", s.Gate.Version); err != nil {
			return nil, err
		}
	} else if err = c.match("W", f.Version); err != nil {
		return nil, err
	}
	if c.kind == "flow.retry" {
		s = f.stage(str(c.input, "stage_id"))
		if s == nil {
			return nil, fail(409, "generation_changed")
		}
	}
	if c.kind != "gate.answer" && (num(c.input, "plan_revision") != f.Revision || num(c.input, "generation") != s.Generation || str(c.input, "lead_term") != f.Lead) {
		return nil, fail(409, "generation_changed")
	}
	switch c.kind {
	case "flow.question":
		err = flowQuestion(c, i, f, s)
	case "gate.answer":
		err = flowAnswer(c, i, f, s)
	case "gate.confirm":
		err = flowConfirm(c, i, f, s)
	case "flow.retry":
		err = flowRetry(c, i, f, s)
		if err == nil {
			s = f.current()
		}
	default:
		err = flowControl(c, i, f, s)
	}
	if err != nil {
		return nil, err
	}
	if err = c.bump(i); err != nil {
		return nil, err
	}
	return flowResultFor(f, s), nil
}
