package collaboration

import (
	"bytes"
	"crypto/hmac"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/OpenLinker-ai/openlinker-core/pkg/workflow"
)

func flowAudience(i *item, answer string) M {
	ref := i.seat("L").PersonRef
	m := M{"executor_ref": ref, "workflow_owner_ref": ref, "agent_owner_ref": ref, "answerer_ref": nil,
		"environment": "private_workflow", "retention": "workflow_policy", "send_note": false}
	if t := i.byTerm(answer); t != nil {
		m["answerer_ref"] = t.PersonRef
	}
	return m
}

func flowGateBinding(c *command, f *flowRecord, s *flowStage, g *flowGate) string {
	instant := func(t *time.Time) any {
		if t == nil {
			return nil
		}
		return t.UnixMicro()
	}
	return c.digest("flow.gate", []any{f.ID, f.Session, f.Lead, s.ID, s.Ref, g.ID, g.Round, g.Revision, g.Upstream, g.Answer, g.Member,
		g.Question, g.Evidence, g.Options, g.Audience, g.Created.UnixMicro(), instant(g.Material), instant(g.AnswerBy)})
}

func flowStoreGate(c *command, i *item, f *flowRecord, s *flowStage, g *flowGate) error {
	g.Audience = flowAudience(i, g.Answer)
	g.Binding = flowGateBinding(c, f, s, g)
	_, err := c.tx.Exec(c.ctx, `INSERT INTO work_gates(id,stage_id,round,plan_revision,upstream_generation,answer_term,member_id,
		actual_audience,question,evidence,options,binding,choice,created_at,material_until,answer_by,answered_at,confirm_by,status)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19)`,
		g.ID, s.ID, g.Round, g.Revision, g.Upstream, nullableID(g.Answer), nullableID(g.Member), g.Audience, g.Question, g.Evidence, g.Options, g.Binding, g.Choice,
		g.Created, g.Material, g.AnswerBy, g.Answered, g.ConfirmBy, g.Status)
	if err != nil {
		return err
	}
	s.Gate = g
	if g.Status == "answered" {
		return flowStageStatus(c, s, "ready_for_executor")
	}
	return flowStageStatus(c, s, "waiting_decision")
}

func flowFirstGate(c *command, i *item, f *flowRecord) error {
	s := f.Stages[0]
	if err := c.resample(); err != nil {
		return err
	}
	now := c.now
	until := flowCutoff(now, 24*time.Hour, nil)
	choice := "confirm"
	g := &flowGate{ID: id(), Stage: s.ID, Round: 1, Revision: f.Revision, Version: 1, Created: now, Answered: &now, ConfirmBy: &until,
		Choice: &choice, Status: "answered", Options: []any{M{"label": choice, "input": s.Input}}}
	return flowStoreGate(c, i, f, s, g)
}

func flowVerifyPlan(c *command, f *flowRecord, current *flowStage) error {
	for n, s := range f.Stages {
		if !bytes.Equal(canonical(s.Dependencies), canonical(flowDependencies(f.Stages[:n]))) ||
			!hmac.Equal([]byte(s.Ref), []byte(flowStageBinding(c, f, s))) ||
			s.Ordinal < current.Ordinal && (s.Status != "success" || s.Run == "" || s.Launch.State != "bound" || s.Gate == nil || s.Gate.Status != "consumed") ||
			s.Ordinal > current.Ordinal && (s.Status != "planning" || s.Run != "" || s.Launch.State != "reserved") {
			return fail(409, "generation_changed")
		}
	}
	if current.Launch.State != "reserved" || current.Run != "" {
		return fail(409, "flow_not_ready")
	}
	return nil
}

func flowVerifyGate(c *command, i *item, f *flowRecord, s *flowStage) error {
	if err := flowVerifyPlan(c, f, s); err != nil {
		return err
	}
	g := s.Gate
	if g == nil || g.Stage != s.ID || g.Revision != f.Revision || !hmac.Equal([]byte(g.Binding), []byte(flowGateBinding(c, f, s, g))) ||
		!bytes.Equal(canonical(g.Audience), canonical(flowAudience(i, g.Answer))) {
		return fail(409, "gate_closed")
	}
	if s.Ordinal == 1 {
		if g.Answer != "" || g.Member != "" || g.Upstream != nil || g.Round != 1 || len(g.Options) != 1 || !bytes.Equal(canonical(g.Options), canonical([]any{M{"label": "confirm", "input": s.Input}})) {
			return fail(409, "gate_closed")
		}
	} else if g.Answer == "" || g.Member == "" || g.Upstream == nil || *g.Upstream != f.Stages[s.Ordinal-2].Generation {
		return fail(409, "generation_changed")
	}
	return nil
}

func flowCurrentDefinition(c *command, lead string, s *flowStage) error {
	policy, err := flowPolicy(c, lead, s)
	if err != nil {
		return err
	}
	if policy != s.Definition.Policy {
		return fail(409, "needs_replan")
	}
	return c.resample()
}

func (g *flowGate) expired(now time.Time) bool {
	return g != nil && (g.Status == "pending" && reached(now, g.AnswerBy) || g.Status == "answered" && reached(now, g.ConfirmBy))
}

func flowOptions(raw []any) bool {
	if len(raw) < 1 || len(raw) > 10 {
		return false
	}
	seen := map[string]bool{}
	for _, v := range raw {
		o, _ := v.(M)
		label, input := str(o, "label"), obj(o, "input")
		if !exact(o, "label", "input") || !validText(label, 120) || seen[label] || input == nil || !flowValidateInput(input) {
			return false
		}
		seen[label] = true
	}
	return true
}

func flowSelection(g *flowGate, label string) M {
	for _, v := range g.Options {
		o, _ := v.(M)
		if str(o, "label") == label {
			return obj(o, "input")
		}
	}
	return nil
}

func flowQuestion(c *command, i *item, f *flowRecord, s *flowStage) error {
	m := c.input
	if !exact(m, "lead_term", "generation", "plan_revision", "upstream_generation", "answer_term", "question", "evidence", "options", "material_until") ||
		!validText(str(m, "question"), 1000) || !validText(str(m, "evidence"), 1000) || !flowOptions(list(m, "options")) {
		return fail(422, "invalid_flow")
	}
	if f.Paused {
		return fail(409, "flow_paused")
	}
	if f.Status != "planning" || s.Status != "planning" || s.Ordinal < 2 || s.ID != str(c.target, "stage_id") {
		return fail(409, "flow_not_ready")
	}
	if err := flowVerifyPlan(c, f, s); err != nil {
		return err
	}
	upstream := f.Stages[s.Ordinal-2].Generation
	if num(m, "upstream_generation") != upstream {
		return fail(409, "generation_changed")
	}
	l, t := i.seat("L"), i.byTerm(str(m, "answer_term"))
	if t == nil || t.UserID == l.UserID {
		return fail(404, "unavailable")
	}
	member, err := sessionFlowAccess(c, f.Session, l.UserID, l.Epoch, t.UserID, t.Epoch, "")
	if err != nil {
		return err
	}
	if err = flowCurrentDefinition(c, l.UserID, s); err != nil {
		return err
	}
	if err = flowRequireIdle(c, f); err != nil {
		return err
	}
	if err = c.resample(); err != nil {
		return err
	}
	question, evidence := str(m, "question"), str(m, "evidence")
	g := &flowGate{ID: id(), Stage: s.ID, Round: 1, Version: 1, Revision: f.Revision, Upstream: &upstream, Answer: t.ID, Member: member, Created: c.now,
		Question: &question, Evidence: &evidence, Options: list(m, "options"), Status: "pending"}
	if s.Gate != nil {
		if s.Gate.Status != "supplement" {
			return fail(409, "gate_closed")
		}
		g.Round = s.Gate.Round + 1
	}
	if m["material_until"] != nil {
		material, err := time.Parse(time.RFC3339Nano, str(m, "material_until"))
		if err != nil {
			return fail(422, "invalid_flow")
		}
		material = material.UTC().Truncate(time.Microsecond)
		if !c.now.Before(material) {
			return fail(410, "gate_expired")
		}
		g.Material = &material
	}
	until := flowCutoff(g.Created, 48*time.Hour, g.Material)
	g.AnswerBy = &until
	if err = flowStoreGate(c, i, f, s, g); err != nil {
		return err
	}
	return flowUpdate(c, f, "waiting_decision")
}

func flowAnswer(c *command, i *item, f *flowRecord, s *flowStage) error {
	m, g := c.input, s.Gate
	if !exact(m, "answer_term", "outcome", "choice", "note") || m["note"] != nil && !validText(str(m, "note"), 1000) {
		return fail(422, "invalid_flow")
	}
	if g.Answer == "" || g.Answer != c.termID || str(m, "answer_term") != g.Answer {
		return fail(404, "unavailable")
	}
	if f.Status != "waiting_decision" || s.Status != "waiting_decision" || g.Status != "pending" || g.AnswerBy == nil {
		return fail(409, "gate_closed")
	}
	if err := flowVerifyGate(c, i, f, s); err != nil {
		return err
	}
	if err := flowCurrentDefinition(c, i.seat("L").UserID, s); err != nil {
		return err
	}
	status := ""
	switch str(m, "outcome") {
	case "select":
		if flowSelection(g, str(m, "choice")) == nil {
			return fail(422, "invalid_flow")
		}
		status = "answered"
	case "supplement", "reject":
		if m["choice"] != nil {
			return fail(422, "invalid_flow")
		}
		status = "supplement"
		if str(m, "outcome") == "reject" {
			status = "rejected"
		}
	default:
		return fail(422, "invalid_flow")
	}
	if err := c.resample(); err != nil {
		return err
	}
	if !flowCanAnswer(c.now, *g.AnswerBy) {
		return fail(410, "gate_expired")
	}
	var confirm *time.Time
	if status == "answered" {
		t := flowCutoff(c.now, 24*time.Hour, g.Material)
		confirm = &t
	}
	tag, err := c.tx.Exec(c.ctx, `UPDATE work_gates SET status=$2,version=version+1,answered_at=$3,confirm_by=$4,choice=$5,note=$6
		WHERE id=$1 AND status='pending' AND version=$7 AND clock_timestamp()<answer_by`, g.ID, status, c.now, confirm, m["choice"], m["note"], g.Version)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fail(410, "gate_expired")
	}
	g.Status = status
	g.Version++
	if status == "rejected" {
		return flowSeal(c, f, "closed")
	}
	next := "planning"
	if status == "answered" {
		next = "ready_for_executor"
	}
	if err = flowStageStatus(c, s, next); err != nil {
		return err
	}
	return flowUpdate(c, f, next)
}

func flowConfirm(c *command, i *item, f *flowRecord, s *flowStage) error {
	if !exact(c.input, "lead_term", "generation", "plan_revision") {
		return fail(422, "invalid_flow")
	}
	g := s.Gate
	if f.Status == "needs_replan" {
		return fail(409, "needs_replan")
	}
	if f.Status != "ready_for_executor" || s.Status != "ready_for_executor" || g.Status != "answered" || g.ConfirmBy == nil || g.Choice == nil {
		return fail(409, "gate_closed")
	}
	if err := flowVerifyGate(c, i, f, s); err != nil {
		return err
	}
	input := flowSelection(g, *g.Choice)
	if input == nil {
		return fail(409, "gate_closed")
	}
	if err := flowCheckCapacity(c); err != nil {
		return err
	}
	if err := flowRequireIdle(c, f); err != nil {
		return err
	}
	if err := c.resample(); err != nil {
		return err
	}
	switch flowRelease(c.now, *g.ConfirmBy, f.Paused, s.Current != nil && *s.Current == int64(s.Definition.Version), true, false) {
	case "expired":
		return fail(410, "gate_expired")
	case "paused":
		return fail(409, "flow_paused")
	case "needs_replan":
		return fail(409, "needs_replan")
	case "ready":
	default:
		return fail(409, "gate_closed")
	}
	if c.runtime == nil {
		return fail(503, "engine_unavailable")
	}
	l := &s.Launch
	ref := c.digest("flow.input", []any{g.Binding, *g.Choice, input})
	if l.Gate != "" && l.Gate != g.ID || l.Ref != "" && l.Ref != ref {
		return fail(409, "generation_changed")
	}
	engine := workflow.NewService(c.pool, c.runtime)
	err := engine.QueueWorkStage(c.ctx, c.tx, uuid.MustParse(c.actor), uuid.MustParse(l.Key), s.Definition, input, *g.ConfirmBy)
	switch {
	case errors.Is(err, workflow.ErrWorkStageExpired):
		return fail(410, "gate_expired")
	case errors.Is(err, workflow.ErrWorkStageChanged):
		return fail(409, "needs_replan")
	case errors.Is(err, workflow.ErrWorkStageConflict), errors.Is(err, workflow.ErrWorkStageBusy):
		return fail(409, "flow_not_ready")
	case err != nil:
		return err
	}
	if err = c.resample(); err != nil {
		return err
	}
	if !c.now.Before(*g.ConfirmBy) {
		return fail(410, "gate_expired")
	}
	tag, err := c.tx.Exec(c.ctx, `UPDATE work_gates SET status='consumed',version=version+1,consumed_at=$2
		WHERE id=$1 AND version=$3 AND status='answered' AND clock_timestamp()<confirm_by`, g.ID, c.now, g.Version)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fail(410, "gate_expired")
	}
	tag, err = c.tx.Exec(c.ctx, `UPDATE work_launches SET state='bound',gate_id=$2,input_ref=$3,run_id=engine_id,observed_at=clock_timestamp()
		WHERE id=$1 AND state='reserved' AND deployment=$4 AND engine_id=$5`, l.ID, g.ID, ref, c.deployment, l.Key)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fail(409, "generation_changed")
	}
	if _, err = c.tx.Exec(c.ctx, "UPDATE work_stages SET status='running',run_id=$2 WHERE id=$1", s.ID, l.Key); err != nil {
		return err
	}
	g.Status = "consumed"
	s.Status, s.Run = "running", l.Key
	l.State, l.Run, l.Ref, l.Gate = "bound", l.Key, ref, g.ID
	return flowUpdate(c, f, "running")
}
