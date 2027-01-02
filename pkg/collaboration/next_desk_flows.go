package collaboration

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/workflow"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func init() { deskSource("flows", deskFlows) }

type deskFlow struct {
	flowRecord
	changed  time.Time
	owner    string
	executor bool
	observer string
	term     string
}

func deskFlows(c *command, q deskQuery) ([]deskAction, string, error) {
	if q.Purpose == "desk" && (c.feature("flows") == "disabled" || c.feature("sessions") == "disabled") {
		return nil, "", nil
	}
	fresh, err := deskHasScopes(c)
	if err != nil {
		return nil, "", err
	}
	ordinary := "true"
	if fresh {
		ordinary = "NOT EXISTS(SELECT FROM work_session_scopes sc WHERE sc.session_id=f.session_id)"
	}
	rows, err := q.firstRows(c, `WITH current_terms AS MATERIALIZED (
 SELECT id,item_id,slot FROM work_terms WHERE user_id=$1 AND epoch=$2 AND ended_at IS NULL
 ), candidates AS MATERIALIZED (
 SELECT f.id FROM current_terms t JOIN work_flows f ON f.item_id=t.item_id AND f.executor_term=t.id
 WHERE t.slot='L' AND f.status NOT IN ('stopped','completed','failed_final')
 UNION
 SELECT st.flow_id FROM current_terms t JOIN work_gates g ON g.answer_term=t.id AND g.status='pending' AND g.answer_by>$4
 JOIN work_stages st ON st.id=g.stage_id AND st.is_current
 ), active AS MATERIALIZED (
 SELECT f.id,f.item_id::text,f.executor_term::text,f.session_id::text,f.status,
 f.version,f.plan_revision,f.incarnation,f.delivery_version,f.paused,f.canceled_at,f.created_at,f.next_at,
 f.updated_at,l.user_id::text,l.user_id=$1 AND l.epoch=$2,''::text AS observer,''::text AS term
 FROM candidates eligible JOIN work_flows f ON f.id=eligible.id
 JOIN work_items i ON i.id=f.item_id AND i.state='working' AND i.next_version=f.delivery_version
 JOIN work_terms l ON l.item_id=f.item_id AND l.id=f.executor_term AND l.slot='L' AND l.ended_at IS NULL
 JOIN work_accounts a ON a.user_id=l.user_id AND a.epoch=l.epoch AND a.eligible
 JOIN work_sessions s ON s.id=f.session_id AND s.owner_id=l.user_id AND s.owner_epoch=l.epoch AND s.reserved AND s.state='active'
 JOIN work_terms o ON o.item_id=f.item_id AND o.slot='O' AND o.ended_at IS NULL
 JOIN work_accounts owner ON owner.user_id=o.user_id AND owner.epoch=o.epoch AND owner.eligible
 WHERE f.status NOT IN ('stopped','completed','failed_final') AND f.incarnation=$3 AND f.canceled_at IS NULL
 AND i.frozen_at IS NULL AND i.closed_at IS NULL AND i.cleared_at IS NULL
 AND (i.body_until IS NULL OR i.body_until>$4) AND (i.hold_until IS NULL OR i.hold_until>$4)
 AND NOT EXISTS(SELECT FROM work_flow_interrupts b WHERE b.flow_id=f.id)
 AND (l.user_id=$1 AND l.epoch=$2 OR EXISTS(
 SELECT FROM work_stages st JOIN work_gates g ON g.stage_id=st.id AND g.status='pending'
 JOIN current_terms t ON t.id=g.answer_term AND t.item_id=i.id
 WHERE st.flow_id=f.id AND st.is_current AND g.answer_by>$4))
 AND `+ordinary+` AND ($5::uuid[] IS NULL AND ($6::uuid IS NULL OR f.id>$6) OR f.id=ANY($5))
 ), pending AS (
 SELECT DISTINCT ON (f.id) f.id,f.item_id::text,''::text,''::text,f.status,
 f.version,f.plan_revision,f.incarnation,f.delivery_version,f.paused,f.canceled_at,f.created_at,f.next_at,
 f.updated_at,''::text,false,CASE WHEN t.id=f.executor_term THEN 'executor' ELSE t.slot END,t.id::text
 FROM current_terms t JOIN work_flows f ON f.item_id=t.item_id
 JOIN work_items i ON i.id=f.item_id AND i.cleared_at IS NULL
 WHERE t.slot IN ('L','O') AND f.status NOT IN ('stopped','completed','failed_final')
 AND (f.canceled_at IS NOT NULL OR f.status IN ('stopping','reconciling')
 OR EXISTS(SELECT FROM work_flow_interrupts b WHERE b.flow_id=f.id)
 OR EXISTS(SELECT FROM work_launches u WHERE u.flow_id=f.id AND u.state='unknown'))
 AND ($5::uuid[] IS NULL AND ($6::uuid IS NULL OR f.id>$6) OR f.id=ANY($5))
 AND NOT EXISTS(SELECT FROM active a WHERE a.id=f.id)
 ORDER BY f.id,t.slot
 )
 SELECT * FROM active UNION ALL SELECT * FROM pending ORDER BY id LIMIT $7`, c.actor, c.epoch, c.incarnation, c.now, q.Keys, deskAfter(q), max(q.Limit, len(q.Keys)))
	if err != nil {
		return nil, "", err
	}
	records, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*deskFlow, error) {
		f := &deskFlow{}
		err := row.Scan(&f.ID, &f.ItemID, &f.Lead, &f.Session, &f.Status, &f.Version, &f.Revision, &f.Incarnation, &f.Delivery,
			&f.Paused, &f.Canceled, &f.Created, &f.Next, &f.changed, &f.owner, &f.executor, &f.observer, &f.term)
		return f, err
	})
	if err != nil || len(records) == 0 {
		return nil, "", err
	}
	flows := map[string]*deskFlow{}
	ids, items, details := []string{}, []string{}, []string{}
	for _, f := range records {
		ids = append(ids, f.ID)
		if f.observer != "" {
			continue
		}
		items = append(items, f.ItemID)
		details = append(details, f.ID)
		flows[f.ID] = f
	}
	_, after := deskKeys(q, ids)
	var actors map[string]*item
	var active map[string]bool
	if len(details) > 0 {
		actors, active, err = deskFlowDetails(c, flows, items, details)
		if err != nil {
			return nil, "", err
		}
	}
	result := []deskAction{}
	for _, f := range records {
		if f.observer != "" {
			result = append(result, f.pendingStop())
			continue
		}
		i := actors[f.ItemID]
		if i == nil || i.seat("L") == nil || i.seat("L").ID != f.Lead || i.seat("O") == nil {
			continue
		}
		i.State, i.NextVersion = "working", f.Delivery
		a, ok, err := deskFlowStep(c, i, f, active)
		if err != nil {
			return nil, "", err
		}
		if ok {
			result = append(result, a)
		}
	}
	return result, after, nil
}

func (f *deskFlow) pendingStop() deskAction {
	a := deskAction{
		Key: f.ID, ItemID: f.ItemID, Object: f.ID, Role: f.observer, Route: "flow",
		Target: M{"item_id": f.ItemID, "flow_id": f.ID},
		Since:  f.changed, NextCheck: f.Next, Disposition: "specialist",
		Occurrence: f.ID + "." + f.term, Version: fmt.Sprintf("%d.%s", f.Version, f.Status),
	}
	if f.Status == "stopping" {
		a.Kind, a.Lane = "wait_stop", "waiting"
	} else {
		a.Kind, a.Lane = "verify_execution", "verify"
		a.Verify = M{"realm": "flow", "allowed": []string{"lookup"}, "last_checked_at": nil}
	}
	a.Reason = a.Kind
	return a
}

func deskFlowDetails(c *command, flows map[string]*deskFlow, items, ids []string) (actors map[string]*item, active map[string]bool, err error) {
	batch := &pgx.Batch{}
	batch.Queue(deskAudienceSQL, items)
	batch.Queue(`SELECT s.flow_id::text,s.id::text,s.ordinal,s.generation,s.workflow_id,s.definition_id,
 s.version,s.expected_current_version,s.input,s.input_ref,s.max_attempts,s.policy,s.dependencies,s.status,
 COALESCE(s.run_id::text,''),l.state
 FROM work_stages s JOIN work_launches l ON l.stage_id=s.id AND l.flow_id=s.flow_id
 AND l.deployment=$2 AND l.ordinal=s.ordinal AND l.generation=s.generation
 WHERE s.flow_id=ANY($1::uuid[]) AND s.is_current ORDER BY s.flow_id,s.ordinal`, ids, c.deployment)
	batch.Queue(flowGateSelect+`JOIN work_stages s ON s.id=g.stage_id WHERE s.flow_id=ANY($1::uuid[]) AND s.is_current
 AND g.round=(SELECT max(x.round) FROM work_gates x WHERE x.stage_id=g.stage_id)`, ids)
	batch.Queue(`SELECT g.id::text FROM work_flows f
 JOIN work_stages s ON s.flow_id=f.id AND s.is_current
 JOIN work_gates g ON g.stage_id=s.id AND g.status IN ('pending','answered')
 JOIN work_terms t ON t.item_id=f.item_id AND t.id=g.answer_term AND t.ended_at IS NULL
 JOIN work_session_members m ON m.session_id=f.session_id AND m.id=g.member_id AND m.user_id=t.user_id AND m.epoch=t.epoch
 JOIN work_accounts a ON a.user_id=m.user_id AND a.epoch=m.epoch AND a.eligible
 WHERE f.id=ANY($1::uuid[]) AND m.status='active' AND m.version=3 AND m.ended_at IS NULL`, ids)
	results := c.tx.SendBatch(c.ctx, batch)
	defer func() {
		if closeErr := results.Close(); closeErr != nil {
			actors, active, err = nil, nil, errors.Join(err, closeErr)
		}
	}()
	rows, err := results.Query()
	if err != nil {
		return nil, nil, err
	}
	actors, err = deskAudienceRows(rows)
	if err != nil {
		return nil, nil, err
	}
	rows, err = results.Query()
	if err != nil {
		return nil, nil, err
	}
	stages := map[string]*flowStage{}
	for rows.Next() {
		var flowID string
		var data, deps []byte
		s := &flowStage{}
		d := &s.Definition
		if err = rows.Scan(&flowID, &s.ID, &s.Ordinal, &s.Generation, &d.WorkflowID, &d.DefinitionID, &d.Version, &d.ExpectedCurrentVersion,
			&data, &s.Ref, &d.MaxAttempts, &d.Policy, &deps, &s.Status, &s.Run, &s.Launch.State); err != nil {
			rows.Close()
			return nil, nil, err
		}
		f := flows[flowID]
		if f == nil || s.Ordinal != int64(len(f.Stages)+1) || flowDecode(data, &s.Input) != nil || flowDecode(deps, &s.Dependencies) != nil {
			rows.Close()
			return nil, nil, fail(503, "inconsistent_flow")
		}
		f.Stages = append(f.Stages, s)
		stages[s.ID] = s
	}
	if err = rows.Err(); err != nil {
		return nil, nil, err
	}
	if len(stages) < len(flows) {
		return nil, nil, fail(503, "inconsistent_flow")
	}

	rows, err = results.Query()
	if err != nil {
		return nil, nil, err
	}
	gates, err := pgx.CollectRows(rows, flowLoadGate)
	if err != nil {
		return nil, nil, err
	}
	for _, g := range gates {
		if stages[g.Stage] == nil {
			return nil, nil, fail(503, "inconsistent_flow")
		}
		stages[g.Stage].Gate = g
	}

	rows, err = results.Query()
	if err != nil {
		return nil, nil, err
	}
	members, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, nil, err
	}
	active = map[string]bool{}
	for _, v := range members {
		active[v] = true
	}
	return actors, active, nil
}

func deskFlowStep(c *command, i *item, f *deskFlow, active map[string]bool) (deskAction, bool, error) {
	var a deskAction
	if len(f.Stages) == 0 {
		return a, false, fail(503, "inconsistent_flow")
	}
	s := f.current()
	g := s.Gate
	if g.expired(c.now) {
		return a, false, nil
	}
	a.Key, a.ItemID, a.Object, a.Role, a.Route = f.ID, f.ItemID, f.ID, "executor", "flow"
	a.Target = M{"item_id": i.ID, "flow_id": f.ID, "stage_id": s.ID, "generation": s.Generation, "plan_revision": f.Revision}
	a.Since, a.NextCheck, a.Condition = f.changed, f.Next, fmt.Sprint("W", f.Version)
	state := f.Status
	if !flowDetailEnabled(c) {
		if !f.executor {
			return a, false, nil
		}
		a.Occurrence, a.Version = f.ID+f.Lead, fmt.Sprint(f.Version)
		a.Kind, a.Lane, a.Disposition, a.Reason = "verify_execution", "verify", "specialist", "flow_unavailable"
		a.Allowed = deskLegal(c, "flow.cancel")
		return a, true, nil
	}
	if state == "planning" || state == "waiting_decision" || state == "ready_for_executor" {
		if state != "planning" {
			if g == nil || g.Answer != "" && (!active[g.ID] || i.byTerm(g.Answer) == nil || i.byTerm(g.Answer).UserID == f.owner) {
				return a, false, nil
			}
			if g.Status != "pending" && g.Status != "answered" || flowVerifyGate(c, i, &f.flowRecord, s) != nil {
				return a, false, nil
			}
		}
		if c.runtime == nil {
			return a, false, fail(503, "source_unavailable")
		}
		policy, err := workflow.NewService(c.pool, c.runtime).CheckWorkStageSnapshot(c.ctx, c.tx, uuid.MustParse(f.owner), s.Definition)
		if err != nil && !errors.Is(err, workflow.ErrWorkStageChanged) {
			return a, false, err
		}
		if err != nil || policy != s.Definition.Policy {
			if !f.executor {
				return a, false, nil
			}
			state = "needs_replan"
		}
	}
	allowed := deskLegal(c, flowActions(i, &f.flowRecord)...)
	if state == "needs_replan" && state != f.Status {
		allowed = slices.DeleteFunc(allowed, func(s string) bool { return s == "gate.confirm" || s == "flow.question" })
	}
	if state == "waiting_decision" {
		state = "pending"
		if !f.executor {
			t := i.byTerm(g.Answer)
			if f.Paused || g.Status != "pending" || t == nil || !active[g.ID] || t.UserID != c.actor || t.Epoch != c.epoch {
				return a, false, nil
			}
			a.Role = "approver"
			allowed = deskLegal(c, "gate.answer")
		} else {
			allowed = slices.DeleteFunc(allowed, func(s string) bool { return s == "flow.retry" })
		}
		a.Hard = inboxTime(g.AnswerBy)
		a.Since = g.Created
	} else if !f.executor {
		return a, false, nil
	}
	if state == "ready_for_executor" {
		if g.Status != "answered" {
			return a, false, nil
		}
		a.Since, a.Hard = inboxTime(g.Answered), inboxTime(g.ConfirmBy)
	}
	a.Kind, a.Lane = deskStep(state, f.Paused, allowed)
	a.Allowed = allowed
	if a.Lane == "verify" || a.Kind == "wait_stop" || a.Kind == "wait_execution" {
		a.Allowed = slices.DeleteFunc(a.Allowed, func(kind string) bool { return kind != "flow.cancel" })
		a.Reason = a.Kind
		if a.Lane == "verify" {
			a.Disposition = "specialist"
			a.Verify = M{"realm": "flow", "allowed": []string{"lookup"}, "last_checked_at": nil}
		}
	}
	a.Occurrence = fmt.Sprintf("%s.%s.%s.%d.%d.%d", f.ID, f.Lead, s.ID, s.Generation, f.Revision, f.Version)
	a.Version = fmt.Sprintf("%d.%s.%t", f.Version, state, f.Paused)
	if g != nil {
		a.Occurrence += fmt.Sprintf(".%s.%d", g.ID, g.Round)
		a.Version += "." + fmt.Sprint(g.Version)
		if a.Kind == "answer" || a.Kind == "confirm" {
			a.Route, a.Object, a.Condition = "gate", g.ID, fmt.Sprint("G", g.Version)
			a.Target["gate_id"] = g.ID
		}
	}
	return a, true, nil
}
