package collaboration

import (
	"crypto/hmac"
	"errors"
	"sort"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workflow"
)

type flowEvidence struct {
	engine, children string
	stops            map[uuid.UUID]string
}

func flowEngine(c *command, key, launchID string, stop bool) (flowEvidence, error) {
	out := flowEvidence{children: "unknown"}
	runID, err := uuid.Parse(key)
	if err != nil {
		return out, err
	}
	var owner uuid.UUID
	err = c.tx.QueryRow(c.ctx, `SELECT r.user_id,r.status FROM workflow_runs r
		JOIN workflow_private_runs k ON k.run_id=r.id WHERE r.id=$1 FOR UPDATE OF r`, runID).Scan(&owner, &out.engine)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, nil
	}
	if err != nil {
		return out, err
	}
	if stop && (out.engine == "pending" || out.engine == "running" || out.engine == "paused") {
		if err = workflow.NewService(c.pool, c.runtime).StopWorkStage(c.ctx, c.tx, owner, runID); err != nil {
			return out, err
		}
		if err = c.tx.QueryRow(c.ctx, "SELECT status FROM workflow_runs WHERE id=$1", runID).Scan(&out.engine); err != nil {
			return out, err
		}
	}
	rows, err := c.tx.Query(c.ctx, `WITH RECURSIVE children(id) AS (
		SELECT run_id FROM workflow_private_children WHERE workflow_run_id=$1
		UNION SELECT run_id FROM workflow_step_launches WHERE workflow_run_id=$1 AND run_id IS NOT NULL
		UNION SELECT run_id FROM workflow_run_steps WHERE workflow_run_id=$1 AND run_id IS NOT NULL
		UNION SELECT child_run_id FROM work_stops WHERE launch_id=$2 AND child_run_id IS NOT NULL
	), tree(id) AS (
		SELECT id FROM children UNION SELECT next.id FROM tree t CROSS JOIN LATERAL (
			SELECT child_run_id AS id FROM run_delegations WHERE parent_run_id=t.id
			UNION ALL SELECT run_id FROM run_mcp_tool_calls WHERE parent_run_id=t.id
		) next
	) SELECT id FROM tree ORDER BY id`, runID, nullableID(launchID))
	if err != nil {
		return out, err
	}
	children, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return out, err
	}
	unproven := map[uuid.UUID]bool{}
	if stop {
		for _, child := range children {
			err = runtime.StopWorkFlowChild(c.ctx, c.tx, runID, child)
			if errors.Is(err, runtime.ErrWorkflowChildStopFenceRejected) {
				unproven[child] = true
				continue
			}
			if err != nil {
				return out, err
			}
		}
	}
	out.stops, err = runtime.WorkFlowChildStops(c.ctx, c.tx, children)
	if err != nil {
		return out, err
	}
	out.children = "confirmed"
	var pending, doubt bool
	if err = c.tx.QueryRow(c.ctx, `SELECT
		EXISTS(SELECT FROM workflow_step_stops WHERE workflow_run_id=$1 AND state IN ('requested','stopping'))
		OR EXISTS(SELECT FROM workflow_run_cancellations WHERE workflow_run_id=$1 AND state IN ('requested','stopping')),
		EXISTS(SELECT FROM workflow_step_stops WHERE workflow_run_id=$1 AND state='unconfirmed')
		OR EXISTS(SELECT FROM workflow_run_cancellations WHERE workflow_run_id=$1 AND state='unconfirmed')
		OR EXISTS(SELECT FROM workflow_step_launches WHERE workflow_run_id=$1 AND legacy_orphan)
		OR EXISTS(SELECT FROM workflow_run_steps WHERE workflow_run_id=$1 AND legacy_unfinished)`, runID).Scan(&pending, &doubt); err != nil {
		return out, err
	}
	if pending {
		out.children = "pending"
	}
	if doubt || out.engine == "success" && len(children) == 0 {
		out.children = "unknown"
	}
	for _, child := range children {
		if unproven[child] {
			out.stops[child] = "unknown"
		}
		switch out.stops[child] {
		case "natural", "stopped":
		case "requested", "sent", "stopping":
			if out.children != "unknown" {
				out.children = "pending"
			}
		default:
			out.children = "unknown"
		}
	}
	return out, nil
}

func flowLookupLaunch(c *command, l *flowLaunch) error {
	if l.State != "unknown" || l.Gate == "" || l.Ref == "" {
		return nil
	}
	var binding, choice string
	var raw []byte
	err := c.tx.QueryRow(c.ctx, `SELECT g.binding,g.choice,r.input FROM workflow_private_runs p JOIN workflow_runs r ON r.id=p.run_id
		JOIN work_stages s ON s.id=$2 AND s.is_current AND r.workflow_id=s.workflow_id AND r.workflow_version_id=s.definition_id AND r.max_attempts=s.max_attempts
		JOIN work_flows f ON f.id=s.flow_id JOIN work_terms t ON t.id=f.executor_term AND t.user_id=r.user_id
		JOIN work_gates g ON g.stage_id=s.id AND g.id=$3 AND g.status='consumed' AND g.plan_revision=f.plan_revision
		JOIN work_launches l ON l.stage_id=s.id AND l.engine_id=p.run_id AND l.deployment=$4 AND l.gate_id=g.id
		WHERE p.run_id=$1 AND EXISTS(SELECT FROM jsonb_array_elements(g.options) o WHERE o->>'label'=g.choice AND o->'input'=r.input)
		`, l.Key, l.Stage, l.Gate, c.deployment).Scan(&binding, &choice, &raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	var input M
	if err = flowDecode(raw, &input); err != nil {
		return err
	}
	expected := c.digest("flow.input", []any{binding, choice, input})
	if !hmac.Equal([]byte(l.Ref), []byte(expected)) {
		return nil
	}
	if _, err := c.tx.Exec(c.ctx, `UPDATE work_launches SET state='bound',run_id=engine_id,observed_at=clock_timestamp() WHERE id=$1 AND state='unknown'`, l.ID); err != nil {
		return err
	}
	if _, err := c.tx.Exec(c.ctx, `UPDATE work_stages SET run_id=$2,status='running' WHERE id=$1 AND run_id IS NULL`, l.Stage, l.Key); err != nil {
		return err
	}
	l.State, l.Run = "bound", l.Key
	return nil
}

func flowRequireIdle(c *command, f *flowRecord) error {
	launches, err := flowLaunches(c, f.ID, true)
	if err != nil {
		return err
	}
	for _, l := range launches {
		switch l.State {
		case "reserved", "sealed":
			var exists bool
			if err = c.tx.QueryRow(c.ctx, `SELECT EXISTS(SELECT FROM workflow_runs WHERE id=$1)`, l.Key).Scan(&exists); err != nil {
				return err
			}
			if exists {
				return fail(409, "flow_not_ready")
			}
		case "bound":
			facts, err := flowEngine(c, l.Key, l.ID, false)
			if err != nil {
				return err
			}
			status := flowObservation(l.State, facts.engine, facts.children, false, false)
			if status != "success" && status != "failed" {
				return fail(409, "flow_not_ready")
			}
			if s := f.stage(l.Stage); s != nil && s.Status == "success" && status != "success" {
				return fail(409, "generation_changed")
			}
		default:
			return fail(409, "flow_not_ready")
		}
	}
	open, err := flowHasOpenStops(c, f.ID)
	if err != nil {
		return err
	}
	if open {
		return fail(409, "flow_not_ready")
	}
	return nil
}

func flowHasOpenStops(c *command, flowID string) (bool, error) {
	var open bool
	err := c.tx.QueryRow(c.ctx, `SELECT EXISTS(SELECT FROM work_stops s JOIN work_launches l ON l.id=s.launch_id
		WHERE l.flow_id=$1 AND s.status NOT IN ('stopped','natural','absent'))`, flowID).Scan(&open)
	return open, err
}

func flowRecordStop(c *command, launchID, child, status string) error {
	var rowID, old string
	var first, due time.Time
	var attempt int
	err := c.tx.QueryRow(c.ctx, `INSERT INTO work_stops(launch_id,child_run_id,status) VALUES($1,$2,$3)
		ON CONFLICT(launch_id,child_run_id) DO UPDATE SET launch_id=excluded.launch_id
		RETURNING id::text,created_at,next_at,attempts,status`, launchID, nullableID(child), status).Scan(&rowID, &first, &due, &attempt, &old)
	if err != nil {
		return err
	}
	if err = c.resample(); err != nil {
		return err
	}
	if attempt > 0 && (old == "stopped" || old == "natural" || old == "absent" || c.now.Before(due) && old == status) {
		return nil
	}
	next, escalate := flowReviewAt(first, c.now, attempt)
	_, err = c.tx.Exec(c.ctx, `UPDATE work_stops SET status=$2,observed_at=$3,next_at=$4,attempts=attempts+1,
		escalated_at=CASE WHEN $5 THEN COALESCE(escalated_at,$3) ELSE escalated_at END WHERE id=$1`, rowID, status, c.now, next, escalate)
	return err
}

func flowRecordEvidence(c *command, l flowLaunch, facts flowEvidence, status string) error {
	if err := flowRecordStop(c, l.ID, "", status); err != nil {
		return err
	}
	children := make([]string, 0, len(facts.stops))
	for child := range facts.stops {
		children = append(children, child.String())
	}
	sort.Strings(children)
	for _, child := range children {
		if err := flowRecordStop(c, l.ID, child, facts.stops[uuid.MustParse(child)]); err != nil {
			return err
		}
	}
	return nil
}
