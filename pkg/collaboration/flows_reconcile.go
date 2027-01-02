package collaboration

import (
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

func flowNext(c *command, f *flowRecord) error {
	if flowTerminal(f.Status) {
		return nil
	}
	next := c.now.Add(time.Minute)
	if f.Status == "reconciling" || f.Status == "stopping" {
		var due *time.Time
		if err := c.tx.QueryRow(c.ctx, `SELECT min(s.next_at) FROM work_stops s JOIN work_launches l ON l.id=s.launch_id
			WHERE l.flow_id=$1 AND s.status NOT IN ('stopped','absent','natural')`, f.ID).Scan(&due); err != nil {
			return err
		}
		if due != nil {
			next = *due
		}
	} else if f.Status == "running" || f.Status == "launching" {
		next = c.now.Add(5 * time.Second)
	}
	if g := f.current().Gate; g != nil {
		if g.Status == "pending" && g.AnswerBy != nil && g.AnswerBy.Before(next) {
			next = *g.AnswerBy
		}
		if g.Status == "answered" && g.ConfirmBy != nil && g.ConfirmBy.Before(next) {
			next = *g.ConfirmBy
		}
	}
	f.Next = next
	_, err := c.tx.Exec(c.ctx, "UPDATE work_flows SET next_at=$2 WHERE id=$1", f.ID, next)
	return err
}

func flowStopLaunch(c *command, l *flowLaunch) (string, error) {
	if l.State == "reserved" {
		var exists bool
		if err := c.tx.QueryRow(c.ctx, "SELECT EXISTS(SELECT FROM workflow_runs WHERE id=$1)", l.Key).Scan(&exists); err != nil {
			return "", err
		}
		l.State = "sealed"
		if exists {
			l.State = "unknown"
		}
		if _, err := c.tx.Exec(c.ctx, `UPDATE work_launches SET state=$2,observed_at=clock_timestamp() WHERE id=$1 AND state='reserved'`, l.ID, l.State); err != nil {
			return "", err
		}
	}
	if err := flowLookupLaunch(c, l); err != nil {
		return "", err
	}
	var facts flowEvidence
	if l.State == "bound" {
		err := pgx.BeginFunc(c.ctx, c.tx, func(tx pgx.Tx) error {
			local := *c
			local.tx = tx
			var err error
			facts, err = flowEngine(&local, l.Key, l.ID, true)
			return err
		})
		if err != nil {
			if retryTransaction(err) || c.ctx.Err() != nil {
				return "", err
			}
			facts = flowEvidence{children: "unknown"}
		}
	}
	status := flowObservation(l.State, facts.engine, facts.children, true, false)
	if err := flowRecordEvidence(c, *l, facts, status); err != nil {
		return "", err
	}
	return status, nil
}

func flowSeal(c *command, f *flowRecord, reason string) error {
	if flowTerminal(f.Status) {
		return nil
	}
	if err := c.resample(); err != nil {
		return err
	}
	if f.Canceled == nil {
		now := c.now
		f.Canceled = &now
		if err := flowUpdate(c, f, "stopping"); err != nil {
			return err
		}
	}
	if _, err := c.tx.Exec(c.ctx, `UPDATE work_gates g SET status=$2,version=g.version+1 FROM work_stages s WHERE s.id=g.stage_id
		AND s.flow_id=$1 AND g.status IN ('pending','answered')`, f.ID, reason); err != nil {
		return err
	}
	for _, s := range f.Stages {
		if g := s.Gate; g != nil && (g.Status == "pending" || g.Status == "answered") {
			g.Status = reason
			g.Version++
		}
	}
	launches, err := flowLaunches(c, f.ID, true)
	if err != nil {
		return err
	}
	next := "stopped"
	for _, l := range launches {
		state, err := flowStopLaunch(c, &l)
		if err != nil {
			return err
		}
		stage := "stopped"
		switch state {
		case "unknown":
			next, stage = "reconciling", "unknown"
		case "requested", "sent", "stopping":
			stage = "stopping"
			if next != "reconciling" {
				next = "stopping"
			}
		}
		if s := f.stage(l.Stage); s != nil {
			s.Launch, s.Run = l, l.Run
			if s.Status != "success" && s.Status != "failed" {
				if err = flowStageStatus(c, s, stage); err != nil {
					return err
				}
			}
		}
	}
	if next == "stopped" {
		open, err := flowHasOpenStops(c, f.ID)
		if err != nil {
			return err
		}
		if open {
			next = "reconciling"
		}
	}
	if next != f.Status {
		if err = flowUpdate(c, f, next); err != nil {
			return err
		}
	}
	return flowNext(c, f)
}

func flowFailStage(c *command, f *flowRecord, s *flowStage) error {
	if err := flowRequireIdle(c, f); err != nil {
		return err
	}
	if err := flowStageStatus(c, s, "failed"); err != nil {
		return err
	}
	for _, later := range f.Stages {
		if later.Ordinal <= s.Ordinal {
			continue
		}
		if later.Launch.State != "reserved" && later.Launch.State != "sealed" {
			return fail(409, "flow_not_ready")
		}
		if _, err := flowStopLaunch(c, &later.Launch); err != nil {
			return err
		}
		if err := flowStageStatus(c, later, "stopped"); err != nil {
			return err
		}
	}
	return flowUpdate(c, f, "failed_final")
}

func flowObserve(c *command, f *flowRecord, s *flowStage) error {
	l := &s.Launch
	if err := flowLookupLaunch(c, l); err != nil {
		return err
	}
	s.Run = l.Run
	var facts flowEvidence
	if l.State == "bound" {
		var err error
		facts, err = flowEngine(c, l.Key, l.ID, false)
		if err != nil {
			return err
		}
	}
	state := flowObservation(l.State, facts.engine, facts.children, false, f.Paused)
	next := "running"
	switch state {
	case "unknown":
		next = "reconciling"
		if err := flowRecordEvidence(c, *l, facts, "unknown"); err != nil {
			return err
		}
		if err := flowStageStatus(c, s, "unknown"); err != nil {
			return err
		}
	case "success", "failed":
		open, err := flowHasOpenStops(c, f.ID)
		if err != nil {
			return err
		}
		if open {
			if err := flowRecordEvidence(c, *l, facts, "natural"); err != nil {
				return err
			}
		}
		if state == "failed" {
			return flowFailStage(c, f, s)
		}
		if err := flowStageStatus(c, s, "success"); err != nil {
			return err
		}
		next = "planning"
		if s.Ordinal == int64(len(f.Stages)) {
			if err := flowRequireIdle(c, f); err != nil {
				return err
			}
			next = "completed"
		}
	case "running", "waiting", "observed":
		if err := flowStageStatus(c, s, "running"); err != nil {
			return err
		}
	default:
		return fail(503, "inconsistent_flow")
	}
	if next != f.Status {
		if err := flowUpdate(c, f, next); err != nil {
			return err
		}
	}
	return flowNext(c, f)
}

func flowRefresh(c *command, i *item, f *flowRecord, access bool) error {
	if flowTerminal(f.Status) {
		return nil
	}
	if !access || f.Canceled != nil || f.Interrupted || i.State != "working" || i.NextVersion != f.Delivery || i.Frozen || f.Incarnation != c.incarnation ||
		c.mode != "on" || c.feature("flows") != "on" || c.feature("sessions") != "on" {
		return flowSeal(c, f, "closed")
	}
	s := f.current()
	if s.Gate.expired(c.now) {
		return flowSeal(c, f, "expired")
	}
	switch f.Status {
	case "reconciling", "launching", "running":
		return flowObserve(c, f, s)
	case "stopping":
		return flowSeal(c, f, "closed")
	case "planning", "waiting_decision", "ready_for_executor":
		if c.runtime != nil {
			err := flowCurrentDefinition(c, i.seat("L").UserID, s)
			if err == nil && s.Gate.expired(c.now) {
				return flowSeal(c, f, "expired")
			}
			if err != nil {
				if p := knownProblem(err); p == nil || p.reason != "needs_replan" {
					return err
				}
				if g := s.Gate; g != nil && (g.Status == "pending" || g.Status == "answered") {
					if _, err = c.tx.Exec(c.ctx, `UPDATE work_gates SET status='closed',version=version+1 WHERE id=$1`, g.ID); err != nil {
						return err
					}
					g.Status = "closed"
					g.Version++
				}
				state, stopErr := flowStopLaunch(c, &s.Launch)
				if stopErr != nil {
					return stopErr
				}
				if state != "absent" {
					return flowSeal(c, f, "closed")
				}
				if err = flowUpdate(c, f, "needs_replan"); err != nil {
					return err
				}
			}
		}
	}
	return flowNext(c, f)
}

func flowEndSession(c *command, sessionID, memberID string) error {
	ids, err := flowIDs(c, `SELECT f.id::text FROM work_flows f WHERE f.session_id=$1
		AND f.status NOT IN ('completed','stopped','failed_final') AND ($2::uuid IS NULL OR EXISTS(
			SELECT FROM work_gates g JOIN work_stages s ON s.id=g.stage_id WHERE s.flow_id=f.id AND s.is_current
			AND g.member_id=$2 AND g.status IN ('pending','answered','consumed'))) ORDER BY f.id FOR UPDATE OF f`, sessionID, nullableID(memberID))
	if err != nil {
		return err
	}
	for _, flowID := range ids {
		f, err := flowLoad(c, flowID)
		if err != nil {
			return err
		}
		if err = flowSeal(c, f, "closed"); err != nil {
			return err
		}
	}
	return nil
}

func flowMode(c *command) error {
	ids, err := flowIDs(c, `SELECT f.id::text FROM work_flows f JOIN work_flow_interrupts x ON x.flow_id=f.id
		WHERE f.canceled_at IS NULL AND f.status NOT IN ('completed','stopped','failed_final')
		ORDER BY f.id LIMIT 32 FOR UPDATE OF f SKIP LOCKED`)
	if err != nil {
		return err
	}
	for _, flowID := range ids {
		f, err := flowLoad(c, flowID)
		if err != nil {
			return err
		}
		if err = flowSeal(c, f, "closed"); err != nil {
			return err
		}
	}
	return nil
}

func flowChange(c *command, i *item, event string) error {
	if event == "body_removed" || event == "expired" {
		return flowForget(c, i.ID)
	}
	var flowID string
	err := c.tx.QueryRow(c.ctx, `SELECT id::text FROM work_flows WHERE item_id=$1 AND status NOT IN ('completed','stopped','failed_final')`, i.ID).Scan(&flowID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	f, access, err := flowForItem(c, i, flowID)
	if err != nil {
		return err
	}
	if !access || f.Interrupted || f.Canceled != nil || i.State != "working" || i.Frozen || i.NextVersion != f.Delivery {
		return flowSeal(c, f, "closed")
	}
	return nil
}

func flowTick(c *command) error {
	defer c.applyAuthority()()
	if err := c.resample(); err != nil {
		return err
	}
	if err := flowMode(c); err != nil {
		return err
	}
	if err := flowIncidentTick(c); err != nil {
		return err
	}
	ids, err := flowIDs(c, `SELECT due.id::text FROM (
		SELECT id,item_id FROM work_flows WHERE status NOT IN ('completed','stopped','failed_final')
		AND next_at<=clock_timestamp() ORDER BY next_at,id LIMIT 32
	) due ORDER BY due.item_id,due.id`)
	if err != nil {
		return err
	}
	for _, flowID := range ids {
		head, err := flowReadHead(c, flowID, false)
		if errors.Is(err, pgx.ErrNoRows) {
			continue
		}
		if err != nil {
			return err
		}
		if head.Canceled != nil {
			f, err := flowLoad(c, flowID)
			if errors.Is(err, pgx.ErrNoRows) {
				continue
			}
			if err != nil {
				return err
			}
			if err = flowSeal(c, f, "closed"); err != nil {
				return err
			}
			continue
		}
		i, err := c.item(head.ItemID)
		if flowGone(err) {
			continue
		}
		if err != nil {
			return err
		}
		f, access, err := flowForItem(c, i, flowID)
		if flowGone(err) {
			continue
		}
		if err != nil {
			return err
		}
		if err = flowRefresh(c, i, f, access); err != nil {
			return err
		}
	}
	return nil
}
