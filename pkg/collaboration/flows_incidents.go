package collaboration

import (
	"time"

	"github.com/jackc/pgx/v5"
)

func flowForget(c *command, itemID string) error {
	ids, err := flowIDs(c, `SELECT id::text FROM work_flows WHERE item_id=$1 ORDER BY id FOR UPDATE`, itemID)
	if err != nil {
		return err
	}
	for _, flowID := range ids {
		f, err := flowLoad(c, flowID)
		if err != nil {
			return err
		}
		if !flowTerminal(f.Status) {
			if err = flowSeal(c, f, "closed"); err != nil {
				return err
			}
		}
		if _, err = c.tx.Exec(c.ctx, `INSERT INTO work_flow_incidents(engine_id,created_at,observed_at,attempts,escalated_at,next_at)
			SELECT l.engine_id,COALESCE(min(s.created_at),l.created_at),max(s.observed_at),COALESCE(max(s.attempts),0),min(s.escalated_at),
				LEAST(COALESCE(min(s.next_at),clock_timestamp()),clock_timestamp()+interval '24 hours')
			FROM work_launches l LEFT JOIN work_stops s ON s.launch_id=l.id AND s.status NOT IN ('stopped','natural','absent')
			WHERE l.flow_id=$1 AND (s.id IS NOT NULL OR l.state='unknown') GROUP BY l.engine_id,l.created_at
			ON CONFLICT(engine_id) DO NOTHING`, flowID); err != nil {
			return err
		}
		if _, err = c.tx.Exec(c.ctx, "DELETE FROM work_flow_interrupts WHERE flow_id=$1", flowID); err != nil {
			return err
		}
		if _, err = c.tx.Exec(c.ctx, "DELETE FROM work_flows WHERE id=$1", flowID); err != nil {
			return err
		}
	}
	return nil
}

func flowHandoff(c *command, ticket, key string) error {
	err := pgx.BeginFunc(c.ctx, c.tx, func(tx pgx.Tx) error {
		var receipt string
		if err := tx.QueryRow(c.ctx, `INSERT INTO workflow_stage_incidents(engine_id,next_at)
			VALUES($1,clock_timestamp()+interval '24 hours') ON CONFLICT(engine_id) DO UPDATE SET engine_id=excluded.engine_id RETURNING id::text`, key).Scan(&receipt); err != nil {
			return err
		}
		tag, err := tx.Exec(c.ctx, `UPDATE work_flow_incidents SET receipt=$3,engine_id=NULL,closed_at=clock_timestamp()
			WHERE id=$1 AND engine_id=$2 AND closed_at IS NULL`, ticket, key, receipt)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return fail(503, "stop_handoff_required")
		}
		return nil
	})
	if err == nil || retryTransaction(err) || c.ctx.Err() != nil {
		return err
	}
	_, err = c.tx.Exec(c.ctx, `UPDATE work_flow_incidents SET escalated_at=COALESCE(escalated_at,clock_timestamp()),observed_at=clock_timestamp(),
		next_at=clock_timestamp()+interval '1 minute' WHERE id=$1 AND closed_at IS NULL`, ticket)
	return err
}

func flowIncidentClosed(c *command, key string) (bool, error) {
	var facts flowEvidence
	err := pgx.BeginFunc(c.ctx, c.tx, func(tx pgx.Tx) error {
		local := *c
		local.tx = tx
		var err error
		facts, err = flowEngine(&local, key, "", true)
		return err
	})
	if err != nil {
		if retryTransaction(err) || c.ctx.Err() != nil {
			return false, err
		}
		return false, nil
	}
	status := flowObservation("bound", facts.engine, facts.children, true, false)
	return status == "stopped" || status == "natural", nil
}

func flowIncidentTick(c *command) error {
	type incident struct {
		ID, Key         string
		Created, Opened time.Time
		Attempts        int
	}
	rows, err := c.tx.Query(c.ctx, `SELECT id::text,engine_id::text,created_at,opened_at,attempts FROM work_flow_incidents
		WHERE closed_at IS NULL AND (next_at<=clock_timestamp() OR (opened_at<=clock_timestamp()-interval '696 hours'
			AND (observed_at IS NULL OR observed_at<opened_at+interval '696 hours')))
		ORDER BY opened_at,next_at,id LIMIT 32 FOR UPDATE SKIP LOCKED`)
	if err != nil {
		return err
	}
	tickets, err := pgx.CollectRows(rows, pgx.RowToStructByPos[incident])
	if err != nil {
		return err
	}
	for _, ticket := range tickets {
		done, err := flowIncidentClosed(c, ticket.Key)
		if err != nil {
			return err
		}
		if err = c.resample(); err != nil {
			return err
		}
		if done {
			_, err = c.tx.Exec(c.ctx, `UPDATE work_flow_incidents SET closed_at=$2,observed_at=$2,engine_id=NULL WHERE id=$1`, ticket.ID, c.now)
		} else if !c.now.Before(ticket.Opened.Add(29 * 24 * time.Hour)) {
			err = flowHandoff(c, ticket.ID, ticket.Key)
		} else {
			next, escalate := flowReviewAt(ticket.Created, c.now, ticket.Attempts)
			_, err = c.tx.Exec(c.ctx, `UPDATE work_flow_incidents SET observed_at=$2,next_at=LEAST($3,opened_at+interval '696 hours'),
				attempts=attempts+1,escalated_at=CASE WHEN $4 THEN COALESCE(escalated_at,$2) ELSE escalated_at END WHERE id=$1`, ticket.ID, c.now, next, escalate)
		}
		if err != nil {
			return err
		}
	}
	type engineTicket struct{ ID, Key string }
	rows, err = c.tx.Query(c.ctx, `SELECT id::text,engine_id::text FROM workflow_stage_incidents WHERE closed_at IS NULL
		AND next_at<=clock_timestamp() ORDER BY next_at,id LIMIT 32 FOR UPDATE SKIP LOCKED`)
	if err != nil {
		return err
	}
	engineTickets, err := pgx.CollectRows(rows, pgx.RowToStructByPos[engineTicket])
	if err != nil {
		return err
	}
	for _, ticket := range engineTickets {
		done, err := flowIncidentClosed(c, ticket.Key)
		if err != nil {
			return err
		}
		if _, err = c.tx.Exec(c.ctx, `UPDATE workflow_stage_incidents SET observed_at=clock_timestamp(),next_at=clock_timestamp()+interval '24 hours',
			closed_at=CASE WHEN $2 THEN clock_timestamp() END WHERE id=$1`, ticket.ID, done); err != nil {
			return err
		}
	}
	if _, err = c.tx.Exec(c.ctx, `DELETE FROM workflow_stage_incidents WHERE closed_at<=clock_timestamp()-interval '168 hours'`); err != nil {
		return err
	}
	_, err = c.tx.Exec(c.ctx, `DELETE FROM work_flow_incidents WHERE closed_at IS NOT NULL AND opened_at<=clock_timestamp()-interval '720 hours'`)
	return err
}
