package runtime

import (
	"context"
	"errors"
	"strings"
	"time"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type batchView struct {
	Ref      uuid.UUID       `json:"batch_ref"`
	Revision int64           `json:"revision"`
	State    string          `json:"state"`
	Join     string          `json:"join"`
	Slots    []batchSlotView `json:"slots"`
	Pending  bool            `json:"pending_stop"`
	Next     int64           `json:"next_seq"`
	Events   []batchEvent    `json:"events,omitempty"`
}

type batchSlotView struct {
	Slot     string            `json:"slot"`
	State    string            `json:"state"`
	Run      *uuid.UUID        `json:"run_id,omitempty"`
	Started  *time.Time        `json:"started_at,omitempty"`
	Finished *time.Time        `json:"finished_at,omitempty"`
	Output   map[string]string `json:"output,omitempty"`
	Error    string            `json:"error_code,omitempty"`
}
type batchEvent struct {
	Seq   int64  `json:"seq"`
	Slot  string `json:"slot"`
	State string `json:"state"`
}

func (o batchOwner) getReceipt(ref uuid.UUID) (batchReceipt, error) {
	var result batchReceipt
	err := pgx.BeginFunc(o.ctx, o.pool, func(tx pgx.Tx) error {
		if err := o.identify(tx); err != nil {
			return err
		}
		a, err := lockBatchAuthorization(o.ctx, tx, "deployment_id=$1 AND actor_id=$2 AND authorization_ref=$3", o.cfg.WorkDeploymentID, o.actor, ref)
		if err != nil {
			return err
		}
		result, err = o.receipt(tx, a)
		return err
	})
	return result, err
}

func (o batchOwner) lookup(tx pgx.Tx, locator uuid.UUID) (any, error) {
	ctx := o.ctx
	if locator != uuid.Nil {
		where := "deployment_id=$1 AND actor_id=$2 AND launch_intent=$3"
		if o.kind == "detail" {
			where = "deployment_id=$1 AND actor_id=$2 AND authorization_ref=$3"
		}
		a, err := lockBatchAuthorization(ctx, tx, where, o.cfg.WorkDeploymentID, o.actor, locator)
		if err != nil {
			return nil, err
		}
		return o.receipt(tx, a)
	}
	rows, err := tx.Query(ctx, `SELECT preview_ref FROM runtime_delegation_authorizations
        WHERE deployment_id=$1 AND actor_id=$2 ORDER BY issued_at DESC,preview_ref LIMIT 100`, o.cfg.WorkDeploymentID, o.actor)
	if err != nil {
		return nil, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return nil, err
	}
	items := make([]batchReceipt, 0, len(ids))
	for _, id := range ids {
		a, e := lockBatchAuthorization(ctx, tx, "preview_ref=$1 AND actor_id=$2", id, o.actor)
		if e != nil {
			return nil, e
		}
		r, e := o.receipt(tx, a)
		if e != nil {
			return nil, e
		}
		items = append(items, r)
	}
	return map[string]any{"items": items}, nil
}

func (o batchOwner) receipt(tx pgx.Tx, a batchAuthorization) (batchReceipt, error) {
	out := batchReceipt{Intent: a.intent, Preview: a.preview, Ref: a.ref, Run: a.run, State: a.state, Expires: a.expires.UTC(),
		Start: a.start.UTC(), Finish: a.finish.UTC(), Allowed: []string{"lookup"}}
	var now time.Time
	if err := tx.QueryRow(o.ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
		return out, err
	}
	if (a.state == "authorized" || a.state == "previewed") && !now.Before(a.expires) {
		out.State = "expired"
	}
	if out.State == "authorized" || out.State == "consumed" {
		out.Allowed = append(out.Allowed, "revoke")
		if out.State == "authorized" {
			p, e := batchPolicyFor(o.ctx, tx, a.deployment, o.actor)
			if e == nil {
				e = a.check(o.ctx, tx, p, true, nil)
			}
			if e == nil {
				out.Allowed = append(out.Allowed, "launch")
			} else if !batchDenied(e) {
				return out, e
			}
		}
	}
	if a.run != nil {
		view, err := batchSnapshot(o.ctx, tx, a, nil, 0)
		if err != nil {
			return out, err
		}
		if view != nil {
			out.Batch = view
			out.Pending = view.Pending
		}
	}
	return out, nil
}

func batchDenied(err error) bool {
	return errors.Is(err, errBatchDenied) || errors.Is(err, errBatchExpired) || errors.Is(err, errBatchNotFound)
}

func batchSnapshot(ctx context.Context, tx pgx.Tx, a batchAuthorization, p *batchPolicy, after int64) (*batchView, error) {
	v := batchView{Join: "all"}
	err := tx.QueryRow(ctx, `SELECT batch_ref,revision,state FROM runtime_delegation_batches
        WHERE preview_ref=$1 AND parent_run_id=$2 AND parent_attempt_id=$3`, a.preview, a.run, a.attempt).Scan(&v.Ref, &v.Revision, &v.State)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	v.Next = v.Revision
	type slotRow struct {
		batchSlotView
		target  uuid.UUID
		summary *string
		related bool
	}
	rows, err := tx.Query(ctx, `SELECT s.slot,s.state,s.child_run_id,s.started_at,s.finished_at,s.target_agent_id,
        CASE WHEN $2 AND s.state='succeeded' AND r.status='success' AND jsonb_typeof(r.output->'summary')='string'
            THEN left(r.output->>'summary',16000) ELSE NULL END,
        s.child_run_id IS NULL OR (d.parent_run_id=$3 AND d.caller_agent_id=$4 AND r.user_id=$5 AND r.agent_id=s.target_agent_id)
        FROM runtime_delegation_slots s LEFT JOIN runs r ON r.id=s.child_run_id
        LEFT JOIN run_delegations d ON d.child_run_id=s.child_run_id
        WHERE s.batch_ref=$1 ORDER BY s.ordinal`, v.Ref, p != nil, a.run, a.parent, a.actor)
	if err != nil {
		return nil, err
	}
	list, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (slotRow, error) {
		var s slotRow
		err := row.Scan(&s.Slot, &s.State, &s.Run, &s.Started, &s.Finished, &s.target, &s.summary, &s.related)
		if s.Started != nil {
			*s.Started = s.Started.UTC()
		}
		if s.Finished != nil {
			*s.Finished = s.Finished.UTC()
		}
		return s, err
	})
	if err != nil {
		return nil, err
	}
	if len(list) != a.count {
		return nil, errBatchDenied
	}
	hidden := make(map[string]bool)
	for _, row := range list {
		if !row.related {
			return nil, errBatchDenied
		}
		if row.State == "unknown" || row.State == "stop_requested" {
			v.Pending = true
		}
		if p != nil {
			e := a.target(ctx, tx, *p, row.target, false, nil, agentWorking)
			if e != nil && !batchDenied(e) {
				return nil, e
			}
			if e != nil {
				row.State = "denied"
				row.Run = nil
				row.Started = nil
				row.Finished = nil
				hidden[row.Slot] = true
			}
		}
		switch row.State {
		case "succeeded":
			if row.summary != nil && strings.TrimSpace(*row.summary) != "" {
				agent, err := db.New(tx).GetAgentByID(ctx, row.target)
				if err != nil {
					return nil, err
				}
				projection := delegatedRunProjection(&a.operator, &agent.CreatorID, agent.EndpointAuthHeader)
				shown, _ := projection.Text(*row.summary)
				row.Output = map[string]string{"summary": shown}
			} else if p != nil {
				row.State = "failed"
				row.Error = "child_failed"
				hidden[row.Slot] = true
			}
		case "failed", "denied", "canceled", "unknown":
			row.Error = "child_" + row.State
		}
		if row.State != "succeeded" && v.State == "succeeded" {
			v.State = "failed"
		}
		v.Slots = append(v.Slots, row.batchSlotView)
	}
	if p != nil && after < v.Next {
		rows, err = tx.Query(ctx, `SELECT seq,slot,state FROM runtime_delegation_events WHERE batch_ref=$1 AND seq>$2 AND seq<=$3 ORDER BY seq LIMIT 129`, v.Ref, after, v.Next)
		if err != nil {
			return nil, err
		}
		events, err := pgx.CollectRows(rows, pgx.RowToStructByPos[batchEvent])
		if err != nil {
			return nil, err
		}
		if len(events) <= 128 {
			for _, e := range events {
				if !hidden[e.Slot] {
					v.Events = append(v.Events, e)
				}
			}
		}
	}
	return &v, nil
}
