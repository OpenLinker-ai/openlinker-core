package interaction

import (
	"context"
	"errors"
	"time"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type record struct {
	Reply
	id      uuid.UUID
	actor   uuid.UUID
	body    Request
	version int64
	fence   int64
	nodeID  uuid.UUID
	epoch   int64
	closed  bool
}

func loadRecord(ctx context.Context, tx pgx.Tx, attempt, requestID uuid.UUID) (record, error) {
	var i record
	var raw []byte
	err := tx.QueryRow(ctx, `SELECT id,request_id,actor_id,args_binding,body,policy_version,fencing_token,node_id,deadline,status,COALESCE(decision,''),COALESCE(answer,''),
COALESCE((body->>'_control_epoch')::bigint,0),closed_reason IS NOT NULL
FROM interaction_requests WHERE attempt_id=$1 AND request_id=$2 FOR UPDATE`, attempt, requestID).Scan(
		&i.id, &i.RequestID, &i.actor, &i.ArgsBinding, &raw, &i.version, &i.fence, &i.nodeID, &i.Deadline, &i.Status, &i.Decision, &i.Answer, &i.epoch, &i.closed)
	if err != nil {
		return i, err
	}
	err = i.loadBody(raw)
	return i, err
}

func (i *record) close(ctx context.Context, tx pgx.Tx, reason string) error {
	if i.id == uuid.Nil || (i.Status != "pending" && i.Status != "answered") {
		return nil
	}
	status := reason
	if i.Status == "answered" {
		status = "ineffective"
	}
	tag, err := tx.Exec(ctx, `UPDATE interaction_requests SET status=$2,closed_reason=$3 WHERE id=$1 AND status=$4`, i.id, status, reason, i.Status)
	if err == nil && tag.RowsAffected() != 1 {
		return ErrStale
	}
	if err == nil {
		i.Status = status
		i.Answer = ""
		i.Decision = ""
	}
	return err
}

func (s *Service) check(ctx context.Context, tx pgx.Tx, i *record, a authority, gate modeGate) (time.Time, error) {
	return s.checkAt(ctx, tx, i, a, gate, time.Time{}, true)
}

func (s *Service) checkAt(ctx context.Context, tx pgx.Tx, i *record, a authority, gate modeGate, now time.Time, settle bool) (time.Time, error) {
	actor, err := s.verifyRequest(ctx, tx, a, i.body, settle)
	if err != nil && !errors.Is(err, ErrStale) {
		return time.Time{}, err
	}
	if now.IsZero() {
		now, err = databaseTime(ctx, tx)
		if err != nil {
			return now, err
		}
	}
	if i.closed || i.epoch != gate.epoch || actor == uuid.Nil || actor != i.actor || i.version != a.version || i.fence != a.id.FencingToken || i.nodeID != a.id.NodeID {
		a.active = false
	}
	if a.active && i.id != uuid.Nil {
		digest, digestErr := binding(a.id, i.RequestID, actor, a.credential, a.owner, a.version, i.body)
		if digestErr != nil || digest != i.ArgsBinding {
			a.active = false
		}
	}
	if reason := a.reason(now, i.Deadline); reason != "" {
		if settle {
			if err = i.close(ctx, tx, reason); err != nil {
				return now, err
			}
		}
		return now, ErrStale
	}
	return now, nil
}

func (s *Service) transact(ctx context.Context, fn func(pgx.Tx, modeGate) error) error {
	var refusal error
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		gate, err := s.requireMode(ctx, tx)
		if err != nil {
			return err
		}
		err = fn(tx, gate)
		if errors.Is(err, ErrStale) || errors.Is(err, ErrConflict) {
			refusal = err
			return nil
		}
		return err
	})
	if err != nil {
		return err
	}
	return refusal
}

func insertRequest(ctx context.Context, tx pgx.Tx, a authority, i *record) error {
	var credential *uuid.UUID
	if i.body.Environment == "owner_credentials" {
		credential = &a.owner
	}
	err := tx.QueryRow(ctx, `INSERT INTO interaction_requests(run_id,attempt_id,fencing_token,request_id,policy_version,node_id,
kind,tool,environment,credential_owner,actor_id,args_binding,body,deadline)
SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13::jsonb || jsonb_build_object('_control_epoch',$15::bigint),$14
WHERE (SELECT count(*) FROM interaction_requests WHERE attempt_id=$2)<64
RETURNING id,status,deadline`, a.id.RunID, a.id.AttemptID, a.id.FencingToken, i.RequestID, a.version, a.id.NodeID,
		i.body.Kind, i.body.Tool, i.body.Environment, credential, i.actor, i.ArgsBinding, storedBody(i.body), i.Deadline, i.epoch).Scan(&i.id, &i.Status, &i.Deadline)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrStale
	}
	if err != nil {
		return err
	}
	if _, err = db.New(tx).CreateRunEvent(ctx, db.CreateRunEventParams{RunID: a.id.RunID, EventType: WaitingEvent, Payload: []byte(`{"status":"pending"}`)}); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO notifications(user_id,kind,resource_type,resource_id,merge_key) VALUES($1,'interaction_requested','interaction',$2,$3)`, i.actor, i.id, "interaction:"+i.id.String())
	return err
}

func (s *Service) exchange(ctx context.Context, origin Origin, m Message) (Reply, error) {
	var i record
	err := s.transact(ctx, func(tx pgx.Tx, gate modeGate) error {
		a, err := s.lockAuthority(ctx, tx, m.AttemptIdentity.AttemptID)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrStale
		}
		if err != nil {
			return err
		}
		if a.id != m.AttemptIdentity || a.version != m.PolicyVersion {
			return ErrStale
		}
		if err = a.verifyOrigin(ctx, tx, origin); err != nil {
			return err
		}
		i, err = loadRecord(ctx, tx, a.id.AttemptID, m.RequestID)
		fresh := errors.Is(err, pgx.ErrNoRows)
		if err != nil && !fresh {
			return err
		}
		if fresh && (m.Action != "submit" || gate.mode != "on") {
			return ErrStale
		}
		if m.Action == "submit" {
			actor := a.rule.decider(m.Request.Kind, m.Request.Environment, a.user, a.owner)
			digest, err := binding(a.id, m.RequestID, actor, a.credential, a.owner, a.version, *m.Request)
			if err != nil {
				return err
			}
			if !fresh && digest != i.ArgsBinding {
				if err = i.close(ctx, tx, "aborted"); err != nil {
					return err
				}
				return ErrConflict
			}
			if fresh {
				i = record{Reply: Reply{RequestID: m.RequestID, ArgsBinding: digest}, actor: actor, body: *m.Request,
					version: a.version, fence: a.id.FencingToken, nodeID: a.id.NodeID, epoch: gate.epoch}
			}
		} else if i.ArgsBinding != m.ArgsBinding {
			return ErrStale
		}
		now, err := s.check(ctx, tx, &i, a, gate)
		if err != nil {
			return err
		}
		if m.Action == "abandon" {
			return i.close(ctx, tx, "aborted")
		}
		if !fresh && i.Status != "pending" && i.Status != "answered" && i.Status != "delivered" && i.Status != "execution_unknown" {
			return ErrStale
		}
		switch m.Action {
		case "submit":
			deadline, ok := budgetDeadline(now, a.runEnd, a.attemptEnd, i.Deadline, m.RemainingMS)
			if !ok {
				if err = i.close(ctx, tx, "expired"); err != nil {
					return err
				}
				return ErrStale
			}
			if fresh {
				i.Deadline = deadline
				return insertRequest(ctx, tx, a, &i)
			}
			if deadline.Before(i.Deadline) {
				return tx.QueryRow(ctx, `UPDATE interaction_requests SET deadline=$2 WHERE id=$1 RETURNING deadline`, i.id, deadline).Scan(&i.Deadline)
			}
		case "ack":
			if i.Status == "pending" {
				return ErrStale
			}
			if i.Status == "answered" {
				return tx.QueryRow(ctx, `UPDATE interaction_requests SET status=CASE WHEN decision='approve' THEN 'execution_unknown' ELSE 'delivered' END,
acknowledged_at=clock_timestamp() WHERE id=$1 AND status='answered'
AND deadline>clock_timestamp() AND $2::timestamptz>clock_timestamp() RETURNING status`, i.id, a.leaseEnd).Scan(&i.Status)
			}
		}
		return nil
	})
	if err != nil {
		return Reply{}, err
	}
	if m.Action == "abandon" {
		i.Answer = ""
		i.Decision = ""
	}
	return i.Reply, nil
}

func (s *Service) Exchange(ctx context.Context, origin Origin, m Message) (Reply, error) {
	if !m.valid() {
		return Reply{}, ErrInvalid
	}
	if m.Action != "wait" {
		return s.exchange(ctx, origin, m)
	}
	signal := make(chan struct{}, 1)
	s.waiters.Store(signal, m.RequestID)
	defer s.waiters.Delete(signal)
	ticker := time.NewTicker(300 * time.Millisecond)
	defer ticker.Stop()
	timeout := time.NewTimer(2 * time.Second)
	defer timeout.Stop()
	for {
		reply, err := s.exchange(ctx, origin, m)
		if err != nil || reply.Status != "pending" {
			return reply, err
		}
		select {
		case <-ctx.Done():
			return Reply{}, ctx.Err()
		case <-timeout.C:
			return s.exchange(ctx, origin, m)
		case <-signal:
		case <-ticker.C:
		}
	}
}

func (s *Service) wake(requestID uuid.UUID) {
	s.waiters.Range(func(k, v any) bool {
		if v == requestID {
			select {
			case k.(chan struct{}) <- struct{}{}:
			default:
			}
		}
		return true
	})
}
