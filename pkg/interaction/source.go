package interaction

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const maxPage = 100

type PendingRef struct {
	ID              uuid.UUID
	Kind            string
	Status          string
	Deadline        time.Time
	CreatedAt       time.Time
	PolicyVersion   int64
	ActorGeneration int64
}

type PendingKey struct {
	Deadline time.Time
	ID       uuid.UUID
}

type source struct {
	s     *Service
	tx    pgx.Tx
	actor uuid.UUID
	gate  modeGate
	now   time.Time
}

func (s *Service) source(ctx context.Context, tx pgx.Tx, actor uuid.UUID, at ...time.Time) (source, error) {
	if actor == uuid.Nil || tx == nil || len(at) > 1 {
		return source{}, ErrInvalid
	}
	if s == nil || s.pool == nil {
		return source{}, ErrStale
	}
	gate, err := s.modeState(ctx, tx, false)
	if err != nil {
		return source{}, err
	}
	q := source{s: s, tx: tx, actor: actor, gate: gate}
	if len(at) == 1 {
		q.now = at[0]
	}
	if q.now.IsZero() {
		q.now, err = databaseTime(ctx, tx)
	}
	q.now = q.now.UTC()
	return q, err
}

func (s *Service) Pending(ctx context.Context, tx pgx.Tx, actor uuid.UUID, after *PendingKey, limit int, ids []uuid.UUID, at ...time.Time) ([]PendingRef, *PendingKey, error) {
	q, err := s.source(ctx, tx, actor, at...)
	if err != nil {
		return nil, nil, err
	}
	return q.pending(ctx, after, limit, ids)
}

func (s *Service) Unsettled(ctx context.Context, tx pgx.Tx, actor uuid.UUID, after *PendingKey, limit int, ids []uuid.UUID, at time.Time) ([]PendingRef, *PendingKey, error) {
	q, err := s.source(ctx, tx, actor, at)
	if err != nil {
		return nil, nil, err
	}
	return q.unsettled(ctx, after, limit, ids)
}

func sourceArgs(after *PendingKey, limit int, ids []uuid.UUID) (*PendingKey, int, error) {
	if len(ids) > 0 {
		limit, after = len(ids), nil
	}
	if limit < 1 || limit > maxPage || after != nil && (after.ID == uuid.Nil || after.Deadline.IsZero()) {
		return nil, 0, ErrInvalid
	}
	return after, limit, nil
}

func (q source) args(after *PendingKey, limit int, ids []uuid.UUID) pgx.NamedArgs {
	if len(ids) == 0 {
		ids = nil
	}
	params := pgx.NamedArgs{"actor": q.actor, "now": q.now, "limit": limit + 1, "at": nil, "id": nil, "ids": ids, "deployment": q.gate.deployment}
	if after != nil {
		params["at"], params["id"] = after.Deadline, after.ID
	}
	return params
}

type requestRef struct {
	PendingRef
	attempt uuid.UUID
	fence   int64
	node    uuid.UUID
}

func (r requestRef) key() *PendingKey {
	return &PendingKey{Deadline: r.Deadline, ID: r.ID}
}

type candidate struct {
	requestRef
	requestID uuid.UUID
	binding   string
	epoch     int64
	body      []byte
}

func (q source) pending(ctx context.Context, after *PendingKey, limit int, ids []uuid.UUID) ([]PendingRef, *PendingKey, error) {
	if !q.s.Enabled() || q.gate.mode == "disabled" {
		return nil, nil, ErrStale
	}
	after, limit, err := sourceArgs(after, limit, ids)
	if err != nil {
		return nil, nil, err
	}
	rows, err := q.tx.Query(ctx, `SELECT id,kind,status,deadline,created_at,policy_version,attempt_id,fencing_token,node_id,
COALESCE((body->>'_control_epoch')::bigint,0),body,request_id,args_binding FROM interaction_requests
WHERE actor_id=@actor AND status='pending' AND closed_reason IS NULL AND created_at<=@now AND deadline>@now
AND (@at::timestamptz IS NULL OR (deadline,id)>(@at,@id::uuid))
AND (@ids::uuid[] IS NULL OR id=ANY(@ids))
ORDER BY deadline,id LIMIT @limit`, q.args(after, limit, ids))
	if err != nil {
		return nil, nil, err
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (candidate, error) {
		var i candidate
		err := row.Scan(&i.ID, &i.Kind, &i.Status, &i.Deadline, &i.CreatedAt, &i.PolicyVersion, &i.attempt, &i.fence, &i.node, &i.epoch, &i.body, &i.requestID, &i.binding)
		return i, err
	})
	if err != nil {
		return nil, nil, err
	}
	var next *PendingKey
	if len(items) > limit {
		next = items[limit-1].key()
		items = items[:limit]
	}
	result := make([]PendingRef, 0, len(items))
	cache := make(map[uuid.UUID]authority)
	for _, i := range items {
		a, ok := cache[i.attempt]
		if !ok {
			a, err = q.s.loadAuthority(ctx, q.tx, i.attempt, false)
			if errors.Is(err, pgx.ErrNoRows) {
				continue
			}
			if err != nil {
				return nil, nil, err
			}
			cache[i.attempt] = a
		}
		r := record{id: i.ID, actor: q.actor, version: i.PolicyVersion, fence: i.fence, nodeID: i.node, epoch: i.epoch}
		r.Deadline, r.Status = i.Deadline, i.Status
		r.RequestID, r.ArgsBinding = i.requestID, i.binding
		if err := r.loadBody(i.body); err != nil {
			return nil, nil, err
		}
		if r.body.Kind != i.Kind {
			return nil, nil, ErrStale
		}
		if _, err = q.s.checkAt(ctx, q.tx, &r, a, q.gate, q.now, false); errors.Is(err, ErrStale) {
			continue
		}
		if err != nil {
			return nil, nil, err
		}
		i.ActorGeneration = a.generation(q.actor)
		i.Deadline, i.CreatedAt = i.Deadline.UTC(), i.CreatedAt.UTC()
		result = append(result, i.PendingRef)
	}
	return result, next, nil
}
