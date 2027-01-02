package interaction

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

var errMissingReceipt = errors.New("interaction receipt unavailable")

type receipt struct {
	RequestRef     uuid.UUID `json:"request_ref"`
	Kind           string    `json:"kind"`
	Decision       string    `json:"decision"`
	DecidedAt      time.Time `json:"decided_at"`
	ACKState       string    `json:"ack_state"`
	ExecutionState string    `json:"execution_state"`
	CheckedAt      time.Time `json:"checked_at"`
	Allowed        []string  `json:"allowed"`
}

type proof struct {
	requestRef
	request   Request
	decision  string
	decidedAt *time.Time
	ack       string
	started   bool
}

func (p proof) receipt(now time.Time) receipt {
	execution := "not_applicable"
	if p.decision == "approve" {
		execution = "unknown"
		if p.started {
			execution = "started"
		}
	}
	return receipt{RequestRef: p.ID, Kind: p.Kind, Decision: p.decision, DecidedAt: p.decidedAt.UTC(),
		ACKState: p.ack, ExecutionState: execution, CheckedAt: now, Allowed: []string{"lookup"}}
}

const historyColumns = `SELECT i.id,i.kind,i.status,i.deadline,i.created_at,i.policy_version,i.attempt_id,i.fencing_token,i.node_id,
i.environment,i.tool,COALESCE(i.body->>'target_agent_id',''),COALESCE(i.body->>'binding_id',''),COALESCE(i.body->>'binding_digest',''),
COALESCE(x.actor_generation,0),COALESCE(x.decision,''),x.decided_at,COALESCE(x.ack_state,''),
i.status='started' AND i.closed_reason IS NOT DISTINCT FROM 'dispatch_claimed' AND EXISTS(
 SELECT 1 FROM run_mcp_tool_calls m JOIN runs c ON c.id=m.run_id
 WHERE m.run_id=i.child_run_id AND m.parent_run_id=i.run_id AND m.parent_attempt_id=i.attempt_id
 AND m.binding_id::text=i.body->>'binding_id' AND c.agent_id::text=i.body->>'target_agent_id'
 AND c.connection_mode_snapshot='mcp_server')
FROM interaction_requests i `

const matchingProof = `JOIN interaction_receipts x ON x.request_ref=i.id AND x.actor_id=i.actor_id AND x.kind=i.kind
AND x.deployment=@deployment AND x.retain_until>@now AND x.decided_at<=@now
AND (i.answered_at IS NULL OR (i.answered_at=x.decided_at AND i.answered_by=i.actor_id))
AND x.decision=CASE WHEN i.decision='answer' THEN 'responded' WHEN i.decision IS NOT NULL THEN i.decision
 WHEN i.status='expired' THEN 'expired' WHEN i.status IN ('aborted','canceled') THEN 'canceled' END
AND x.ack_state=CASE WHEN i.acknowledged_at IS NOT NULL THEN 'delivered' WHEN i.status='answered' THEN 'pending' ELSE 'unknown' END
WHERE i.actor_id=@actor AND i.status<>'pending' `

func (q source) history(ctx context.Context, query string, params pgx.NamedArgs, limit int) ([]proof, *PendingKey, error) {
	rows, err := q.tx.Query(ctx, query, params)
	if err != nil {
		return nil, nil, err
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (proof, error) {
		var p proof
		err := row.Scan(&p.ID, &p.Kind, &p.Status, &p.Deadline, &p.CreatedAt, &p.PolicyVersion, &p.attempt, &p.fence, &p.node,
			&p.request.Environment, &p.request.Tool, &p.request.TargetAgentID, &p.request.BindingID, &p.request.BindingDigest,
			&p.ActorGeneration, &p.decision, &p.decidedAt, &p.ack, &p.started)
		p.request.Kind = p.Kind
		return p, err
	})
	if err != nil {
		return nil, nil, err
	}
	var next *PendingKey
	if len(items) > limit {
		last := items[limit-1]
		next = last.key()
		next.Deadline = last.decidedAt.UTC()
		items = items[:limit]
	}
	cache := make(map[uuid.UUID]authority)
	result := make([]proof, 0, len(items))
	for _, p := range items {
		a, ok := cache[p.attempt]
		if !ok {
			a, err = historyAuthority(ctx, q.tx, p.attempt)
			if errors.Is(err, pgx.ErrNoRows) {
				continue
			}
			if err != nil {
				return nil, nil, err
			}
			cache[p.attempt] = a
		}
		if !a.current || p.PolicyVersion != a.version || p.fence != a.id.FencingToken || p.node != a.id.NodeID {
			continue
		}
		actor := a.rule.decider(p.Kind, p.request.Environment, a.user, a.owner)
		if actor != q.actor {
			continue
		}
		if _, err := q.s.verifyActor(ctx, q.tx, a, p.request, actor, false); err != nil {
			if errors.Is(err, ErrStale) {
				continue
			}
			return nil, nil, err
		}
		if p.decidedAt == nil {
			return nil, nil, errMissingReceipt
		}
		if p.ActorGeneration != a.generation(q.actor) {
			continue
		}
		p.Deadline, p.CreatedAt = p.Deadline.UTC(), p.CreatedAt.UTC()
		result = append(result, p)
	}
	return result, next, nil
}

func (q source) lookup(ctx context.Context, id uuid.UUID) (receipt, error) {
	params := q.args(nil, 1, nil)
	params["id"] = id
	rows, _, err := q.history(ctx, historyColumns+"LEFT "+matchingProof+"AND i.id=@id", params, 1)
	if err != nil {
		return receipt{}, err
	}
	if len(rows) != 1 {
		return receipt{}, pgx.ErrNoRows
	}
	return rows[0].receipt(q.now), nil
}

func (q source) receipts(ctx context.Context, after *PendingKey, limit int) ([]receipt, *PendingKey, error) {
	rows, next, err := q.history(ctx, historyColumns+matchingProof+`AND x.actor_id=@actor
AND (@at::timestamptz IS NULL OR (x.decided_at,x.request_ref)<(@at,@id::uuid))
ORDER BY x.decided_at DESC,x.request_ref DESC LIMIT @limit`, q.args(after, limit, nil), limit)
	if err != nil {
		return nil, nil, err
	}
	result := make([]receipt, 0, len(rows))
	for _, row := range rows {
		result = append(result, row.receipt(q.now))
	}
	return result, next, nil
}

func (q source) unsettled(ctx context.Context, after *PendingKey, limit int, ids []uuid.UUID) ([]PendingRef, *PendingKey, error) {
	after, limit, err := sourceArgs(after, limit, ids)
	if err != nil {
		return nil, nil, err
	}
	params := q.args(after, limit, ids)
	params["enabled"] = q.s.Enabled() && q.gate.mode != "disabled"
	rows, err := q.tx.Query(ctx, `SELECT i.id,i.kind,i.status,i.deadline,i.created_at,i.policy_version,COALESCE(g.generation,1),
 i.status='answered' OR COALESCE(i.kind='approval' AND i.decision='approve' AND i.answered_by=i.actor_id
 AND i.created_at<=i.answered_at AND i.answered_at<=i.acknowledged_at AND i.acknowledged_at<=@now
 AND c.deployment=@deployment,false)
FROM interaction_requests i
JOIN users u ON u.id=i.actor_id AND u.disabled_at IS NULL AND u.deleted_at IS NULL
LEFT JOIN work_plan_principals g ON g.user_id=u.id
LEFT JOIN interaction_receipt_control c ON c.singleton
WHERE i.actor_id=@actor AND i.status IN ('answered','execution_unknown')
AND (g.lost_at IS NULL OR g.lost_at<i.created_at)
AND (@enabled OR i.status='execution_unknown')
AND (@at::timestamptz IS NULL OR (i.deadline,i.id)>(@at,@id::uuid))
AND (@ids::uuid[] IS NULL OR i.id=ANY(@ids))
ORDER BY i.deadline,i.id LIMIT @limit`, params)
	if err != nil {
		return nil, nil, err
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (PendingRef, error) {
		var p PendingRef
		var valid bool
		if err := row.Scan(&p.ID, &p.Kind, &p.Status, &p.Deadline, &p.CreatedAt, &p.PolicyVersion, &p.ActorGeneration, &valid); err != nil {
			return p, err
		}
		if !valid {
			return p, errMissingReceipt
		}
		p.Deadline, p.CreatedAt = p.Deadline.UTC(), p.CreatedAt.UTC()
		return p, nil
	})
	if err != nil {
		return nil, nil, err
	}
	var next *PendingKey
	if len(items) > limit {
		last := items[limit-1]
		next = &PendingKey{Deadline: last.Deadline, ID: last.ID}
		items = items[:limit]
	}
	var waiting []uuid.UUID
	for _, item := range items {
		if item.Status == "answered" {
			waiting = append(waiting, item.ID)
		}
	}
	if len(waiting) == 0 {
		return items, next, nil
	}
	history, _, err := q.history(ctx, historyColumns+matchingProof+`AND i.status='answered' AND i.id=ANY(@ids)`,
		q.args(nil, len(waiting), waiting), len(waiting))
	if err != nil {
		return nil, nil, err
	}
	visible := make(map[uuid.UUID]bool, len(history))
	for _, row := range history {
		visible[row.ID] = true
	}
	result := items[:0]
	for _, item := range items {
		if item.Status == "execution_unknown" || visible[item.ID] {
			result = append(result, item)
		}
	}
	return result, next, nil
}
