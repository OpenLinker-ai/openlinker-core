package interaction

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	"github.com/OpenLinker-ai/openlinker-core/pkg/mcpbinding"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func (i record) matchesArguments(input any) bool {
	want, err := json.Marshal(i.body.Arguments)
	if err != nil {
		return false
	}
	got, err := json.Marshal(input)
	return err == nil && bytes.Equal(want, got)
}

func (s *Service) RequiresExactMCPInput(ctx context.Context, parent uuid.UUID) (bool, error) {
	if !s.Enabled() {
		return false, nil
	}
	var exact bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM run_interaction_policies
WHERE run_id=$1 AND rule->>'bound_mcp'='ask')`, parent).Scan(&exact)
	return exact, err
}

func (s *Service) ConsumeBound(ctx context.Context, tx pgx.Tx, run, attempt uuid.UUID, fence int64, target uuid.UUID, grant *mcpbinding.Reference, key string, input any, child uuid.UUID) error {
	var mode string
	err := tx.QueryRow(ctx, `SELECT p.rule->>'bound_mcp' FROM run_interaction_policies p
JOIN runs c ON c.id=$2 AND c.agent_id=$3 AND c.connection_mode_snapshot='mcp_server'
WHERE p.run_id=$1`, run, child, target).Scan(&mode)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && mode == "fixed" {
		return nil
	}
	if err != nil {
		return err
	}
	if !s.Enabled() || mode != "ask" || grant == nil {
		return ErrStale
	}
	gate, err := s.requireMode(ctx, tx)
	if err != nil {
		return err
	}
	a, err := s.lockAuthority(ctx, tx, attempt)
	if err != nil {
		return err
	}
	if a.id.RunID != run || a.id.FencingToken != fence || !a.active {
		return ErrStale
	}
	var request uuid.UUID
	err = tx.QueryRow(ctx, `SELECT i.request_id FROM interaction_requests i
WHERE i.run_id=$1 AND i.attempt_id=$2 AND i.fencing_token=$3 AND i.decision='approve' AND i.status='execution_unknown' AND i.closed_reason IS NULL
AND i.actor_id=$4 AND i.credential_owner=$4 AND i.body->>'target_agent_id'=$5 AND i.body->>'binding_id'=$6
AND i.body->>'binding_digest'=$7 AND i.body->>'call_key'=$8 AND i.body->'arguments'=$9::jsonb
ORDER BY i.acknowledged_at DESC LIMIT 1 FOR UPDATE`, run, attempt, fence, a.owner, target.String(), grant.BindingID.String(), grant.Digest, key, input).Scan(&request)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrStale
	}
	if err != nil {
		return err
	}
	i, err := loadRecord(ctx, tx, attempt, request)
	if err != nil {
		return err
	}
	if !i.matchesArguments(input) {
		return ErrStale
	}
	if _, err = s.check(ctx, tx, &i, a, gate); err != nil {
		return err
	}
	result, err := tx.Exec(ctx, `UPDATE interaction_requests SET status='started',child_run_id=$2
WHERE id=$1 AND status='execution_unknown' AND deadline>clock_timestamp() AND $3::timestamptz>clock_timestamp()`, i.id, child, a.leaseEnd)
	if err != nil {
		return err
	}
	if result.RowsAffected() != 1 {
		return ErrStale
	}
	return nil
}

func (s *Service) ClaimDispatch(ctx context.Context, tx pgx.Tx, child, target uuid.UUID, input any) error {
	var mode string
	var run, attempt, binding uuid.UUID
	err := tx.QueryRow(ctx, `SELECT c.parent_run_id,c.parent_attempt_id,c.binding_id,p.rule->>'bound_mcp'
FROM run_mcp_tool_calls c JOIN run_interaction_policies p ON p.run_id=c.parent_run_id
WHERE c.run_id=$1`, child).Scan(&run, &attempt, &binding, &mode)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && mode == "fixed" {
		return nil
	}
	if err != nil {
		return err
	}
	if mode != "ask" {
		return ErrStale
	}
	gate, err := s.requireMode(ctx, tx)
	if err != nil {
		return err
	}
	a, err := s.lockAuthority(ctx, tx, attempt)
	if err != nil {
		return err
	}
	if a.id.RunID != run || !a.active {
		return ErrStale
	}
	var request uuid.UUID
	err = tx.QueryRow(ctx, `SELECT request_id FROM interaction_requests WHERE child_run_id=$1 AND run_id=$2 AND attempt_id=$3
AND status='started' AND closed_reason IS NULL AND decision='approve' AND actor_id=$4 AND credential_owner=$4
AND body->>'target_agent_id'=$5 AND body->>'binding_id'=$6 AND body->'arguments'=$7::jsonb FOR UPDATE`,
		child, run, attempt, a.owner, target.String(), binding.String(), input).Scan(&request)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrStale
	}
	if err != nil {
		return err
	}
	i, err := loadRecord(ctx, tx, attempt, request)
	if err != nil {
		return err
	}
	if !i.matchesArguments(input) {
		return ErrStale
	}
	if _, err = s.check(ctx, tx, &i, a, gate); err != nil {
		return err
	}
	result, err := tx.Exec(ctx, `UPDATE interaction_requests SET closed_reason='dispatch_claimed'
WHERE id=$1 AND status='started' AND closed_reason IS NULL AND deadline>clock_timestamp() AND $2::timestamptz>clock_timestamp()`, i.id, a.leaseEnd)
	if err != nil {
		return err
	}
	if result.RowsAffected() != 1 {
		return ErrStale
	}
	return nil
}
