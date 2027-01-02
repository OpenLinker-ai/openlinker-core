package interaction

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func (s *Service) Run(ctx context.Context) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sweep, cancel := context.WithTimeout(ctx, 2*time.Second)
			_ = s.Reconcile(sweep)
			cancel()
		}
	}
}

func (s *Service) Reconcile(ctx context.Context) error {
	var gate modeGate
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		gate, err = s.databaseMode(ctx, tx)
		if err != nil {
			return err
		}
		var installed bool
		if err = tx.QueryRow(ctx, `SELECT to_regclass('public.interaction_receipts') IS NOT NULL`).Scan(&installed); err != nil {
			return err
		}
		if installed {
			_, err = tx.Exec(ctx, `WITH due AS (
SELECT request_ref FROM interaction_receipts WHERE deployment=$1 AND retain_until<=statement_timestamp()
ORDER BY retain_until,request_ref LIMIT 128 FOR UPDATE SKIP LOCKED)
DELETE FROM interaction_receipts x USING due WHERE x.request_ref=due.request_ref`, gate.deployment)
			if err != nil {
				return err
			}
		}
		if gate.mode == "disabled" {
			return CloseDisabled(ctx, tx)
		}
		return nil
	})
	if err != nil || gate.mode == "disabled" || !s.Enabled() {
		return err
	}
	rows, err := s.pool.Query(ctx, `SELECT i.attempt_id,i.request_id FROM interaction_requests i
JOIN runs r ON r.id=i.run_id JOIN run_attempts a ON a.id=i.attempt_id
JOIN runtime_sessions t ON t.runtime_session_id=a.runtime_session_id JOIN runtime_nodes n ON n.node_id=i.node_id
JOIN agent_tokens k ON k.id=a.runtime_token_id JOIN interaction_policies p ON p.agent_id=r.agent_id
JOIN run_interaction_policies b ON b.run_id=r.id JOIN agents g ON g.id=r.agent_id
JOIN users u ON u.id=r.user_id JOIN users o ON o.id=p.owner_id
WHERE i.status IN ('pending','answered') AND (i.deadline<=clock_timestamp() OR a.finished_at IS NOT NULL
OR r.lease_expires_at<=clock_timestamp() OR a.lease_expires_at<=clock_timestamp()
OR r.cancel_requested_at IS NOT NULL OR r.status<>'running' OR r.active_attempt_id IS DISTINCT FROM a.id
OR r.runtime_session_id IS DISTINCT FROM a.runtime_session_id OR t.status NOT IN ('active','draining','offline')
OR t.heartbeat_at+$2::bigint*interval '1 millisecond'<=clock_timestamp()
OR EXISTS(SELECT 1 FROM runtime_sessions later WHERE later.worker_id=t.worker_id AND later.node_id=t.node_id
 AND later.agent_id=t.agent_id AND later.session_epoch>t.session_epoch)
OR g.creator_id<>p.owner_id OR g.lifecycle_status<>'active' OR g.browser_execution_profile OR g.connection_mode<>'runtime'
OR b.audience='public' AND g.visibility NOT IN ('public','unlisted')
OR b.audience='invited' AND g.visibility<>'private'
OR EXISTS(SELECT 1 FROM work_plan_principals lost WHERE lost.user_id IN (r.user_id,p.owner_id) AND lost.lost_at>=a.created_at)
OR b.audience='invited' AND NOT EXISTS(SELECT 1 FROM run_authorization_basis x
 JOIN collaboration_grants c ON c.id=x.grant_id AND c.version=x.grant_version
 JOIN agent_owner_settings o ON o.agent_id=c.resource_id AND o.invitations_enabled
 WHERE x.run_id=r.id AND x.basis='grant' AND c.status='active' AND c.grantee_id=r.user_id AND c.owner_id=p.owner_id AND c.resource_id=r.agent_id)
OR i.environment='owner_credentials' AND NOT EXISTS(SELECT 1 FROM agent_mcp_bindings m WHERE m.agent_id=r.agent_id
 AND m.binding_id::text=i.body->>'binding_id' AND m.digest=i.body->>'binding_digest' AND m.owner_user_id=i.actor_id)
OR n.status NOT IN ('active','draining') OR n.revoked_at IS NOT NULL OR k.revoked_at IS NOT NULL OR k.expires_at<=clock_timestamp()
OR p.version<>i.policy_version OR NOT p.enabled OR u.disabled_at IS NOT NULL OR u.deleted_at IS NOT NULL
OR o.disabled_at IS NOT NULL OR o.deleted_at IS NOT NULL OR (i.body->>'_control_epoch') IS DISTINCT FROM $1::bigint::text)
ORDER BY i.deadline,i.id LIMIT 128`, gate.epoch, s.options.HeartbeatTTL.Milliseconds())
	if err != nil {
		return err
	}
	type pair struct{ Attempt, Request uuid.UUID }
	ids, err := pgx.CollectRows(rows, pgx.RowToStructByPos[pair])
	if err != nil {
		return err
	}
	for _, id := range ids {
		err := s.transact(ctx, func(tx pgx.Tx, gate modeGate) error {
			a, err := s.lockAuthority(ctx, tx, id.Attempt)
			if err != nil {
				return err
			}
			i, err := loadRecord(ctx, tx, id.Attempt, id.Request)
			if err != nil {
				return err
			}
			if i.Status != "pending" && i.Status != "answered" {
				return nil
			}
			_, err = s.check(ctx, tx, &i, a, gate)
			return err
		})
		if err != nil && !errors.Is(err, ErrStale) && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
	}
	return nil
}
