package runtime

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/OpenLinker-ai/openlinker-core/pkg/mcpbinding"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func (s *RuntimeDelegationService) guardDelegatedReplay(ctx context.Context, auth RuntimeDelegationAuthorization,
	cap RuntimeInvocationCapability, owner, child, target uuid.UUID) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := s.authorizeChildCreation(ctx, tx, auth, cap, owner); err != nil {
			return err
		}
		if err := s.guardDelegatedRead(ctx, tx, cap, owner, child, target, nil); err != nil {
			return err
		}
		installed, err := batchInstalled(ctx, tx)
		if err != nil || !installed {
			return err
		}
		var work uuid.UUID
		var kind string
		key, _ := HashIdempotencyKey(auth.IdempotencyKey)
		err = tx.QueryRow(ctx, `SELECT work_ref,kind FROM runtime_delegation_capacity
            WHERE child_run_id=$1 AND key_hash=$2 AND parent_attempt_id=$3 AND parent_run_id=$4`,
			child, key[:], cap.AttemptID, cap.RunID).Scan(&work, &kind)
		if errors.Is(err, pgx.ErrNoRows) && auth.batch == nil {
			var legacy bool
			err = tx.QueryRow(ctx, `SELECT NOT EXISTS(SELECT FROM runtime_delegation_capacity WHERE child_run_id=$1)`, child).Scan(&legacy)
			if err == nil && !legacy {
				return errBatchDenied
			}
			return err
		}
		if err != nil {
			return err
		}
		if auth.batch != nil {
			if kind != "slot" || auth.batch.work != work {
				return errBatchDenied
			}
		} else if kind != "single" {
			return errBatchDenied
		}
		return nil
	})
}

func (s *RuntimeDelegationService) guardDelegatedRead(ctx context.Context, tx pgx.Tx, cap RuntimeInvocationCapability,
	owner, child, target uuid.UUID, result *DelegatedRunView) error {
	if err := s.guardDelegationCaller(ctx, tx, cap, owner); err != nil {
		return err
	}
	var agent uuid.UUID
	var role string
	var valid bool
	var binding *uuid.UUID
	var digest *string
	err := tx.QueryRow(ctx, `SELECT r.agent_id,coalesce(r.request_metadata #>> '{_openlinker_runtime_authority,delegation_role}',''),
        (t.creator_id=$4 OR t.visibility IN ('public','unlisted')) AND NOT EXISTS(
            SELECT FROM agent_call_policies cp WHERE cp.agent_id=t.id AND
            (cp.callable_by='private' OR cp.callable_by='same_creator' AND caller.creator_id<>t.creator_id)),
        mc.binding_id,ms.digest
        FROM run_delegations d JOIN runs r ON r.id=d.child_run_id
        JOIN users u ON u.id=r.user_id AND u.deleted_at IS NULL AND u.disabled_at IS NULL
        JOIN agents t ON t.id=r.agent_id AND t.lifecycle_status='active'
        JOIN agents caller ON caller.id=d.caller_agent_id AND caller.lifecycle_status='active'
        JOIN run_attempts a ON a.id=$5 AND a.run_id=d.parent_run_id AND a.accepted_at IS NOT NULL AND d.created_at>=a.accepted_at
        LEFT JOIN run_mcp_tool_calls mc ON mc.run_id=r.id AND mc.parent_run_id=d.parent_run_id AND mc.parent_attempt_id=a.id
        LEFT JOIN run_mcp_binding_snapshots ms ON ms.run_id=d.parent_run_id AND ms.binding_id=mc.binding_id
        WHERE d.parent_run_id=$1 AND d.child_run_id=$2 AND d.caller_agent_id=$3 AND r.user_id=$4
        FOR SHARE OF t,caller,u`, cap.RunID, child, cap.AgentID, owner, cap.AttemptID).Scan(&agent, &role, &valid, &binding, &digest)
	if errors.Is(err, pgx.ErrNoRows) {
		return errBatchDenied
	}
	if err != nil {
		return err
	}
	if target != uuid.Nil && target != agent {
		return errBatchDenied
	}
	if binding != nil {
		if digest == nil || s.runtime == nil || s.runtime.cfg == nil {
			return errBatchDenied
		}
		if err = mcpbinding.AuthorizeSnapshot(ctx, tx, cap.RunID, cap.AgentID, agent,
			mcpbinding.Reference{BindingID: *binding, Digest: *digest}, s.runtime.cfg.EffectiveRuntimeMasterSecret()); err != nil {
			return errBatchDenied
		}
	} else if !valid {
		return errBatchDenied
	}
	installed, err := batchInstalled(ctx, tx)
	if err != nil {
		return err
	}
	if !installed {
		if role != "" {
			return errBatchDenied
		}
		return nil
	}
	var matches bool
	err = tx.QueryRow(ctx, `SELECT NOT EXISTS(SELECT FROM runtime_delegation_capacity
        WHERE child_run_id=$1 AND (parent_run_id<>$2 OR parent_attempt_id<>$3 OR actor_id<>$4))`,
		child, cap.RunID, cap.AttemptID, owner).Scan(&matches)
	if err != nil {
		return err
	}
	if !matches {
		return errBatchDenied
	}
	if role == "" {
		return nil
	}
	if role != "child" || s.runtime == nil || s.runtime.cfg == nil {
		return errBatchDenied
	}
	p, err := batchPolicyFor(ctx, tx, s.runtime.cfg.WorkDeploymentID, owner)
	if err != nil {
		return err
	}
	a, err := lockBatchAuthorization(ctx, tx, "parent_run_id=$1 AND parent_attempt_id=$2", cap.RunID, cap.AttemptID)
	if err != nil {
		return err
	}
	if err = a.check(ctx, tx, p, false, &cap.RuntimeSessionID); err != nil {
		return err
	}
	if err = a.target(ctx, tx, p, agent, false, nil, agentWorking); err != nil {
		return err
	}
	if result == nil {
		return nil
	}
	if err = reconcileBatch(ctx, tx, a, &p); err != nil {
		return err
	}
	v, err := batchSnapshot(ctx, tx, a, &p, batchMaxCursor)
	if err != nil {
		return err
	}
	if v == nil {
		return errBatchDenied
	}
	for _, slot := range v.Slots {
		if slot.Run == nil || *slot.Run != child {
			continue
		}
		result.Output = nil
		result.ErrorMessage = ""
		result.ErrorCode = slot.Error
		if slot.Output != nil {
			result.Output, err = json.Marshal(slot.Output)
			return err
		}
		if slot.State == "unknown" || slot.State == "stop_requested" || result.Status == RuntimeRunSuccess {
			return errBatchDenied
		}
		return nil
	}
	return errBatchDenied
}
