package runtime

import (
	"context"
	"errors"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/interaction"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func batchRoles(features []string) []string {
	var roles []string
	if batchCapable(features, false) {
		roles = append(roles, "parent")
	}
	if batchCapable(features, true) {
		roles = append(roles, "child")
	}
	return roles
}

func batchRole(ctx context.Context, q db.DBTX, id uuid.UUID) (string, error) {
	var role string
	err := q.QueryRow(ctx, `SELECT COALESCE(request_metadata #>> '{_openlinker_runtime_authority,delegation_role}','') FROM runs WHERE id=$1`, id).Scan(&role)
	return role, err
}

func (s *Service) batchReplayAllowed(ctx context.Context, id uuid.UUID) bool {
	role, err := batchRole(ctx, s.pool, id)
	return err == nil && role == ""
}

func batchParentLive(ctx context.Context, tx pgx.Tx, a batchAuthorization) error {
	if a.attempt == nil || a.run == nil || a.state != "consumed" {
		return errBatchDenied
	}
	var live bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM runs r
        JOIN run_attempts t ON t.run_id=r.id AND t.id=r.active_attempt_id
        JOIN runtime_sessions s ON s.runtime_session_id=t.runtime_session_id AND s.agent_id=t.agent_id
        JOIN agent_tokens c ON c.id=s.credential_id AND c.agent_id=s.agent_id
        JOIN runtime_nodes n ON n.node_id=s.node_id
        WHERE r.id=$1 AND r.user_id=$2 AND r.agent_id=$3 AND t.id=$4 AND t.agent_id=r.agent_id
        AND r.status='running' AND r.dispatch_state='executing' AND r.cancel_request_id IS NULL AND r.cancel_state IS NULL
        AND r.terminal_event_id IS NULL AND r.lease_id=t.lease_id AND r.fencing_token=t.fencing_token
        AND r.runtime_session_id=t.runtime_session_id AND r.runtime_node_id=t.node_id AND r.runtime_worker_id=t.runtime_worker_id
        AND r.lease_token_id=t.runtime_token_id AND r.lease_accepted_at=t.accepted_at AND r.lease_expires_at=t.lease_expires_at
        AND t.finished_at IS NULL AND t.outcome IS NULL AND t.result_id IS NULL AND r.attempt_deadline_at=t.attempt_deadline_at
        AND r.lease_expires_at>clock_timestamp() AND r.attempt_deadline_at>clock_timestamp() AND r.run_deadline_at>clock_timestamp()
        AND c.id=t.runtime_token_id AND c.status='active_runtime' AND c.revoked_at IS NULL
        AND (c.expires_at IS NULL OR c.expires_at>clock_timestamp()) AND c.scopes @> ARRAY['agent:pull']::text[]
        AND s.node_id=t.node_id AND s.worker_id=t.runtime_worker_id AND s.runtime_contract_digest=$5
        AND s.features @> ARRAY['delegated_run_read.v1','delegation_batch.v1','delegation_join_pending.v1']::text[]
        AND (NOT ('delegation_readonly.v1'=ANY(s.features)) OR 'delegation_parent.v1'=ANY(s.features))
        AND n.runtime_contract_digest=s.runtime_contract_digest
        AND n.features @> ARRAY['delegated_run_read.v1','delegation_batch.v1','delegation_join_pending.v1']::text[]
        AND (NOT ('delegation_readonly.v1'=ANY(n.features)) OR 'delegation_parent.v1'=ANY(n.features))
        AND n.revoked_at IS NULL AND n.status IN ('active','draining')
        AND r.request_metadata #>> '{_openlinker_runtime_authority,delegation_role}'='parent')`,
		*a.run, a.actor, a.parent, *a.attempt, RuntimeContractDigest).Scan(&live)
	if err == nil && !live {
		return errBatchDenied
	}
	return err
}

func (s *RuntimeLeaseService) attachBatch(ctx context.Context, tx runtimeLeaseTransaction, p RuntimeSessionPrincipal, offer *RunAssignedPayload) error {
	authority, ok := offer.Metadata["_openlinker_runtime_authority"].(map[string]any)
	if !ok {
		return nil
	}
	delete(authority, "delegation_batch")
	value, marked := authority["delegation_role"]
	delete(authority, "delegation_role")
	if !marked {
		return nil
	}
	role, ok := value.(string)
	if !ok || authority["source"] != "core" || authority["execution_profile"] != runtimeExecutionProfileStandard ||
		(role != "parent" && role != "child") || !batchCapable(p.Features, role == "child") || p.RuntimeContractDigest != RuntimeContractDigest {
		return newRuntimeLeaseError(RuntimeLeaseErrorIdentityMismatch, nil)
	}
	id := offer.AttemptIdentity
	if err := s.guardBatchLease(ctx, tx, p, id, role, false, true); err != nil {
		return err
	}
	delete(offer.Metadata, interaction.MetadataKey)
	if role == "child" {
		offer.Metadata = map[string]any{"_openlinker_runtime_authority": authority}
	}
	authority["delegation_batch"] = map[string]any{"role": role, "policy_version": 1, "run_id": id.RunID.String(),
		"attempt_id": id.AttemptID.String(), "fencing_token": id.FencingToken}
	return nil
}

func (s *RuntimeLeaseService) verifyBatchLease(ctx context.Context, tx runtimeLeaseTransaction, p RuntimeSessionPrincipal, id AttemptIdentity, bind bool) error {
	store, ok := tx.(*postgresRuntimeLeaseTransaction)
	if !ok {
		return nil
	}
	role, err := batchRole(ctx, store.tx, id.RunID)
	if err != nil || role == "" {
		return err
	}
	return s.guardBatchLease(ctx, tx, p, id, role, bind, false)
}

func (s *RuntimeLeaseService) guardBatchLease(ctx context.Context, t runtimeLeaseTransaction, p RuntimeSessionPrincipal, id AttemptIdentity, role string, bind, offering bool) error {
	store, ok := t.(*postgresRuntimeLeaseTransaction)
	if !ok || s.batchDeployment == "" || !batchCapable(p.Features, role == "child") || p.RuntimeContractDigest != RuntimeContractDigest {
		return newRuntimeLeaseError(RuntimeLeaseErrorStaleLease, nil)
	}
	if err := batchLeaseCheck(ctx, store.tx, s.batchDeployment, p, id, role, bind, offering); err != nil {
		if errors.Is(err, errBatchDenied) || errors.Is(err, errBatchNotFound) || errors.Is(err, errBatchExpired) || errors.Is(err, pgx.ErrNoRows) {
			return newRuntimeLeaseError(RuntimeLeaseErrorStaleLease, err)
		}
		return err
	}
	return nil
}

func batchLeaseCheck(ctx context.Context, tx pgx.Tx, deployment string, p RuntimeSessionPrincipal, id AttemptIdentity, role string, bind, offering bool) error {
	var actor uuid.UUID
	var correct bool
	err := tx.QueryRow(ctx, `SELECT user_id,agent_id=$2 AND status='running' AND active_attempt_id=$3 AND cancel_request_id IS NULL
        AND lease_id=$4 AND fencing_token=$5 AND run_deadline_at>clock_timestamp()
        AND request_metadata #>> '{_openlinker_runtime_authority,delegation_role}'=$6 FROM runs WHERE id=$1`,
		id.RunID, id.AgentID, id.AttemptID, id.LeaseID, id.FencingToken, role).Scan(&actor, &correct)
	if err != nil {
		return err
	}
	if !correct {
		return errBatchDenied
	}
	policy, err := batchPolicyFor(ctx, tx, deployment, actor)
	if err != nil {
		return err
	}
	switch role {
	case "parent":
		a, err := lockBatchAuthorization(ctx, tx, "a.parent_run_id=$1", id.RunID)
		if err != nil {
			return err
		}
		if a.state != "consumed" || a.parent != p.AgentID || a.attempt != nil && *a.attempt != id.AttemptID || a.attempt == nil && !bind && !offering {
			return errBatchDenied
		}
		if err = a.check(ctx, tx, policy, a.attempt == nil, &p.RuntimeSessionID); err != nil {
			return err
		}
		if bind && a.attempt == nil {
			tag, e := tx.Exec(ctx, `UPDATE runtime_delegation_authorizations SET parent_attempt_id=$2,revision=revision+1
                WHERE preview_ref=$1 AND parent_attempt_id IS NULL AND state='consumed' AND finish_by>clock_timestamp()`, a.preview, id.AttemptID)
			if e != nil {
				return e
			}
			if tag.RowsAffected() != 1 {
				return errBatchDenied
			}
		}
		return nil
	case "child":
		a, err := lockBatchAuthorization(ctx, tx, "a.preview_ref=(SELECT preview_ref FROM runtime_delegation_slots WHERE child_run_id=$1)", id.RunID)
		if err != nil {
			return err
		}
		if err = a.check(ctx, tx, policy, false, nil); err != nil {
			return err
		}
		if err = a.target(ctx, tx, policy, id.AgentID, true, &p.RuntimeSessionID, agentWorking); err != nil {
			return err
		}
		if err = batchParentLive(ctx, tx, a); err != nil {
			return err
		}
		var attempt *uuid.UUID
		err = tx.QueryRow(ctx, `SELECT s.child_attempt_id FROM runtime_delegation_slots s
            JOIN runtime_delegation_batches b ON b.batch_ref=s.batch_ref AND b.sealed_at IS NULL
            JOIN runtime_delegation_capacity c ON c.work_ref=s.work_ref AND c.child_run_id=s.child_run_id AND c.active
            JOIN run_delegations d ON d.child_run_id=s.child_run_id AND d.parent_run_id=b.parent_run_id
            WHERE s.child_run_id=$1 AND s.target_agent_id=$2 AND s.state='running'
            AND b.finish_by>clock_timestamp() AND d.caller_agent_id=$3 FOR UPDATE OF s`, id.RunID, id.AgentID, a.parent).Scan(&attempt)
		if err != nil {
			return err
		}
		if attempt != nil && *attempt != id.AttemptID || attempt == nil && !bind && !offering {
			return errBatchDenied
		}
		if bind && attempt == nil {
			_, err = tx.Exec(ctx, `UPDATE runtime_delegation_slots SET child_attempt_id=$2,started_at=clock_timestamp()
                WHERE child_run_id=$1 AND child_attempt_id IS NULL`, id.RunID, id.AttemptID)
		}
		return err
	}
	return errBatchDenied
}
