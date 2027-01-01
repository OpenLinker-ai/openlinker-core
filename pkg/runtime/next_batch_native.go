package runtime

import (
	"context"
	"errors"
	"slices"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/jackc/pgx/v5"
)

func filterNativeBatchClaim(ctx context.Context, tx runtimeLeaseTransaction, p RuntimeSessionPrincipal, locked lockedRuntimeLeasePrincipal, claim *db.LockNextClaimableRuntimeRunForAgentParams) error {
	if len(claim.DelegationRoles) == 0 {
		return nil
	}
	if p.RuntimeContractDigest != RuntimeContractDigest {
		claim.DelegationRoles = nil
		return nil
	}
	store, ok := tx.(*postgresRuntimeLeaseTransaction)
	if !ok {
		return nil
	}
	enabled, err := batchInstalled(ctx, store.tx)
	if err != nil {
		return err
	}
	if !enabled {
		claim.DelegationRoles = nil
		return nil
	}
	roles := claim.DelegationRoles
	claim.DelegationRoles = nil
	if slices.Contains(roles, "parent") && batchCapable(locked.node.Features, false) && batchCapable(locked.session.Features, false) {
		claim.DelegationRoles = append(claim.DelegationRoles, "parent")
	}
	if !slices.Contains(roles, "child") || !batchCapable(locked.node.Features, true) || !batchCapable(locked.session.Features, true) {
		return nil
	}
	binding, _ := NativeIsolationBinding(p.Features)
	session, _ := NativeIsolationBinding(locked.session.Features)
	node, _ := NativeIsolationBinding(locked.node.Features)
	if binding == "" || session != binding || node != binding {
		return nil
	}
	var trusted bool
	err = store.tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM public.runtime_native_bindings b
  JOIN agents a ON a.id=b.agent_id AND a.creator_id=b.operator_id
  WHERE b.agent_id=$1 AND b.enabled AND b.native_binding=$2)`, p.AgentID, binding).Scan(&trusted)
	if err == nil && trusted {
		claim.DelegationRoles = append(claim.DelegationRoles, "child")
	}
	return err
}

func verifyBatchNativeExecution(ctx context.Context, tx pgx.Tx, p RuntimeEventPrincipal, id RuntimeAttemptIdentity, hold agentHold) error {
	role, err := batchRole(ctx, tx, id.RunID)
	if err != nil || role != "child" {
		return err
	}
	if p.RuntimeContractDigest != RuntimeContractDigest || p.NativeBinding == "" || p.RuntimeSessionID == nil || id.RuntimeSessionID == nil || p.NodeID == nil || p.AgentID != id.AgentID {
		return errBatchDenied
	}
	var allowed bool
	err = tx.QueryRow(ctx, `SELECT true FROM runtime_delegation_slots s
  JOIN runtime_delegation_approved_slots x ON x.preview_ref=s.preview_ref AND x.ordinal=s.ordinal AND x.target_agent_id=s.target_agent_id
  JOIN runtime_delegation_targets t ON t.deployment_id=x.deployment_id AND t.parent_agent_id=x.parent_agent_id
    AND t.target_agent_id=x.target_agent_id AND t.generation=x.target_generation AND t.operator_id=x.operator_id AND t.readonly_verified
  JOIN public.runtime_native_bindings b ON b.agent_id=t.target_agent_id AND b.operator_id=t.operator_id AND b.generation=t.native_generation AND b.enabled
  JOIN agents a ON a.id=b.agent_id AND a.creator_id=b.operator_id AND a.lifecycle_status='active'
  JOIN runtime_sessions c ON c.agent_id=a.id AND c.runtime_session_id=$4 AND c.node_id=$5
  JOIN runtime_nodes n ON n.node_id=c.node_id AND n.runtime_contract_digest=c.runtime_contract_digest
  JOIN runtime_sessions original ON original.agent_id=c.agent_id AND original.runtime_session_id=$6 AND original.node_id=n.node_id
    AND original.runtime_contract_digest=c.runtime_contract_digest
  WHERE s.child_run_id=$1 AND s.child_attempt_id=$2 AND a.id=$3 AND c.runtime_contract_digest=$7 AND b.native_binding=$8
    AND public.runtime_native_matches(c.features,b.native_binding) AND public.runtime_native_matches(n.features,b.native_binding)
    AND public.runtime_native_matches(original.features,b.native_binding)
    AND c.features @> $9::text[] AND n.features @> $9::text[] AND original.features @> $9::text[]
  FOR SHARE OF b,t `+string(hold), id.RunID, id.AttemptID, id.AgentID, p.RuntimeSessionID, p.NodeID, id.RuntimeSessionID, RuntimeContractDigest,
		p.NativeBinding, []string{RuntimeDelegatedRunReadFeature, batchFeature, joinFeature, batchReadonlyFeature}).Scan(&allowed)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && !allowed {
		return errBatchDenied
	}
	return err
}
