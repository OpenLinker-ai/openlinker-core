package runtime

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
)

type freshStage int

const (
	freshExecuting freshStage = iota
	freshOffering
	freshAccepting
	freshSettling
)

func freshTemporary(err error) bool {
	var failure *pgconn.PgError
	return errors.As(err, &failure) && (failure.Code == "55P03" || failure.Code == "40001" || failure.Code == "40P01")
}

func freshDenied(err error) bool {
	return IsRuntimeLeaseError(err, RuntimeLeaseErrorStaleLease) || errors.Is(err, pgx.ErrNoRows)
}

type freshExecution struct {
	session    uuid.UUID
	generation int64
	turn       uuid.UUID
	root       string
	isolation  string
	audience   string
	policy     int64
	files      bool
	started    bool
}

func freshStale() error {
	return newRuntimeLeaseError(RuntimeLeaseErrorStaleLease, nil)
}

func freshClaimFilter(ctx context.Context, tx runtimeLeaseTransaction, p RuntimeSessionPrincipal, claim *db.LockNextClaimableRuntimeRunForAgentParams) error {
	store, ok := tx.(*postgresRuntimeLeaseTransaction)
	if !ok {
		return nil
	}
	var installed bool
	if err := store.tx.QueryRow(ctx, `SELECT to_regclass('public.work_session_scopes') IS NOT NULL`).Scan(&installed); err != nil || !installed {
		return err
	}
	binding, proven := NativeIsolationBinding(p.Features)
	enabled := proven && p.RuntimeContractDigest == RuntimeContractDigest && slices.Contains(p.Features, "fresh_session.v1")
	return store.tx.QueryRow(ctx, `SELECT ARRAY(
		SELECT r.id FROM runs r JOIN work_session_turns t ON t.run_id=r.id
		JOIN work_session_scopes x ON x.session_id=t.session_id
		LEFT JOIN work_session_executions e ON e.run_id=r.id
		WHERE r.agent_id=$1 AND r.status='running' AND r.dispatch_state IN ('pending','retry_wait') AND
			(NOT $2 OR e.run_id IS NULL OR e.attempt_id IS NOT NULL OR e.revoked_at IS NOT NULL
			OR x.state<>'sealed' OR x.closed_at IS NOT NULL OR x.generation<>e.generation
			OR x.node_id<>$3 OR x.credential_id<>$4 OR x.worker_id<>$5
			OR NOT EXISTS(SELECT FROM runtime_native_bindings b JOIN agents a ON a.id=b.agent_id AND a.creator_id=b.operator_id
				WHERE b.agent_id=r.agent_id AND b.enabled AND b.native_binding=$7 AND b.generation=x.native_generation)
			OR e.kind='files' AND (NOT x.allow_files OR NOT $6))
	)`, p.AgentID, enabled, p.NodeID, p.CredentialID, p.WorkerID, slices.Contains(p.Features, "readonly_input.v1"), binding).Scan(&claim.FreshExcludedRuns)
}

func freshRunGuard(ctx context.Context, tx pgx.Tx, p RuntimeEventPrincipal, id RuntimeAttemptIdentity, stage freshStage) (*freshExecution, error) {
	protected, err := protectedSessionTurn(ctx, tx, id.RunID)
	if err != nil || !protected {
		return nil, err
	}
	if err = workauthority.CheckWrite(ctx, tx); err != nil {
		return nil, err
	}
	offer := stage == freshOffering
	if p.CredentialID == nil || p.NodeID == nil || p.WorkerID == nil || p.RuntimeSessionID == nil || p.AttachmentID == nil ||
		p.AgentID != id.AgentID || p.RuntimeContractDigest != RuntimeContractDigest || p.NativeBinding == "" {
		return nil, freshStale()
	}
	lockCtx := ctx
	hold, clause := "FOR SHARE", "FOR UPDATE OF x,e FOR SHARE OF a,nb NOWAIT"
	if stage == freshSettling {
		hold, clause = "FOR KEY SHARE", "FOR UPDATE OF x,e FOR SHARE OF nb NOWAIT FOR KEY SHARE OF a NOWAIT"
	}
	if stage == freshExecuting || stage == freshSettling {
		var cancel context.CancelFunc
		lockCtx, cancel = context.WithTimeout(ctx, 250*time.Millisecond)
		defer cancel()
		tag, err := tx.Exec(lockCtx, "SELECT id FROM agents WHERE id=$1 "+hold, p.AgentID)
		if err != nil {
			return nil, err
		}
		if tag.RowsAffected() != 1 {
			return nil, freshStale()
		}
	}
	var f freshExecution
	var owner uuid.UUID
	var auth runAuthorization
	var bound bool
	err = tx.QueryRow(lockCtx, `SELECT x.session_id,x.generation,e.turn_id,s.root_context_id,x.isolation_ref,v.audience_ref,x.policy_version,
		e.kind='files',e.started_at IS NOT NULL,s.owner_id,b.grant_id,coalesce(b.grant_version,0),e.attempt_id IS NOT NULL
		FROM work_session_executions e JOIN work_session_scopes x ON x.session_id=e.session_id AND x.generation=e.generation
		JOIN work_sessions s ON s.id=x.session_id AND s.reserved AND s.state='active'
		JOIN work_session_previews v ON v.preview_ref=e.preview_ref AND v.consumed_at IS NOT NULL AND v.invalidated_at IS NULL
		JOIN runs r ON r.id=e.run_id AND r.user_id=s.owner_id AND r.agent_id=s.agent_id
		JOIN run_authorization_basis b ON b.run_id=r.id
		JOIN agents a ON a.id=s.agent_id AND a.lifecycle_status='active' AND NOT a.browser_execution_profile AND a.connection_mode='runtime'
		JOIN runtime_native_bindings nb ON nb.agent_id=a.id AND nb.operator_id=a.creator_id AND nb.enabled
			AND nb.generation=x.native_generation AND nb.native_binding=$11
		WHERE e.run_id=$1 AND e.revoked_at IS NULL AND x.state='sealed' AND x.closed_at IS NULL
		AND x.node_id=$2 AND x.credential_id=$3 AND x.worker_id=$4 AND s.agent_id=$5
		AND ((($6 OR ($10 AND e.kind<>'files')) AND e.attempt_id IS NULL) OR (e.attempt_id=$7 AND e.lease_id=$8 AND e.fencing_token=$9))
		AND (b.basis='owner' AND a.creator_id=s.owner_id OR b.basis IN ('public','unlisted') AND a.visibility=b.basis OR b.basis='grant')
		AND NOT EXISTS(SELECT FROM runtime_agent_execution_profiles ep WHERE ep.agent_id=s.agent_id AND ep.execution_profile='browser')
		AND (e.kind<>'files' OR x.allow_files) AND x.cost_cents=r.cost_cents
		`+clause,
		id.RunID, *p.NodeID, *p.CredentialID, *p.WorkerID, p.AgentID, offer, id.AttemptID, id.LeaseID, id.FencingToken, stage == freshAccepting, p.NativeBinding).Scan(
		&f.session, &f.generation, &f.turn, &f.root, &f.isolation, &f.audience, &f.policy, &f.files, &f.started, &owner, &auth.GrantID, &auth.GrantVersion, &bound)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, freshStale()
	}
	if err != nil {
		return nil, err
	}
	if err = auth.lockGrant(ctx, tx, owner, p.AgentID); err != nil {
		var denied *httpx.HTTPError
		if errors.As(err, &denied) && denied.Status == 403 {
			return nil, freshStale()
		}
		return nil, err
	}
	if err = f.authorize(ctx, tx); err != nil {
		return nil, err
	}
	if !bound && (f.files || stage == freshAccepting) {
		tag, err := tx.Exec(ctx, `UPDATE work_session_executions SET attempt_id=$2,lease_id=$3,fencing_token=$4,bound_at=clock_timestamp()
			WHERE run_id=$1 AND attempt_id IS NULL AND revoked_at IS NULL`, id.RunID, id.AttemptID, id.LeaseID, id.FencingToken)
		if err != nil {
			return nil, err
		}
		if tag.RowsAffected() != 1 {
			return nil, freshStale()
		}
		if f.files {
			tag, err = tx.Exec(ctx, `UPDATE work_input_claims SET attempt_id=$2,lease_id=$3,fencing_token=$4,bound_at=clock_timestamp()
				WHERE run_id=$1 AND attempt_id IS NULL AND withheld_at IS NULL`, id.RunID, id.AttemptID, id.LeaseID, id.FencingToken)
			if err != nil {
				return nil, err
			}
			if tag.RowsAffected() != 1 {
				return nil, freshStale()
			}
		}
	}
	if err = f.live(ctx, tx, p, id, offer); err != nil {
		return nil, err
	}
	return &f, nil
}

func (f freshExecution) authorize(ctx context.Context, tx pgx.Tx) error {
	features := []string{"desk", "snapshots", "fresh_sessions"}
	if f.files {
		features = append(features, "proposal_files")
	}
	var ok bool
	err := tx.QueryRow(ctx, `WITH expected AS (
		SELECT owner_id AS who,owner_epoch AS epoch FROM work_sessions WHERE id=$1
		UNION ALL SELECT user_id,epoch FROM work_session_members WHERE session_id=$1 AND status='active'
	), policies AS (
		SELECT feature,config_version FROM work_next_policies WHERE feature=ANY($3::text[]) AND mode='on' AND required_protocol=2
	), instances AS (
		SELECT * FROM work_next_instances WHERE retired_at IS NULL
	)
	SELECT EXISTS(SELECT FROM work_session_scopes x JOIN work_mode w ON w.singleton AND w.ready AND w.verified
		AND x.incarnation=w.incarnation AND w.mode='on' AND w.extensions->>'sessions'='on'
		AND (NOT $4 OR w.extensions->>'files'='on')
		JOIN work_fixed_audiences a ON a.session_id=x.session_id AND a.generation=x.generation
		JOIN work_next_control n ON n.singleton AND n.initialized
		WHERE x.session_id=$1 AND x.generation=$2 AND x.closed_at IS NULL AND a.members=work_fixed_members($1)
			AND NOT EXISTS(SELECT FROM expected m WHERE NOT EXISTS(
				SELECT FROM work_accounts b JOIN users u ON u.id=b.user_id AND u.disabled_at IS NULL
				LEFT JOIN work_next_members g ON g.user_id=b.user_id
				WHERE b.user_id=m.who AND b.epoch=m.epoch AND b.pilot AND b.eligible AND NOT b.erased
					AND b.invalidated_at IS NULL AND coalesce(g.enabled,n.all_users)))
			AND (SELECT count(*) FROM policies)=cardinality($3::text[])
			AND (SELECT count(DISTINCT pilot_digest) FROM instances)=1
			AND NOT EXISTS(SELECT FROM instances i CROSS JOIN policies p WHERE i.protocol<>2 OR i.config_version<p.config_version
				OR i.features->>p.feature IS DISTINCT FROM 'on' OR i.heartbeat_at<=clock_timestamp()-interval '30 seconds'
				OR i.heartbeat_at>clock_timestamp()))`, f.session, f.generation, features, f.files).Scan(&ok)
	if err != nil {
		return err
	}
	if !ok {
		return freshStale()
	}
	return nil
}

func (f freshExecution) live(ctx context.Context, tx pgx.Tx, p RuntimeEventPrincipal, id RuntimeAttemptIdentity, offer bool) error {
	var ok bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM runs r
		JOIN run_attempts t ON r.active_attempt_id=t.id AND t.run_id=r.id AND t.agent_id=r.agent_id AND t.finished_at IS NULL
		JOIN runtime_sessions s ON s.runtime_session_id=t.runtime_session_id AND t.node_id=s.node_id
			AND t.runtime_worker_id=s.worker_id AND t.runtime_token_id=s.credential_id AND s.agent_id=r.agent_id
		JOIN runtime_nodes n ON n.node_id=s.node_id AND n.runtime_contract_digest=s.runtime_contract_digest
		JOIN runtime_session_attachments h ON h.runtime_session_id=s.runtime_session_id AND h.core_instance_id=s.attached_core_instance_id
		JOIN agent_tokens k ON k.id=s.credential_id AND k.agent_id=r.agent_id AND k.status='active_runtime'
			AND k.revoked_at IS NULL AND (k.expires_at IS NULL OR k.expires_at>clock_timestamp()) AND 'agent:pull'=ANY(k.scopes)
		WHERE r.id=$1 AND r.status='running' AND r.cancel_request_id IS NULL AND r.run_deadline_at>clock_timestamp()
			AND r.lease_id=t.lease_id AND r.fencing_token=t.fencing_token AND t.id=$2 AND t.lease_id=$3 AND t.fencing_token=$4
			AND t.attempt_deadline_at>clock_timestamp() AND s.runtime_session_id=$5 AND s.runtime_contract_digest=$6 AND h.id=$7 AND h.detached_at IS NULL
			AND s.node_id=$8 AND s.credential_id=$9 AND s.worker_id=$10
			AND n.status='active' AND n.revoked_at IS NULL AND s.status='active' AND n.draining_at IS NULL AND s.drain_requested_at IS NULL
			AND 'fresh_session.v1'=ANY(s.features) AND 'fresh_session.v1'=ANY(n.features)
			AND public.runtime_native_matches(s.features,$13) AND public.runtime_native_matches(n.features,$13)
			AND (NOT $11 OR 'readonly_input.v1'=ANY(s.features) AND 'readonly_input.v1'=ANY(n.features))
			AND s.heartbeat_at BETWEEN clock_timestamp()-interval '2 minutes' AND clock_timestamp()
			AND n.last_seen_at BETWEEN clock_timestamp()-interval '2 minutes' AND clock_timestamp()
			AND (($12 AND r.dispatch_state='offered' AND t.accepted_at IS NULL AND t.offer_expires_at>clock_timestamp())
				OR (NOT $12 AND r.dispatch_state='executing' AND t.accepted_at IS NOT NULL AND t.lease_expires_at>clock_timestamp())))`,
		id.RunID, id.AttemptID, id.LeaseID, id.FencingToken, *p.RuntimeSessionID, RuntimeContractDigest, *p.AttachmentID, *p.NodeID, *p.CredentialID, *p.WorkerID, f.files, offer, p.NativeBinding).Scan(&ok)
	if err != nil {
		return err
	}
	if !ok {
		return freshStale()
	}
	return nil
}

func verifyFreshLease(ctx context.Context, tx runtimeLeaseTransaction, p RuntimeSessionPrincipal, id AttemptIdentity, stage freshStage) error {
	if store, ok := tx.(*postgresRuntimeLeaseTransaction); ok {
		f, err := freshRunGuard(ctx, store.tx, p.EventPrincipal(), id.RuntimeIdentity(), stage)
		if err == nil && f != nil && f.files {
			_, _, err = f.inputs(ctx, store.tx, id.RuntimeIdentity())
		}
		return err
	}
	return nil
}
