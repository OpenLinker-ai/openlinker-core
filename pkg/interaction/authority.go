package interaction

import (
	"context"
	"errors"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/mcpbinding"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type authority struct {
	id              Identity
	credential      uuid.UUID
	owner           uuid.UUID
	user            uuid.UUID
	rule            Rule
	version         int64
	runEnd          time.Time
	attemptEnd      time.Time
	leaseEnd        time.Time
	canceled        bool
	active          bool
	current         bool
	ownerGeneration int64
	userGeneration  int64
}

func (a authority) generation(actor uuid.UUID) int64 {
	if actor == a.owner {
		return a.ownerGeneration
	}
	if actor == a.user {
		return a.userGeneration
	}
	return 0
}

const authorityRelations = `
FROM run_attempts a JOIN runs r ON r.id=a.run_id
JOIN interaction_attempt_policies i ON i.attempt_id=a.id AND i.run_id=r.id
JOIN run_interaction_policies p ON p.run_id=i.run_id AND p.version=i.version AND p.agent_id=r.agent_id
JOIN interaction_policies c ON c.agent_id=p.agent_id JOIN agents g ON g.id=r.agent_id
JOIN users u ON u.id=r.user_id JOIN users o ON o.id=p.owner_id
WHERE a.id=$1`

const currentRelation = `COALESCE(p.can_wait AND r.agent_id=a.agent_id
AND g.creator_id=p.owner_id AND g.lifecycle_status='active' AND NOT g.browser_execution_profile
AND g.connection_mode='runtime' AND u.deleted_at IS NULL AND u.disabled_at IS NULL
AND o.deleted_at IS NULL AND o.disabled_at IS NULL AND c.owner_id=p.owner_id AND c.version=p.version AND c.enabled
AND p.rule=c.rules->p.audience AND p.required_features=c.required_features
AND (p.audience='owner' AND r.user_id=p.owner_id OR p.audience='public' AND g.visibility IN ('public','unlisted')
    OR p.audience='invited' AND r.user_id<>p.owner_id AND g.visibility='private'),false)`

func (s *Service) lockAuthority(ctx context.Context, tx pgx.Tx, attempt uuid.UUID) (authority, error) {
	return s.loadAuthority(ctx, tx, attempt, true)
}

func (s *Service) loadAuthority(ctx context.Context, tx pgx.Tx, attempt uuid.UUID, lock bool) (authority, error) {
	var a authority
	var sessionLock, requestLock string
	if lock {
		sessionLock, requestLock = " FOR SHARE OF s,n,t", " FOR UPDATE OF r,a FOR SHARE OF g,c,u,o"
	}
	var tokenEnd *time.Time
	var issuer uuid.UUID
	var heartbeatEnd time.Time
	var sessionOK bool
	var required, sessionFeatures, nodeFeatures []string
	var audience string
	err := tx.QueryRow(ctx, `SELECT s.credential_id,t.expires_at,t.creator_user_id,s.heartbeat_at+$2::bigint*interval '1 millisecond',s.features,n.features,
s.status IN ('active','draining','offline') AND n.status IN ('active','draining') AND n.revoked_at IS NULL
AND t.status='active_runtime' AND t.revoked_at IS NULL AND t.scopes @> ARRAY['agent:pull']::text[]
AND NOT EXISTS(SELECT 1 FROM runtime_sessions later WHERE later.worker_id=s.worker_id
 AND later.node_id=s.node_id AND later.agent_id=s.agent_id AND later.session_epoch>s.session_epoch)
FROM run_attempts a JOIN runtime_sessions s ON s.runtime_session_id=a.runtime_session_id AND s.agent_id=a.agent_id
 AND s.node_id=a.node_id AND s.worker_id=a.runtime_worker_id AND s.credential_id=a.runtime_token_id
JOIN runtime_nodes n ON n.node_id=s.node_id JOIN agent_tokens t ON t.id=s.credential_id AND t.agent_id=s.agent_id
WHERE a.id=$1`+sessionLock, attempt, s.options.HeartbeatTTL.Milliseconds()).Scan(&a.credential, &tokenEnd, &issuer, &heartbeatEnd, &sessionFeatures, &nodeFeatures, &sessionOK)
	if err != nil {
		return a, err
	}
	var valid bool
	var created time.Time
	err = tx.QueryRow(ctx, `SELECT r.id,a.id,a.lease_id,a.fencing_token,a.node_id,a.agent_id,a.runtime_worker_id,a.runtime_session_id,
r.user_id,p.owner_id,p.rule,p.version,p.required_features,p.audience,r.run_deadline_at,a.attempt_deadline_at,
LEAST(r.lease_expires_at,a.lease_expires_at,r.attempt_deadline_at,a.attempt_deadline_at,r.run_deadline_at),
r.cancel_requested_at IS NOT NULL,
COALESCE(p.can_wait AND r.status='running' AND r.dispatch_state='executing' AND r.active_attempt_id=a.id
AND r.agent_id=a.agent_id AND r.runtime_node_id=a.node_id AND r.runtime_worker_id=a.runtime_worker_id
AND r.lease_id=a.lease_id AND r.fencing_token=a.fencing_token AND r.lease_token_id=a.runtime_token_id
AND r.runtime_session_id=a.runtime_session_id AND r.lease_expires_at IS NOT NULL AND a.lease_expires_at IS NOT NULL
AND a.active_runtime_session_id=a.runtime_session_id AND a.slot_released_at IS NULL
AND a.executor_type='runtime' AND a.accepted_at IS NOT NULL AND a.finished_at IS NULL,false),
a.created_at,`+currentRelation+authorityRelations+requestLock, attempt).Scan(
		&a.id.RunID, &a.id.AttemptID, &a.id.LeaseID, &a.id.FencingToken, &a.id.NodeID, &a.id.AgentID, &a.id.WorkerID, &a.id.RuntimeSessionID,
		&a.user, &a.owner, &a.rule, &a.version, &required, &audience, &a.runEnd, &a.attemptEnd, &a.leaseEnd, &a.canceled, &valid, &created, &a.current)
	if err != nil {
		return a, err
	}
	if tokenEnd != nil && tokenEnd.Before(a.leaseEnd) {
		a.leaseEnd = *tokenEnd
	}
	if heartbeatEnd.Before(a.leaseEnd) {
		a.leaseEnd = heartbeatEnd
	}
	if err := a.checkRelation(ctx, tx, created, audience, lock); err != nil {
		return a, err
	}
	a.active = a.current && valid && issuer == a.owner && sessionOK && covers(sessionFeatures, required) && covers(nodeFeatures, required)
	return a, nil
}

func historyAuthority(ctx context.Context, tx pgx.Tx, attempt uuid.UUID) (authority, error) {
	var a authority
	var audience string
	var created time.Time
	err := tx.QueryRow(ctx, `SELECT r.id,a.id,a.fencing_token,a.node_id,a.agent_id,r.user_id,p.owner_id,
p.rule,p.version,p.audience,a.created_at,`+currentRelation+authorityRelations, attempt).Scan(
		&a.id.RunID, &a.id.AttemptID, &a.id.FencingToken, &a.id.NodeID, &a.id.AgentID,
		&a.user, &a.owner, &a.rule, &a.version, &audience, &created, &a.current)
	if err != nil {
		return a, err
	}
	err = a.checkRelation(ctx, tx, created, audience, false)
	return a, err
}

func (a *authority) checkRelation(ctx context.Context, tx pgx.Tx, created time.Time, audience string, lock bool) error {
	var valid bool
	err := tx.QueryRow(ctx, `SELECT COALESCE(u.generation,1),COALESCE(o.generation,1),
(u.lost_at IS NULL OR u.lost_at<$3) AND (o.lost_at IS NULL OR o.lost_at<$3)
FROM (VALUES (1)) v LEFT JOIN work_plan_principals u ON u.user_id=$1
LEFT JOIN work_plan_principals o ON o.user_id=$2`, a.user, a.owner, created).Scan(&a.userGeneration, &a.ownerGeneration, &valid)
	if err != nil {
		return err
	}
	a.current = a.current && valid
	if audience == "invited" && a.current {
		var grantLock string
		if lock {
			grantLock = " FOR SHARE OF g,s"
		}
		var approved bool
		err = tx.QueryRow(ctx, `SELECT true FROM run_authorization_basis b JOIN collaboration_grants g ON g.id=b.grant_id
AND g.version=b.grant_version JOIN agent_owner_settings s ON s.agent_id=g.resource_id
WHERE b.run_id=$1 AND b.basis='grant' AND g.status='active' AND g.grantee_id=$2
AND g.owner_id=$3 AND g.resource_id=$4 AND s.invitations_enabled`+grantLock, a.id.RunID, a.user, a.owner, a.id.AgentID).Scan(&approved)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		a.current = approved
	}
	return nil
}

func (a authority) verifyOrigin(ctx context.Context, tx pgx.Tx, origin Origin) error {
	if a.credential != origin.CredentialID || origin.AttachmentID == uuid.Nil {
		return ErrStale
	}
	var valid bool
	err := tx.QueryRow(ctx, `SELECT true FROM runtime_session_attachments t JOIN runtime_sessions s USING(runtime_session_id)
WHERE t.runtime_session_id=$1 AND t.id=$2 AND t.detached_at IS NULL AND t.core_instance_id=s.attached_core_instance_id
AND s.status IN ('active','draining') AND t.transport IN ('websocket','long_poll') FOR SHARE OF t`,
		a.id.RuntimeSessionID, origin.AttachmentID).Scan(&valid)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrStale
	}
	return err
}

func (s *Service) verifyRequest(ctx context.Context, tx pgx.Tx, a authority, r Request, lock bool) (uuid.UUID, error) {
	actor := a.rule.decider(r.Kind, r.Environment, a.user, a.owner)
	if actor == uuid.Nil || !r.valid() {
		return uuid.Nil, ErrStale
	}
	return s.verifyActor(ctx, tx, a, r, actor, lock)
}

func (s *Service) verifyActor(ctx context.Context, tx pgx.Tx, a authority, r Request, actor uuid.UUID, lock bool) (uuid.UUID, error) {
	if !a.current || actor == uuid.Nil {
		return uuid.Nil, ErrStale
	}
	if r.Environment == "sandbox" {
		return actor, nil
	}
	if r.Environment != "owner_credentials" || actor != a.owner {
		return uuid.Nil, ErrStale
	}
	target, _ := uuid.Parse(r.TargetAgentID)
	ref := mcpbinding.Reference{Digest: r.BindingDigest}
	ref.BindingID, _ = uuid.Parse(r.BindingID)
	var valid bool
	var targetLock string
	if lock {
		targetLock = " FOR SHARE OF g"
	}
	err := tx.QueryRow(ctx, `SELECT true FROM run_mcp_binding_snapshots b JOIN agents g ON g.id=b.target_agent_id
WHERE b.run_id=$1 AND b.binding_id=$2 AND b.target_agent_id=$3 AND b.owner_user_id=$4 AND g.creator_id=$4
AND b.digest=$5 AND b.tool->>'name'=$6`+targetLock, a.id.RunID, ref.BindingID, target, a.owner, ref.Digest, r.Tool).Scan(&valid)
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, ErrStale
	}
	if err != nil {
		return uuid.Nil, err
	}
	if lock {
		err = mcpbinding.Authorize(ctx, tx, a.id.RunID, a.id.AgentID, target, ref, s.secret)
	} else {
		err = mcpbinding.AuthorizeSnapshot(ctx, tx, a.id.RunID, a.id.AgentID, target, ref, s.secret)
	}
	if err != nil {
		var failure *httpx.HTTPError
		if errors.As(err, &failure) && failure.Status < 500 {
			return uuid.Nil, ErrStale
		}
		return uuid.Nil, err
	}
	return actor, nil
}

func databaseTime(ctx context.Context, tx pgx.Tx) (time.Time, error) {
	var now time.Time
	err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now)
	return now, err
}

func (a authority) reason(now, deadline time.Time) string {
	switch {
	case a.canceled:
		return "canceled"
	case !a.active || !now.Before(a.leaseEnd):
		return "aborted"
	case !deadline.IsZero() && !now.Before(deadline):
		return "expired"
	default:
		return ""
	}
}
