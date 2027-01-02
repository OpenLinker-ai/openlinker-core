package agentgrant

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
)

const Feature = "collab_callers.v1"

type Reference struct {
	ID      uuid.UUID
	Version int64
}

func Readable(mode string) bool {
	return mode == "on" || mode == "drain"
}

func CheckDrain(ctx context.Context, pool *pgxpool.Pool, mode string) error {
	if Readable(mode) {
		return nil
	}
	var active bool
	err := pool.QueryRow(ctx, `SELECT EXISTS (
        SELECT 1 FROM run_authorization_basis b JOIN runs r ON r.id=b.run_id WHERE b.grant_id IS NOT NULL AND r.status='running'
    )`).Scan(&active)
	if err != nil {
		return fmt.Errorf("check collaboration drain: %w", err)
	}
	if active {
		return errors.New("active collaboration runs remain, set AGENT_SHARING_MODE=drain before disabling")
	}
	return nil
}

func userToken(p *auth.AuthPrincipal) bool {
	return p != nil && p.AuthMethod == auth.AuthMethodUserToken && (p.Source == auth.SourceUserToken || p.Source == auth.SourceGRPC) && p.TokenID != nil && p.UserStatusVerified
}

func CanManage(p *auth.AuthPrincipal, agentID uuid.UUID) bool {
	return p.WebSession() || (userToken(p) && p.Allows("agent-collaborators:manage", "agent", &agentID))
}

func canRead(p *auth.AuthPrincipal, id uuid.UUID, ref Reference) bool {
	return p.WebSession() || (userToken(p) && p.Allows("agents:read", "agent", &id) && p.CollaborationGrants[ref.ID] == ref.Version)
}

func canCall(p *auth.AuthPrincipal, id uuid.UUID) bool {
	return p.WebSession() || (p != nil && p.Source == auth.SourceGRPC && p.AuthMethod == auth.AuthMethodJWT && p.UserStatusVerified && p.JWTTokenVersion != nil && p.TokenID == nil) ||
		(userToken(p) && p.Allows("agents:run", "agent", &id) && p.Allows("shared-agents:run", "agent", &id))
}

func Resolve(ctx context.Context, q db.DBTX, p *auth.AuthPrincipal, userID, agentID uuid.UUID, expected *Reference) (Reference, error) {
	return resolve(ctx, q, p, userID, agentID, expected, false)
}

func ResolveForDirectory(ctx context.Context, q db.DBTX, p *auth.AuthPrincipal, userID, agentID uuid.UUID) (Reference, error) {
	return resolve(ctx, q, p, userID, agentID, nil, true)
}

func resolve(ctx context.Context, q db.DBTX, p *auth.AuthPrincipal, userID, agentID uuid.UUID, expected *Reference, directory bool) (Reference, error) {
	readAllowed := directory && userToken(p) && p.Allows("agents:read", "agent", &agentID)
	if p == nil || p.UserID != userID || (!canCall(p, agentID) && !readAllowed) {
		return Reference{}, pgx.ErrNoRows
	}
	var ref Reference
	statement := `SELECT g.id,g.version
        FROM collaboration_grants g
        JOIN agents a ON a.id=g.resource_id AND a.creator_id=g.owner_id
        JOIN agent_owner_settings s ON s.agent_id=a.id AND s.invitations_enabled
        JOIN users u ON u.id=g.grantee_id AND u.disabled_at IS NULL AND u.deleted_at IS NULL
        WHERE g.resource_id=$1 AND g.grantee_id=$2 AND g.status='active'
            AND a.lifecycle_status='active' AND a.visibility='private' AND NOT a.browser_execution_profile
            AND NOT EXISTS (SELECT 1 FROM runtime_agent_execution_profiles ep WHERE ep.agent_id=a.id AND ep.execution_profile='browser')`
	if expected != nil {
		statement += " FOR SHARE OF g,a,s,u"
	}
	err := q.QueryRow(ctx, statement, agentID, userID).Scan(&ref.ID, &ref.Version)
	if err != nil {
		return Reference{}, err
	}
	if (expected != nil && *expected != ref) || (userToken(p) && p.CollaborationGrants[ref.ID] != ref.Version) {
		return Reference{}, pgx.ErrNoRows
	}
	return ref, nil
}

func AllowsRetry(ctx context.Context, q db.DBTX, principal *auth.AuthPrincipal, agentID uuid.UUID, keyHash []byte, source string) bool {
	if !canCall(principal, agentID) || len(keyHash) == 0 {
		return false
	}
	var ref Reference
	if err := q.QueryRow(ctx, `SELECT b.grant_id,b.grant_version FROM runs r
   JOIN run_authorization_basis b ON b.run_id=r.id AND b.basis='grant'
   WHERE r.user_id=$1 AND r.agent_id=$2 AND r.idempotency_key_hash=$3 AND r.source=$4 AND r.runtime_contract_id='openlinker.runtime.v2'`,
		principal.UserID, agentID, keyHash, source).Scan(&ref.ID, &ref.Version); err != nil {
		return false
	}
	return !userToken(principal) || principal.CollaborationGrants[ref.ID] == ref.Version
}
