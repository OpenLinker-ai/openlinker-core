package usertoken

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/OpenLinker-ai/openlinker-core/pkg/agentgrant"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
)

const maxCollaborationSnapshots = 256

type collaborationSnapshot struct {
	ID      uuid.UUID `json:"id"`
	Version int64     `json:"version"`
	AgentID uuid.UUID `json:"agent_id"`
	Name    string    `json:"name"`
	Role    string    `json:"role"`
}

func (s *Service) SetAgentSharingMode(mode string) {
	s.sharingMode = mode
}

func (s *Service) sharingEnabled() bool {
	return agentgrant.Readable(s.sharingMode)
}

func (s *Service) snapshots(ctx context.Context, tx pgx.Tx, user uuid.UUID) ([]collaborationSnapshot, error) {
	if !s.sharingEnabled() {
		return nil, nil
	}
	rows, err := tx.Query(ctx, `SELECT g.id,g.version,g.resource_id,a.name,g.role
        FROM collaboration_grants g JOIN agents a ON a.id=g.resource_id AND a.creator_id=g.owner_id
        WHERE g.grantee_id=$1 AND g.status='active' AND NOT a.browser_execution_profile
        AND NOT EXISTS (SELECT 1 FROM runtime_agent_execution_profiles ep WHERE ep.agent_id=a.id AND ep.execution_profile='browser')
        ORDER BY g.id LIMIT $2 FOR SHARE OF g`, user, maxCollaborationSnapshots+1)
	if err != nil {
		return nil, httpx.Internal("查询共享 Agent 失败")
	}
	grants, err := pgx.CollectRows(rows, pgx.RowToStructByPos[collaborationSnapshot])
	if err != nil {
		return nil, httpx.Internal("读取共享 Agent 失败")
	}
	if len(grants) > maxCollaborationSnapshots {
		return nil, httpx.Unprocessable("共享 Agent 超过 256 个，无法生成授权快照")
	}
	return grants, nil
}

func saveSnapshots(ctx context.Context, tx pgx.Tx, tokenID, userID uuid.UUID, grants []collaborationSnapshot) error {
	if len(grants) == 0 {
		return nil
	}
	ids := make([]uuid.UUID, len(grants))
	versions := make([]int64, len(grants))
	for i, g := range grants {
		ids[i] = g.ID
		versions[i] = g.Version
	}
	_, err := tx.Exec(ctx, `INSERT INTO user_token_collaboration_grants(token_id,grant_id,grant_version)
        SELECT $1,g.id,g.version FROM unnest($3::uuid[],$4::bigint[]) AS chosen(id,version)
        JOIN collaboration_grants g ON g.id=chosen.id AND g.version=chosen.version
        WHERE g.grantee_id=$2 AND g.status='active'`, tokenID, userID, ids, versions)
	if err != nil {
		return httpx.Internal("无法保存共享 Agent 快照")
	}
	return nil
}

func (s *Service) verifiedSnapshots(ctx context.Context, token uuid.UUID) (map[uuid.UUID]int64, error) {
	if !s.sharingEnabled() {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, "SELECT grant_id,grant_version FROM user_token_collaboration_grants WHERE token_id=$1", token)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := map[uuid.UUID]int64{}
	for rows.Next() {
		var id uuid.UUID
		var version int64
		if err = rows.Scan(&id, &version); err != nil {
			return nil, err
		}
		result[id] = version
	}
	return result, rows.Err()
}

func (s *Service) collaborationScopes(g *cliGrant) bool {
	if !s.sharingEnabled() {
		return false
	}
	for _, scope := range g.Scopes {
		switch scope {
		case "agents:read", "runs:read", "agents:run", "shared-agents:run":
			return true
		}
	}
	return false
}

func (s *Service) presentedSnapshots(ctx context.Context, tx pgx.Tx, g *cliGrant, user uuid.UUID) ([]collaborationSnapshot, string, error) {
	if !s.collaborationScopes(g) {
		return nil, "", nil
	}
	grants, err := s.snapshots(ctx, tx, user)
	if err != nil {
		return nil, "", err
	}
	if len(grants) == 0 {
		return nil, "", nil
	}
	raw, err := json.Marshal(grants)
	if err != nil {
		return nil, "", httpx.Internal("CLI authorization unavailable")
	}
	return grants, cliHash(g.DeviceHash + "|" + user.String() + "|" + string(raw)), nil
}

func (s *Service) presentCLI(ctx context.Context, tx pgx.Tx, g *cliGrant, user uuid.UUID, out map[string]any) error {
	grants, digest, err := s.presentedSnapshots(ctx, tx, g, user)
	if err != nil {
		return err
	}
	if digest == "" {
		return nil
	}
	raw, err := json.Marshal(grants)
	if err != nil {
		return httpx.Internal("CLI authorization unavailable")
	}
	_, err = tx.Exec(ctx, `INSERT INTO cli_login_grant_snapshots(device_hash,user_id,grants,digest)
        VALUES($1,$2,$3,$4)
        ON CONFLICT (device_hash,user_id) DO UPDATE SET grants=EXCLUDED.grants,digest=EXCLUDED.digest
        WHERE cli_login_grant_snapshots.approved_at IS NULL`, g.DeviceHash, user, raw, digest)
	if err != nil {
		return httpx.Internal("CLI authorization unavailable")
	}
	out["collaboration_grants"] = grants
	out["collaboration_digest"] = digest
	return nil
}

func (s *Service) approveCLI(ctx context.Context, tx pgx.Tx, g *cliGrant, user uuid.UUID, supplied string) error {
	_, digest, err := s.presentedSnapshots(ctx, tx, g, user)
	if err != nil {
		return err
	}
	if supplied != digest {
		return cliError("COLLABORATION_CHANGED")
	}
	if supplied == "" {
		return nil
	}
	tag, err := tx.Exec(ctx, `UPDATE cli_login_grant_snapshots SET approved_at=clock_timestamp()
        WHERE device_hash=$1 AND user_id=$2 AND digest=$3 AND approved_at IS NULL`, g.DeviceHash, user, digest)
	if err != nil {
		return httpx.Internal("CLI authorization unavailable")
	}
	if tag.RowsAffected() != 1 {
		return cliError("COLLABORATION_CHANGED")
	}
	return nil
}

func (s *Service) frozenCLI(ctx context.Context, tx pgx.Tx, g *cliGrant) ([]collaborationSnapshot, error) {
	if !s.collaborationScopes(g) {
		return nil, nil
	}
	var raw []byte
	err := tx.QueryRow(ctx, `SELECT grants FROM cli_login_grant_snapshots
        WHERE device_hash=$1 AND user_id=$2 AND approved_at IS NOT NULL`, g.DeviceHash, *g.UserID).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	var grants []collaborationSnapshot
	if err != nil || json.Unmarshal(raw, &grants) != nil || len(grants) > maxCollaborationSnapshots {
		return nil, httpx.Internal("CLI authorization unavailable")
	}
	return grants, nil
}

func (s *Service) validateSharedAgent(ctx context.Context, tx pgx.Tx, userID, agentID uuid.UUID) error {
	if !s.sharingEnabled() {
		return httpx.Unprocessable("此站点未启用共享 Agent")
	}
	var active bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM collaboration_grants g JOIN agents a ON a.id=g.resource_id AND a.creator_id=g.owner_id
 WHERE a.id=$1 AND g.grantee_id=$2 AND g.status='active' AND a.lifecycle_status='active' AND NOT a.browser_execution_profile
 AND NOT EXISTS (SELECT 1 FROM runtime_agent_execution_profiles ep WHERE ep.agent_id=a.id AND ep.execution_profile='browser'))`,
		agentID, userID).Scan(&active); err != nil {
		return httpx.Internal("校验共享 Agent 失败")
	}
	if !active {
		return httpx.Unprocessable("该 Agent 尚未授权给当前用户")
	}
	return nil
}
