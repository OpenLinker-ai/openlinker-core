package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/labstack/echo/v4"

	"github.com/OpenLinker-ai/openlinker-core/pkg/agentgrant"
	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
)

type creationEntry string

const (
	protocolA2A creationEntry = "a2a"
	protocolMCP creationEntry = "mcp"
	restSync    creationEntry = "rest_sync"
	restAsync   creationEntry = "rest_async"
	restReplay  creationEntry = "rest_replay"
)

type callerAuthority struct {
	entry     creationEntry
	principal *auth.AuthPrincipal
}

type callerAuthorityKey struct{}

func restCaller(c echo.Context, entry creationEntry) context.Context {
	return context.WithValue(c.Request().Context(), callerAuthorityKey{}, callerAuthority{entry: entry, principal: auth.PrincipalFrom(c)})
}

func requestCaller(ctx context.Context, expected creationEntry) callerAuthority {
	caller, _ := ctx.Value(callerAuthorityKey{}).(callerAuthority)
	if caller.entry != expected {
		return callerAuthority{}
	}
	return caller
}

type runAuthorization struct {
	RunID        uuid.UUID     `json:"run_id"`
	Basis        string        `json:"basis"`
	GrantID      *uuid.UUID    `json:"grant_id,omitempty"`
	GrantVersion int64         `json:"grant_version,omitempty"`
	Entry        creationEntry `json:"entry,omitempty"`
}

func (s *Service) authorizeCreation(ctx context.Context, userID uuid.UUID, agent db.Agent, opts createRunOptions) (runAuthorization, error) {
	var proof runAuthorization
	if agent.LifecycleStatus != "active" {
		return proof, httpx.Forbidden("Agent 未公开或已下架")
	}
	switch {
	case agent.CreatorID == userID:
		proof.Basis = "owner"
	case agent.Visibility == "public" || agent.Visibility == "unlisted":
		proof.Basis = agent.Visibility
	case opts.mcpGrant != nil:
		proof.Basis = "mcp_binding"
	case s.cfg != nil && s.cfg.AgentSharingMode == "on" && opts.delegation == nil:
		switch opts.caller.entry {
		case restSync, restAsync, restReplay, protocolA2A, protocolMCP, workSessionEntry:
			var q db.DBTX = s.pool
			if opts.workSession != nil {
				q = opts.workSession.tx
			}
			ref, err := agentgrant.Resolve(ctx, q, opts.caller.principal, userID, agent.ID, nil)
			if err == nil {
				proof.Basis = "grant"
				proof.GrantID = &ref.ID
				proof.GrantVersion = ref.Version
			} else if !errors.Is(err, pgx.ErrNoRows) {
				return proof, httpx.Internal("校验协作授权失败")
			}
		}
	}
	if proof.Basis == "" {
		return proof, httpx.Forbidden("Agent 未公开或已下架")
	}
	if s.cfg != nil && s.cfg.WorkItemsMode == "on" && s.cfg.WorkSourcesEnabled &&
		(proof.GrantID == nil || s.cfg.WorkP1SourcesEnabled) &&
		(opts.caller.entry == restSync || opts.caller.entry == restAsync) &&
		opts.caller.principal.WebSession() && opts.caller.principal.UserID == userID &&
		opts.delegation == nil && opts.mcpGrant == nil && opts.replayOfRunID == nil {
		proof.Entry = opts.caller.entry
	}
	return proof, nil
}

func (p runAuthorization) lockGrant(ctx context.Context, tx pgx.Tx, userID, agentID uuid.UUID) error {
	if p.GrantID == nil {
		return nil
	}
	var id uuid.UUID
	err := tx.QueryRow(ctx, `SELECT id FROM collaboration_grants
    WHERE id=$1 AND version=$2 AND status='active' AND resource_id=$3 AND grantee_id=$4 FOR SHARE`,
		*p.GrantID, p.GrantVersion, agentID, userID).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return httpx.Forbidden("Agent 未公开或已下架")
	}
	return err
}

func (p runAuthorization) recheck(ctx context.Context, tx pgx.Tx, caller callerAuthority, userID, agentID uuid.UUID) error {
	if p.GrantID == nil {
		return nil
	}
	_, err := agentgrant.Resolve(ctx, tx, caller.principal, userID, agentID, &agentgrant.Reference{ID: *p.GrantID, Version: p.GrantVersion})
	if errors.Is(err, pgx.ErrNoRows) {
		return httpx.Forbidden("Agent 未公开或已下架")
	}
	return err
}

func (p runAuthorization) stage(ctx context.Context, tx pgx.Tx, id uuid.UUID) error {
	p.RunID = id
	body, err := json.Marshal(p)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, "SELECT set_config('openlinker.run_creation',$1,true)", string(body))
	return err
}

var sourceLosses atomic.Uint64

func RunOriginLosses() uint64 { return sourceLosses.Load() }

func countLostOrigin(ctx context.Context, tx pgx.Tx) error {
	var lost bool
	if err := tx.QueryRow(ctx, `SELECT COALESCE(current_setting('openlinker.run_origin_lost',true)='true',false)`).Scan(&lost); err != nil {
		return err
	}
	if lost {
		sourceLosses.Add(1)
	}
	return nil
}

func stageCollaborationClaim(ctx context.Context, tx pgx.Tx, id uuid.UUID) error {
	_, err := tx.Exec(ctx, `SELECT set_config('openlinker.collaboration_attempt',$1,true)`, id.String())
	return err
}

func (s *Service) CancelGrantRuns(ctx context.Context, tx pgx.Tx, requesterID, grantID uuid.UUID) error {
	rows, err := tx.Query(ctx, "SELECT run_id FROM run_authorization_basis WHERE grant_id=$1 ORDER BY run_id", grantID)
	if err != nil {
		return err
	}
	layer, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return err
	}
	q := db.New(tx)
	cancellation := &postgresRuntimeCancellationTransaction{tx: tx, queries: q}
	seen := make(map[uuid.UUID]bool)
	for len(layer) > 0 {
		for _, id := range layer {
			if seen[id] {
				return errors.New("cyclic run delegation")
			}
			seen[id] = true
			locked, err := q.LockRunForGrantRevocation(ctx, id)
			if err != nil {
				return err
			}
			if locked.Status != string(RuntimeRunRunning) {
				continue
			}
			var result RuntimeCancellationResult
			if err = cancelLockedRun(ctx, cancellation, locked, requesterID, "Collaboration grant "+grantID.String()+" revoked", &result); err != nil {
				return err
			}
		}
		rows, err = tx.Query(ctx, `SELECT child_run_id FROM run_delegations WHERE parent_run_id=ANY($1::uuid[]) ORDER BY child_run_id`, layer)
		if err != nil {
			return err
		}
		layer, err = pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
		if err != nil {
			return err
		}
	}
	return nil
}

func WithA2ACaller(ctx context.Context, principal *auth.AuthPrincipal) context.Context {
	return context.WithValue(ctx, callerAuthorityKey{}, callerAuthority{entry: protocolA2A, principal: principal})
}

func WithMCPCaller(ctx context.Context, principal *auth.AuthPrincipal) context.Context {
	return context.WithValue(ctx, callerAuthorityKey{}, callerAuthority{entry: protocolMCP, principal: principal})
}

func MCPCaller(ctx context.Context) *auth.AuthPrincipal {
	return requestCaller(ctx, protocolMCP).principal
}

func runCaller(ctx context.Context, req *RunRequest, source string, sync bool) callerAuthority {
	if req == nil {
		return callerAuthority{}
	}
	switch {
	case req.CreationProtocol == "a2a" && req.CreationMethod == "message.send" && source == "api":
		return requestCaller(ctx, protocolA2A)
	case req.CreationProtocol == "mcp" && (req.CreationMethod == "run_agent" || req.CreationMethod == "start_agent_run") && source == "mcp":
		return requestCaller(ctx, protocolMCP)
	case sync && req.CreationProtocol == "rest" && req.CreationMethod == "runs.create":
		return requestCaller(ctx, restSync)
	default:
		return callerAuthority{}
	}
}

func (s *Service) PrivateA2ATarget(ctx context.Context, userID uuid.UUID, slug string) (uuid.UUID, error) {
	p := requestCaller(ctx, protocolA2A).principal
	if p == nil || p.UserID != userID || p.Source == auth.SourceRuntimeProxy || s == nil || !s.cfg.AgentSharingOn() {
		return uuid.Nil, pgx.ErrNoRows
	}
	var id uuid.UUID
	err := s.pool.QueryRow(ctx, `SELECT a.id FROM agents a
 WHERE a.slug=$1 AND a.visibility='private' AND a.lifecycle_status='active' AND NOT a.browser_execution_profile
 AND EXISTS(SELECT 1 FROM collaboration_grants g WHERE g.resource_id=a.id AND g.grantee_id=$2 AND g.owner_id=a.creator_id AND g.status IN ('active','revoked'))`, slug, userID).Scan(&id)
	return id, err
}

func (s *Service) PrivateA2AAgent(ctx context.Context, userID uuid.UUID, slug, key string) (db.Agent, error) {
	p := requestCaller(ctx, protocolA2A).principal
	id, err := s.PrivateA2ATarget(ctx, userID, slug)
	if err != nil {
		return db.Agent{}, err
	}
	if _, err = agentgrant.ResolveForDirectory(ctx, s.pool, p, userID, id); err != nil {
		hash, hashErr := HashIdempotencyKey(key)
		if !errors.Is(err, pgx.ErrNoRows) || hashErr != nil || !agentgrant.AllowsRetry(ctx, s.pool, p, id, hash[:], "api") {
			return db.Agent{}, err
		}
	}
	a, err := s.queries.GetAgentByID(ctx, id)
	if err != nil {
		return db.Agent{}, err
	}
	if a.Slug != slug || a.LifecycleStatus != "active" {
		return db.Agent{}, pgx.ErrNoRows
	}
	return a, nil
}
