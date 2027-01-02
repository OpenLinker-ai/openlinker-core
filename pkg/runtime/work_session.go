package runtime

import (
	"context"
	"errors"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
)

const workSessionEntry creationEntry = "work_session"

type WorkSessionLaunch struct {
	SessionID, AgentID, OwnerID uuid.UUID
	Root, Text, Key             string
	OwnerEpoch                  int64
	FileURLs                    []any
	Bind                        func(context.Context, pgx.Tx, uuid.UUID) error
}

type workSessionCreation struct {
	tx          pgx.Tx
	attachments []string
	event       *db.RunEvent
}

func (s *Service) runCreationTransaction(ctx context.Context, opts createRunOptions, fn func(pgx.Tx) error) error {
	if opts.workSession != nil {
		return fn(opts.workSession.tx)
	}
	return pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{
		IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadWrite,
	}, fn)
}

func workSessionRootError(err error) bool {
	var pe *pgconn.PgError
	return errors.As(err, &pe) && pe.ConstraintName == "work_session_root_guard"
}

func (s *Service) workSessionReplayAllowed(ctx context.Context, run uuid.UUID) bool {
	var blocked bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS(
		SELECT FROM a2a_context_mappings m JOIN work_session_roots x
		ON x.owner_id=m.user_id AND x.root_context_id=m.root_context_id
		WHERE m.run_id=$1 AND x.session_id IS NOT NULL)`, run).Scan(&blocked)
	return err == nil && !blocked
}

func (s *Service) CheckWorkSessionTarget(ctx context.Context, tx pgx.Tx, p *auth.AuthPrincipal, agentID uuid.UUID) error {
	if !p.WebSession() || tx == nil || agentID == uuid.Nil || s == nil || s.queries == nil {
		return httpx.Forbidden("会话不可用")
	}
	target, err := s.queries.WithTx(tx).GetAgentRunTargetByID(ctx, agentID)
	if err != nil {
		return err
	}
	_, err = s.authorizeCreation(ctx, p.UserID, target.Agent, createRunOptions{
		caller:      callerAuthority{entry: workSessionEntry, principal: p},
		workSession: &workSessionCreation{tx: tx},
	})
	if err != nil {
		return err
	}
	var allowed bool
	err = tx.QueryRow(ctx, `SELECT NOT a.browser_execution_profile AND NOT EXISTS(
		SELECT FROM runtime_agent_execution_profiles ep WHERE ep.agent_id=a.id AND ep.execution_profile='browser')
		FROM agents a WHERE a.id=$1`, agentID).Scan(&allowed)
	if err != nil {
		return err
	}
	if !allowed {
		return httpx.Forbidden("此执行环境不支持会话")
	}
	return nil
}

func (s *Service) CreateWorkSessionRun(ctx context.Context, tx pgx.Tx, p *auth.AuthPrincipal, req WorkSessionLaunch) (uuid.UUID, func(), error) {
	if !p.WebSession() || p.UserID != req.OwnerID || tx == nil || req.OwnerEpoch < 1 || req.SessionID == uuid.Nil ||
		req.AgentID == uuid.Nil || req.Root == "" || trimA2AContextField(req.Root) != req.Root || req.Bind == nil ||
		req.Key == "" || strings.TrimSpace(req.Text) == "" || !utf8.ValidString(req.Text) || utf8.RuneCountInString(req.Text) > 4000 {
		return uuid.Nil, nil, httpx.Forbidden("会话不可用")
	}
	if err := s.CheckWorkSessionTarget(ctx, tx, p, req.AgentID); err != nil {
		return uuid.Nil, nil, err
	}
	input := map[string]any{"message": req.Text}
	if len(req.FileURLs) > 0 {
		if !s.WorkSessionUploads(req.OwnerID, req.FileURLs) {
			return uuid.Nil, nil, httpx.Unprocessable("附件不可用")
		}
		input["file_urls"] = req.FileURLs
	}
	run := &RunRequest{
		AgentID: req.AgentID.String(), Input: input, IdempotencyKey: req.Key,
		CreationProtocol: "session", CreationMethod: "session.send",
		A2AContext: &RunA2AContextRequest{ProtocolContextID: req.Root, RootContextID: req.Root, Source: "a2a_protocol", TargetAgentID: req.AgentID.String()},
	}
	creation := &workSessionCreation{tx: tx}
	opts := createRunOptions{
		workSession: creation, caller: callerAuthority{entry: workSessionEntry, principal: p},
		allowOfflineQueuedRuntime: true, afterCreate: req.Bind,
		beforeCreate: func(ctx context.Context, tx pgx.Tx) error {
			var active bool
			err := tx.QueryRow(ctx, `SELECT true FROM work_sessions s
				JOIN work_accounts u ON u.user_id=s.owner_id AND u.epoch=s.owner_epoch AND u.eligible
				JOIN work_mode w ON w.singleton AND w.ready AND w.verified AND w.mode='on' AND w.extensions->>'sessions'='on'
				JOIN agents a ON a.id=s.agent_id AND a.lifecycle_status='active' AND NOT a.browser_execution_profile
				WHERE s.id=$1 AND s.owner_id=$2 AND s.owner_epoch=$3 AND s.agent_id=$4 AND s.root_context_id=$5 AND s.state='active'
				AND NOT EXISTS (SELECT FROM runtime_agent_execution_profiles ep WHERE ep.agent_id=a.id AND ep.execution_profile='browser')
				AND NOT work_session_private_root(s.owner_id,s.root_context_id)
				AND NOT EXISTS (SELECT FROM work_session_roots x WHERE x.owner_id=s.owner_id AND x.root_context_id=s.root_context_id AND x.session_id<>s.id)
				FOR SHARE OF a,u,w,s`, req.SessionID, req.OwnerID, req.OwnerEpoch, req.AgentID, req.Root).Scan(&active)
			if errors.Is(err, pgx.ErrNoRows) {
				return httpx.Forbidden("会话不可用")
			}
			return err
		},
	}
	creator := *s
	creator.queries = s.queries.WithTx(tx)
	creator.requirements = creator.queries
	invocation, _, err := creator.createRunningRun(ctx, req.OwnerID, run, "web", opts)
	if err != nil {
		return uuid.Nil, nil, err
	}
	if invocation == nil {
		return uuid.Nil, nil, httpx.Conflict("会话消息已存在")
	}
	after := sync.OnceFunc(func() {
		if creation.event != nil {
			s.triggerTaskCallbackEvent(creation.event)
		}
		s.bindRunAttachments(invocation.runID, creation.attachments)
		if !s.isQueuedRuntime(invocation) {
			s.executeRunAsync(invocation)
		}
	})
	return invocation.runID, after, nil
}
