package runtime

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/OpenLinker-ai/openlinker-core/pkg/attachment"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
)

func (s *Service) StartPlanRunWithFence(
	ctx context.Context,
	actorID uuid.UUID,
	req *RunRequest,
	before func(context.Context, pgx.Tx) error,
	after func(context.Context, pgx.Tx, uuid.UUID) error,
) (*RunResponse, error) {
	if s == nil || s.pool == nil || actorID == uuid.Nil || before == nil || after == nil || req == nil ||
		req.CreationProtocol != "plan" || req.CreationMethod != "plans.run" || req.IdempotencyKey == "" ||
		len(req.Metadata) != 0 || len(req.CreationOptions) != 0 || req.A2AContext != nil || taskCallbackConfigFromRunRequest(req) != nil {
		return nil, httpx.BadRequest("计划启动参数不完整")
	}
	agentID, err := uuid.Parse(req.AgentID)
	if err != nil || agentID == uuid.Nil {
		return nil, httpx.BadRequest("计划目标无效")
	}
	for k := range req.Input {
		if attachment.IsAttachmentField(k) {
			return nil, httpx.Unprocessable("计划不能复用单次附件")
		}
	}
	return s.startRunWithOptions(ctx, actorID, req, "api", createRunOptions{
		allowOfflineQueuedRuntime: true,
		beforeCreate: func(ctx context.Context, tx pgx.Tx) error {
			var eligible bool
			err := tx.QueryRow(ctx, `
                SELECT true FROM users u JOIN agents a ON a.id=$2
                WHERE u.id=$1 AND u.deleted_at IS NULL AND u.disabled_at IS NULL
                  AND a.lifecycle_status='active' AND NOT a.browser_execution_profile
                  AND (a.creator_id=u.id OR a.visibility IN ('public','unlisted'))
                FOR SHARE OF u,a`, actorID, agentID).Scan(&eligible)
			if errors.Is(err, pgx.ErrNoRows) {
				return httpx.Forbidden("计划目标不可用")
			}
			if err != nil {
				return err
			}
			return before(ctx, tx)
		},
		afterCreate: after,
	})
}
