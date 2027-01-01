package runtime

import (
	"context"

	"github.com/google/uuid"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
)

type WorkflowExecutor struct {
	*Service
}

func (w WorkflowExecutor) GetRunUnprojected(ctx context.Context, userID, runID uuid.UUID) (*RunResponse, error) {
	return w.runDetails(ctx, userID, runID, true)
}

func (w WorkflowExecutor) CancelRun(ctx context.Context, userID, runID uuid.UUID) (*RunResponse, error) {
	return w.cancelRuntime(ctx, userID, runID)
}

func workFlowOrdinaryRead(ctx context.Context, q *db.Queries, runID uuid.UUID) error {
	private, err := q.WorkflowPrivateChild(ctx, runID)
	if err != nil {
		return httpx.Internal("查询运行可见性失败")
	}
	if private {
		return httpx.NotFound("调用记录不存在")
	}
	return nil
}
