package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

var (
	ErrWorkStageChanged  = errors.New("workflow stage definition or admission changed")
	ErrWorkStageExpired  = errors.New("workflow stage confirmation expired")
	ErrWorkStageBusy     = errors.New("workflow stage admission unavailable")
	ErrWorkStageConflict = errors.New("workflow stage identity already used")
)

type WorkStage struct {
	WorkflowID             uuid.UUID
	DefinitionID           uuid.UUID
	Version                int32
	ExpectedCurrentVersion int32
	MaxAttempts            int32
	Policy                 string
}

func (s *Service) CheckWorkStage(ctx context.Context, tx pgx.Tx, actor uuid.UUID, st WorkStage) (string, error) {
	return s.checkWorkStage(ctx, tx, actor, st, false, true)
}

func (s *Service) CheckWorkStageSnapshot(ctx context.Context, tx pgx.Tx, actor uuid.UUID, st WorkStage) (string, error) {
	return s.checkWorkStage(ctx, tx, actor, st, false, false)
}

func (s *Service) checkWorkStage(ctx context.Context, tx pgx.Tx, actor uuid.UUID, st WorkStage, launching, lock bool) (string, error) {
	if s == nil || s.runtime == nil || tx == nil || actor == uuid.Nil || st.WorkflowID == uuid.Nil ||
		st.DefinitionID == uuid.Nil || st.Version < 1 || st.Version != st.ExpectedCurrentVersion || st.MaxAttempts < 1 || st.MaxAttempts > 10 {
		return "", ErrWorkStageChanged
	}
	var current uuid.UUID
	suffix := ""
	if lock || launching {
		suffix = " FOR SHARE"
	}
	err := tx.QueryRow(ctx, `SELECT current_version_id FROM workflows WHERE id=$1 AND user_id=$2 AND status='active'`+suffix, st.WorkflowID, actor).Scan(&current)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && current != st.DefinitionID) {
		return "", ErrWorkStageChanged
	}
	if err != nil {
		return "", err
	}
	def, err := loadWorkflowVersion(ctx, tx, st.WorkflowID, &current)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrWorkStageChanged
	}
	if err != nil {
		return "", err
	}
	if def.number != st.Version || len(def.nodes) == 0 {
		return "", ErrWorkStageChanged
	}
	if _, err = workflowGraphFromDefinition(def.workflow, def.nodes); err != nil {
		return "", ErrWorkStageChanged
	}
	const targets = `(SELECT agent_id FROM workflow_version_nodes WHERE workflow_version_id=$1)`
	if launching {
		for _, lock := range []string{
			"SELECT id FROM agents WHERE id IN " + targets + " ORDER BY id FOR UPDATE",
			"SELECT agent_id FROM agent_capabilities WHERE agent_id IN " + targets + " ORDER BY agent_id FOR SHARE",
			"SELECT agent_id FROM runtime_agent_execution_profiles WHERE agent_id IN " + targets + " ORDER BY agent_id FOR SHARE",
		} {
			if _, err = tx.Exec(ctx, lock, current); err != nil {
				return "", err
			}
		}
	}
	rows, err := tx.Query(ctx, `
        SELECT a.id,a.creator_id,public.work_target_policy(a)
        FROM agents a WHERE a.id IN `+targets+`
        ORDER BY a.id`+suffix, current)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	h := sha256.New()
	enc := json.NewEncoder(h)
	if err = enc.Encode([]any{def.id, def.digest, actor, st.Version, st.MaxAttempts}); err != nil {
		return "", err
	}
	for rows.Next() {
		var id, owner uuid.UUID
		var policy *string
		if err = rows.Scan(&id, &owner, &policy); err != nil {
			return "", err
		}
		if owner != actor || policy == nil {
			return "", ErrWorkStageChanged
		}
		if err = enc.Encode([]any{id, owner, *policy}); err != nil {
			return "", err
		}
	}
	if err = rows.Err(); err != nil {
		return "", err
	}
	if err = s.validateWorkflowStoredAgentsAvailableWith(ctx, db.New(tx), actor, def.nodes, true); err != nil {
		if isWorkflowHTTPError(err) {
			return "", ErrWorkStageChanged
		}
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func (s *Service) QueueWorkStage(ctx context.Context, tx pgx.Tx, actor, runID uuid.UUID, st WorkStage, input map[string]any, confirmBy time.Time) error {
	if runID == uuid.Nil || input == nil || st.Policy == "" {
		return ErrWorkStageChanged
	}
	raw, err := json.Marshal(input)
	if err != nil {
		return ErrWorkStageChanged
	}
	policy, err := s.checkWorkStage(ctx, tx, actor, st, true, true)
	if err != nil {
		return err
	}
	if policy != st.Policy {
		return ErrWorkStageChanged
	}
	if err = runtime.RequireRuntimeClusterOperation(ctx, tx, runtime.RuntimeClusterNewRun); err != nil {
		return ErrWorkStageBusy
	}
	var state string
	if err = tx.QueryRow(ctx, `SELECT state FROM workflow_admission WHERE singleton FOR SHARE`).Scan(&state); err != nil {
		return err
	}
	if state != WorkflowAdmissionOpen {
		return ErrWorkStageBusy
	}
	var valid bool
	if err = tx.QueryRow(ctx, "SELECT clock_timestamp()<$1", confirmBy).Scan(&valid); err != nil {
		return err
	}
	if !valid {
		return ErrWorkStageExpired
	}
	return pgx.BeginFunc(ctx, tx, func(save pgx.Tx) error {
		_, err := db.New(save).CreatePendingExternalExecutionWorkflowRun(ctx, db.CreatePendingExternalExecutionWorkflowRunParams{
			ID: runID, WorkflowID: st.WorkflowID, UserID: actor, Input: raw, MaxAttempts: st.MaxAttempts, WorkflowVersionID: &st.DefinitionID,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrWorkStageConflict
		}
		if err != nil {
			return err
		}
		if err = save.QueryRow(ctx, "SELECT clock_timestamp()<$1", confirmBy).Scan(&valid); err != nil {
			return err
		}
		if !valid {
			return ErrWorkStageExpired
		}
		return nil
	})
}

func (s *Service) StopWorkStage(ctx context.Context, tx pgx.Tx, actor, runID uuid.UUID) error {
	if tx == nil {
		return ErrWorkStageChanged
	}
	_, err := s.requestWorkflowCancellationUsing(ctx, tx, actor, runID, "CALLER_REQUESTED", cancellationRequester{userID: actor, via: cancellationRequestedViaExternal})
	return err
}

func publicWorkflowRun(ctx context.Context, q *db.Queries, runID uuid.UUID) error {
	private, err := q.WorkflowPrivateRun(ctx, runID)
	if err != nil {
		return err
	}
	if private {
		return httpx.NotFound("workflow_run 不存在")
	}
	return nil
}
