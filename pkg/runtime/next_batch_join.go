package runtime

import (
	"context"
	"crypto/hmac"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func isJoinPending(err error) bool {
	var transport *RuntimeTransportError
	return errors.As(err, &transport) && transport.Body.Code == RuntimeErrorJoinPending
}

func batchFail(request *RuntimeResultRequest, code string) {
	request.Status = "failed"
	request.Output = nil
	request.Error = &RuntimeResultFailure{ErrorCode: code, Message: code}
}

func finalizeBatchResult(ctx context.Context, tx pgx.Tx, run runtimeResultRun, attempt db.RunAttempt, request *RuntimeResultRequest, fingerprint []byte) error {
	err := applyBatchResult(ctx, tx, run, attempt, request, fingerprint)
	if runtimeTransientClaimError(err) {
		return runtimeDatabaseUnavailable(err)
	}
	if batchDenied(err) {
		return newRuntimeResultError(RuntimeResultErrorStaleLease, err)
	}
	return err
}

func applyBatchResult(ctx context.Context, tx pgx.Tx, run runtimeResultRun, attempt db.RunAttempt, request *RuntimeResultRequest, fingerprint []byte) error {
	role, err := batchRole(ctx, tx, run.id)
	if err != nil || role == "" {
		return err
	}
	if role == "child" {
		var target uuid.UUID
		err = tx.QueryRow(ctx, `SELECT s.target_agent_id FROM runtime_delegation_slots s JOIN run_delegations d ON d.child_run_id=s.child_run_id
            JOIN runtime_delegation_batches b ON b.batch_ref=s.batch_ref AND b.parent_run_id=d.parent_run_id
            JOIN runs parent ON parent.id=b.parent_run_id AND parent.active_attempt_id=b.parent_attempt_id
            WHERE s.child_run_id=$1 AND s.child_attempt_id=$2 AND s.state='running' AND b.sealed_at IS NULL
              AND b.finish_by>clock_timestamp() FOR UPDATE OF parent`, run.id, attempt.ID).Scan(&target)
		if errors.Is(err, pgx.ErrNoRows) || err == nil && target != run.agentID {
			return errBatchDenied
		}
		if err != nil {
			return err
		}
		a, err := lockBatchAuthorization(ctx, tx, "a.preview_ref=(SELECT preview_ref FROM runtime_delegation_slots WHERE child_run_id=$1)", run.id)
		if err != nil {
			return err
		}
		p, err := batchPolicyFor(ctx, tx, a.deployment, a.actor)
		if err != nil {
			return err
		}
		if err = a.checkHeld(ctx, tx, p, false, nil, agentSettling); err != nil {
			return err
		}
		if err = a.target(ctx, tx, p, run.agentID, false, nil, agentSettling); err != nil {
			return err
		}
		if err = batchParentLive(ctx, tx, a); err != nil {
			return err
		}
		if request.Status == "success" {
			summary, ok := request.Output["summary"].(string)
			if !ok || strings.TrimSpace(summary) == "" || utf8.RuneCountInString(summary) > 16000 || strings.ContainsRune(summary, 0) {
				batchFail(request, "child_invalid_result")
			} else {
				agent, err := db.New(tx).GetAgentByID(ctx, run.agentID)
				if err != nil {
					return err
				}
				projection := delegatedRunProjection(&a.operator, &agent.CreatorID, agent.EndpointAuthHeader)
				summary, _ = projection.WithOwnOutput(request.Output).Text(summary)
				if utf8.RuneCountInString(summary) > 16000 {
					batchFail(request, "child_invalid_result")
				} else {
					request.Output = map[string]any{"summary": summary}
				}
			}
		} else if request.Error != nil {
			code := "child_failed"
			if request.Error.ErrorCode == "STOP_UNCONFIRMED" || !runtimeResultCodeIsDefinite(request.Error.ErrorCode) {
				code = "STOP_UNCONFIRMED"
			}
			batchFail(request, code)
		}
		return nil
	}
	if role != "parent" {
		return errBatchDenied
	}
	a, err := lockBatchAuthorization(ctx, tx, "parent_run_id=$1 AND parent_attempt_id=$2", run.id, attempt.ID)
	if err != nil {
		return err
	}
	var ref uuid.UUID
	var finish time.Time
	err = tx.QueryRow(ctx, `SELECT batch_ref,finish_by FROM runtime_delegation_batches
        WHERE parent_run_id=$1 AND parent_attempt_id=$2 FOR UPDATE`, run.id, attempt.ID).Scan(&ref, &finish)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if err = batchParentLive(ctx, tx, a); err != nil {
		return err
	}
	p, err := batchPolicyFor(ctx, tx, a.deployment, a.actor)
	if err != nil {
		return err
	}
	if err = a.checkHeld(ctx, tx, p, false, nil, agentSettling); err != nil && !errors.Is(err, errBatchExpired) {
		return err
	}
	var resultID uuid.UUID
	var existing []byte
	var checkBy time.Time
	err = tx.QueryRow(ctx, `SELECT result_id,fingerprint,check_by FROM runtime_delegation_joins WHERE batch_ref=$1 FOR UPDATE`, ref).Scan(&resultID, &existing, &checkBy)
	pending := err == nil
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if pending && (resultID != request.ResultID || !hmac.Equal(existing, fingerprint)) {
		return newRuntimeResultError(RuntimeResultErrorResultIDConflict, nil)
	}
	if request.Status != "success" {
		return sealBatch(ctx, tx, ref, "parent_failed")
	}
	if err = reconcileBatch(ctx, tx, a, &p); err != nil {
		return err
	}
	var revision int64
	var state, reason string
	var now time.Time
	err = tx.QueryRow(ctx, `SELECT revision,state,coalesce(seal_reason,''),clock_timestamp()
        FROM runtime_delegation_batches WHERE batch_ref=$1`, ref).Scan(&revision, &state, &reason, &now)
	if err != nil {
		return err
	}
	if !pending {
		checkBy = now.Add(60 * time.Second)
		for _, deadline := range []time.Time{run.runDeadlineAt, attempt.AttemptDeadlineAt, a.finish, finish} {
			if deadline.Before(checkBy) {
				checkBy = deadline
			}
		}
	}
	switch {
	case reason == "join_timeout" || reason == "finish_timeout":
		batchFail(request, "join_timeout")
	case batchSettled(state):
		if state != "succeeded" {
			batchFail(request, "child_not_successful")
		} else if err = a.checkHeld(ctx, tx, p, false, nil, agentSettling); err != nil {
			if !batchDenied(err) {
				return err
			}
			batchFail(request, "child_not_successful")
		} else {
			v, e := batchSnapshot(ctx, tx, a, &p, batchMaxCursor)
			if e != nil {
				return e
			}
			if v == nil || v.State != "succeeded" {
				batchFail(request, "child_not_successful")
			}
		}
	case !now.Before(checkBy):
		if err = sealBatch(ctx, tx, ref, "join_timeout"); err != nil {
			return err
		}
		batchFail(request, "join_timeout")
	default:
		if !pending {
			tag, e := tx.Exec(ctx, `INSERT INTO runtime_delegation_joins(batch_ref,parent_run_id,parent_attempt_id,result_id,
                fingerprint,group_revision,first_seen,check_by) VALUES($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT DO NOTHING`,
				ref, run.id, attempt.ID, request.ResultID, fingerprint, revision, now, checkBy)
			if e != nil {
				return e
			}
			if tag.RowsAffected() != 1 {
				return newRuntimeResultError(RuntimeResultErrorResultIDConflict, nil)
			}
		}
		deadline := checkBy.UTC()
		reply := NewRuntimeTransportError(RuntimeErrorJoinPending, "join_pending")
		reply.Body.Retryable = true
		reply.Body.ResultID = request.ResultID.String()
		reply.Body.RetryAfterMS = max(int64(1), min(int64(1000), checkBy.Sub(now).Milliseconds()))
		reply.Body.CheckBy = &deadline
		return reply
	}
	if pending {
		_, err = tx.Exec(ctx, `UPDATE runtime_delegation_joins SET settled_at=clock_timestamp() WHERE batch_ref=$1 AND settled_at IS NULL`, ref)
	}
	return err
}
