package runtime

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/labstack/echo/v4"
)

type batchPermit struct {
	work, ref, attachment uuid.UUID
	fence                 int64
	child                 batchChild
	principal             RuntimeSessionPrincipal
	capability            RuntimeInvocationCapability
}

type batchCaller struct {
	*RuntimeDelegationService
	owner     uuid.UUID
	principal RuntimeSessionPrincipal
	device    RuntimeDeviceIdentity
	id        AttemptIdentity
}

func (h *RuntimeHTTPController) batchExchange(c echo.Context) error {
	c.Response().Header().Set("Cache-Control", "private, no-store")
	s, ok := h.dependencies.Delegation.(*RuntimeDelegationService)
	if !ok || s == nil || s.runtime == nil || s.runtime.cfg == nil || h.dependencies.Sessions == nil || h.stopping.Load() {
		return writeRuntimeError(c, runtimeUnavailableError())
	}
	authenticated, authErr := h.authenticate(c)
	if authErr != nil {
		return writeRuntimeError(c, authErr)
	}
	if !h.allowRuntimeHTTP(authenticated) {
		return writeRuntimeError(c, runtimeRateLimitedError())
	}
	var message batchMachineRequest
	if c.Request().URL.RawQuery != "" || !batchReadBody(c.Request(), &message) ||
		validateAttemptIdentity(message.Identity) != nil || message.Identity.RunID.String() != c.Param("id") {
		return writeRuntimeError(c, NewRuntimeTransportError(RuntimeErrorBadRequest, "invalid batch request"))
	}
	id := message.Identity
	principal, err := h.resolveSession(c, authenticated, id.RuntimeSessionID)
	if err != nil {
		return writeRuntimeError(c, mapRuntimeHTTPError(err))
	}
	if validatePrincipalAttemptIdentity(principal, id) != nil || !batchCapable(principal.Features, false) ||
		principal.RuntimeContractDigest != RuntimeContractDigest {
		return writeRuntimeError(c, NewRuntimeTransportError(RuntimeErrorConflict, "delegation unavailable"))
	}
	ctx, err := workauthority.Admit(c.Request().Context(), s.pool)
	if err != nil {
		return writeRuntimeError(c, runtimeUnavailableError())
	}
	installed, err := batchInstalled(ctx, s.pool)
	if err != nil || !installed {
		return writeRuntimeError(c, runtimeUnavailableError())
	}
	owner, agent, err := s.preliminaryParent(ctx, id.RunID)
	if err != nil && !IsRuntimeLeaseError(err, RuntimeLeaseErrorStaleLease) {
		return writeRuntimeError(c, mapRuntimeHTTPError(err))
	}
	if err != nil || agent != id.AgentID {
		return writeRuntimeError(c, NewRuntimeTransportError(RuntimeErrorConflict, "delegation unavailable"))
	}
	caller := batchCaller{RuntimeDelegationService: s, owner: owner, principal: principal, device: authenticated.Device, id: id}
	var view *batchView
	switch message.Action {
	case "delegate_batch":
		var body batchSubmission
		if !batchDecode(message.Request, &body) || !body.valid() || strings.TrimSpace(body.Key) == "" || strings.ContainsRune(body.Key, 0) || utf8.RuneCountInString(body.Key) > 128 {
			return writeRuntimeError(c, runtimeTransportValidationError())
		}
		view, err = caller.submit(ctx, body)
	case "get_delegated_batch", "wait_delegated_batch":
		var body batchWait
		var valid bool
		if message.Action == "get_delegated_batch" {
			valid = batchDecode(message.Request, &body.batchCursor)
		} else {
			valid = batchDecode(message.Request, &body)
		}
		if !valid || body.Ref == uuid.Nil || body.After < 0 || body.After > batchMaxCursor {
			return writeRuntimeError(c, NewRuntimeTransportError(RuntimeErrorBadRequest, "invalid batch cursor"))
		}
		if body.Timeout < 0 || body.Timeout > 30000 {
			return writeRuntimeError(c, runtimeTransportValidationError())
		}
		view, err = caller.read(ctx, body)
	default:
		return writeRuntimeError(c, runtimeTransportValidationError())
	}
	if err != nil {
		if batchDenied(err) || errors.Is(err, pgx.ErrNoRows) || IsRuntimeLeaseError(err, RuntimeLeaseErrorStaleLease) || IsRuntimeEventError(err, RuntimeEventErrorLeaseIdentityMismatch) {
			return writeRuntimeError(c, NewRuntimeTransportError(RuntimeErrorConflict, "delegation unavailable"))
		}
		if errors.Is(err, errBatchLimit) {
			return writeRuntimeError(c, runtimeRateLimitedError())
		}
		var transport *RuntimeTransportError
		if errors.As(err, &transport) {
			return writeRuntimeError(c, transport)
		}
		return writeRuntimeError(c, runtimeDatabaseUnavailable(err))
	}
	return c.JSON(http.StatusOK, view)
}

func (c batchCaller) lock(ctx context.Context, tx pgx.Tx, write bool) (batchAuthorization, batchPolicy, RuntimeInvocationCapability, error) {
	var a batchAuthorization
	var policy batchPolicy
	p, id := c.principal, c.id
	cap := RuntimeInvocationCapability{Audience: runtimeDelegationAudience, RunID: id.RunID, AttemptID: id.AttemptID, LeaseID: id.LeaseID,
		FencingToken: id.FencingToken, NodeID: id.NodeID, AgentID: id.AgentID, WorkerID: id.WorkerID, RuntimeSessionID: id.RuntimeSessionID, CredentialID: p.CredentialID}
	if write {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock_shared(hashtextextended('delegation-request:'||$1::text,0))`, id.RunID.String()); err != nil {
			return a, policy, cap, err
		}
		if err := lockDelegationBudget(ctx, tx, c.owner); err != nil {
			return a, policy, cap, err
		}
	}
	locked, err := lockRuntimePrincipal(ctx, db.New(tx), p.EventPrincipal())
	if err != nil {
		return a, policy, cap, err
	}
	if !batchCapable(locked.session.Features, false) || !batchCapable(locked.node.Features, false) || locked.session.SessionEpoch != p.SessionEpoch {
		return a, policy, cap, errBatchDenied
	}
	if write {
		if err = lockDelegationAncestors(ctx, tx, c.owner, id.RunID, uuid.Nil, c.maxDepth, true); err != nil {
			return a, policy, cap, err
		}
	}
	run, err := lockRuntimeDelegatingRun(ctx, tx, id.RunID)
	if err != nil {
		return a, policy, cap, err
	}
	if !locked.validAt(run.databaseNow) || !runtimeDelegatingRunOwnsCapability(run, cap) || run.userID != c.owner {
		return a, policy, cap, errBatchDenied
	}
	if err = rejectFreshSessionChild(ctx, tx, id.RunID); err != nil {
		return a, policy, cap, err
	}
	attempt, err := lockRuntimeDelegatingAttempt(ctx, tx, cap)
	if err != nil {
		return a, policy, cap, err
	}
	policy, err = batchPolicyFor(ctx, tx, c.runtime.cfg.WorkDeploymentID, c.owner)
	if err != nil {
		return a, policy, cap, err
	}
	a, err = lockBatchAuthorization(ctx, tx, "a.parent_run_id=$1 AND a.parent_attempt_id=$2", id.RunID, id.AttemptID)
	if err != nil {
		return a, policy, cap, err
	}
	if err = a.check(ctx, tx, policy, false, &id.RuntimeSessionID); err != nil {
		return a, policy, cap, err
	}
	if err = batchParentLive(ctx, tx, a); err != nil {
		return a, policy, cap, err
	}
	var current bool
	err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM run_attempts t JOIN runtime_session_attachments at
        ON at.runtime_session_id=t.runtime_session_id AND at.id=$2 AND at.detached_at IS NULL
        WHERE t.id=$1 AND at.core_instance_id=$3)`, id.AttemptID, p.AttachmentID, p.CoreInstanceID).Scan(&current)
	if err != nil {
		return a, policy, cap, err
	}
	if !current {
		return a, policy, cap, errBatchDenied
	}
	if write {
		_, canonical, err := decodeRuntimeJSONObject(run.input)
		if err != nil {
			return a, policy, cap, errBatchDenied
		}
		cap.InputSHA256 = sha256.Sum256(canonical)
		cap.IssuedAt = attempt.offeredAt
		cap.ExpiresAt = attempt.attemptDeadlineAt
	}
	return a, policy, cap, nil
}

func (c batchCaller) read(ctx context.Context, body batchWait) (*batchView, error) {
	until := time.Now().Add(time.Duration(body.Timeout) * time.Millisecond)
	if deadline, ok := ctx.Deadline(); ok && deadline.Add(-250*time.Millisecond).Before(until) {
		until = deadline.Add(-250 * time.Millisecond)
	}
	waitID := uuid.New()
	registered := false
	defer func() {
		if registered {
			c.forgetWait(ctx, waitID)
		}
	}()
	for {
		var result *batchView
		err := pgx.BeginFunc(ctx, c.pool, func(tx pgx.Tx) error {
			advance := body.Timeout > 0 && time.Now().Before(until)
			a, p, cap, err := c.lock(ctx, tx, advance)
			if err != nil {
				return err
			}
			var matches bool
			err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM runtime_delegation_batches WHERE batch_ref=$1 AND parent_run_id=$2 AND parent_attempt_id=$3)`,
				body.Ref, c.id.RunID, c.id.AttemptID).Scan(&matches)
			if err != nil {
				return err
			}
			if !matches {
				return errBatchNotFound
			}
			if err = reconcileBatch(ctx, tx, a, &p); err != nil {
				return err
			}
			if advance && time.Now().Before(until) {
				if _, err = c.admit(ctx, tx, a, p, body.Ref, cap, true); err != nil {
					return err
				}
			}
			result, err = batchSnapshot(ctx, tx, a, &p, body.After)
			if err != nil {
				return err
			}
			if result == nil || result.Ref != body.Ref {
				return errBatchNotFound
			}
			if err = batchParentLive(ctx, tx, a); err != nil {
				return err
			}
			if advance && result.Next == body.After && !batchSettled(result.State) && time.Now().Before(until) {
				registered = true
				return c.keepWait(ctx, tx, waitID, body.Ref, time.Until(until))
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		if result.Next != body.After || !time.Now().Before(until) || batchSettled(result.State) {
			return result, nil
		}
		timer := time.NewTimer(min(time.Until(until), 100*time.Millisecond))
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func (c batchCaller) submit(ctx context.Context, body batchSubmission) (*batchView, error) {
	var permits []batchPermit
	var ref uuid.UUID
	err := pgx.BeginFunc(ctx, c.pool, func(tx pgx.Tx) error {
		a, p, cap, err := c.lock(ctx, tx, true)
		if err != nil {
			return err
		}
		plain := body
		plain.Key = ""
		if !hmac.Equal(a.machineHash, c.runtime.batchDigest("submission", plain)) {
			return errBatchDenied
		}
		ref, err = c.reserveGroup(ctx, tx, a, p, body, cap)
		if err != nil {
			return err
		}
		if err = reconcileBatch(ctx, tx, a, &p); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `UPDATE runtime_delegation_slots SET needs_input=false WHERE batch_ref=$1 AND state='reserved' AND needs_input`, ref); err != nil {
			return err
		}
		if _, err = c.admit(ctx, tx, a, p, ref, cap, false); err != nil {
			return err
		}
		permits, err = c.permits(ctx, tx, ref, cap, body)
		return err
	})
	if err != nil {
		return nil, err
	}
	for i := range permits {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := c.startSlot(ctx, &permits[i]); err != nil {
			if settleErr := c.recordUnknown(ctx, permits[i]); settleErr != nil {
				return nil, settleErr
			}
		}
	}
	return c.read(ctx, batchWait{batchCursor: batchCursor{Ref: ref}})
}

func (c batchCaller) startSlot(ctx context.Context, permit *batchPermit) error {
	issuer, ok := c.verifier.(RuntimeInvocationCapabilityIssuer)
	if !ok {
		return errBatchDenied
	}
	var start bool
	err := pgx.BeginFunc(ctx, c.pool, func(tx pgx.Tx) error {
		a, p, cap, err := c.lock(ctx, tx, false)
		if err != nil {
			return err
		}
		if err = a.target(ctx, tx, p, permit.child.Target, true, nil, agentWorking); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE runtime_delegation_slots s SET state='starting'
            FROM runtime_delegation_batches b WHERE s.work_ref=$1 AND s.fence=$2 AND s.state='admitted'
            AND s.permit_until>clock_timestamp() AND s.child_run_id IS NULL AND b.batch_ref=s.batch_ref
            AND b.parent_attempt_id=$3 AND b.sealed_at IS NULL AND b.finish_by>clock_timestamp()`, permit.work, permit.fence, cap.AttemptID)
		if err == nil {
			start = tag.RowsAffected() == 1
		}
		return err
	})
	if err != nil || !start {
		return err
	}
	envelope, token, err := issuer.Issue(permit.capability)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(CallAgentRequest{TargetAgentID: permit.child.Target, Input: permit.child.Input.value(), Reason: "batch"})
	if err != nil {
		return err
	}
	key := batchSlotKey(permit.work)
	request := RuntimeInvocationProofRequest{Method: "POST", Path: runtimeCallAgentPath, IdempotencyKey: key, Context: envelope, Body: raw}
	proof, err := BuildRuntimeInvocationProof(token, request)
	if err != nil {
		return err
	}
	_, err = c.CallAgent(ctx, RuntimeDelegationAuthorization{Device: c.device, InvocationContext: envelope, InvocationToken: token,
		InvocationProof: proof, IdempotencyKey: key, ProofRequest: request, batch: permit})
	return err
}

func (c batchCaller) recordUnknown(ctx context.Context, permit batchPermit) error {
	_, err := c.pool.Exec(ctx, `UPDATE runtime_delegation_slots SET state='unknown'
        WHERE work_ref=$1 AND fence=$2 AND state IN ('admitted','starting') AND child_run_id IS NULL`, permit.work, permit.fence)
	return err
}

func (s *RuntimeDelegationService) checkPermit(ctx context.Context, tx pgx.Tx, auth RuntimeDelegationAuthorization,
	cap RuntimeInvocationCapability, actor uuid.UUID, request CallAgentRequest) error {
	permit := auth.batch
	if permit == nil || auth.IdempotencyKey != batchSlotKey(permit.work) || request.TargetAgentID != permit.child.Target ||
		len(request.Input) != 1 || request.Input["message"] != permit.child.Input.Message {
		return errBatchDenied
	}
	locked, err := lockRuntimePrincipal(ctx, db.New(tx), permit.principal.EventPrincipal())
	if err != nil || !batchCapable(locked.session.Features, false) || !batchCapable(locked.node.Features, false) || locked.attachment.ID != permit.attachment {
		return errBatchDenied
	}
	p, err := batchPolicyFor(ctx, tx, s.runtime.cfg.WorkDeploymentID, actor)
	if err != nil {
		return err
	}
	a, err := lockBatchAuthorization(ctx, tx, "a.parent_run_id=$1 AND a.parent_attempt_id=$2", cap.RunID, cap.AttemptID)
	if err != nil {
		return err
	}
	if err = a.check(ctx, tx, p, false, &cap.RuntimeSessionID); err != nil {
		return err
	}
	if err = a.target(ctx, tx, p, request.TargetAgentID, true, nil, agentWorking); err != nil {
		return err
	}
	if err = batchCheckInput(ctx, tx, request.TargetAgentID, permit.child.Input); err != nil {
		return err
	}
	hash, _ := HashIdempotencyKey(auth.IdempotencyKey)
	var inputHash []byte
	err = tx.QueryRow(ctx, `SELECT approved.input_hash FROM runtime_delegation_batches b
        JOIN runtime_delegation_slots s ON s.batch_ref=b.batch_ref
        JOIN runtime_delegation_approved_slots approved ON approved.preview_ref=b.preview_ref AND approved.ordinal=s.ordinal
        JOIN runtime_delegation_capacity c ON c.work_ref=s.work_ref AND c.kind='slot'
        WHERE b.batch_ref=$1 AND b.parent_run_id=$2 AND b.parent_attempt_id=$3 AND b.sealed_at IS NULL AND b.finish_by>clock_timestamp()
        AND s.work_ref=$4 AND s.fence=$5 AND s.state='starting' AND s.permit_until>clock_timestamp() AND s.child_run_id IS NULL
        AND s.target_agent_id=$6 AND c.key_hash=$7 AND c.active AND c.released_at IS NULL AND c.child_run_id IS NULL
        FOR UPDATE OF b,s,c`, permit.ref, cap.RunID, cap.AttemptID, permit.work, permit.fence, request.TargetAgentID, hash[:]).Scan(&inputHash)
	if errors.Is(err, pgx.ErrNoRows) {
		return errBatchDenied
	}
	if err != nil {
		return err
	}
	if !hmac.Equal(inputHash, s.runtime.batchDigest("slot", permit.child)) {
		return errBatchDenied
	}
	return batchParentLive(ctx, tx, a)
}
