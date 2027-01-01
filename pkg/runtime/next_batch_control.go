package runtime

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog/log"

	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
)

func (s *Service) runBatchControl(ctx context.Context) {
	ticks := time.NewTicker(time.Second)
	defer ticks.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticks.C:
			cycle, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := s.ReconcileDelegationBatches(cycle)
			cancel()
			if err != nil && ctx.Err() == nil && !batchDenied(err) {
				log.Warn().Msg("runtime delegation reconciliation deferred")
			}
		}
	}
}

func (s *Service) ReconcileDelegationBatches(ctx context.Context) error {
	if s == nil || s.cfg == nil || s.pool == nil || s.cfg.WorkDeploymentID == "" {
		return nil
	}
	installed, err := batchInstalled(ctx, s.pool)
	if err != nil || !installed {
		return err
	}
	ctx, err = workauthority.Admit(ctx, s.pool)
	if err != nil {
		return errBatchDenied
	}
	var refs []uuid.UUID
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := batchMode(ctx, tx, s.cfg.WorkDeploymentID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `WITH due AS (
            SELECT preview_ref FROM runtime_delegation_authorizations WHERE deployment_id=$1
            AND state IN ('authorized','previewed') AND expires_at<=clock_timestamp()
            ORDER BY expires_at,preview_ref LIMIT 128 FOR UPDATE SKIP LOCKED
        ) UPDATE runtime_delegation_authorizations a SET state='expired',closed_at=clock_timestamp(),revision=revision+1
            FROM due WHERE a.preview_ref=due.preview_ref`, s.cfg.WorkDeploymentID)
		if err != nil {
			return err
		}
		if err = releaseSingleDelegations(ctx, tx); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `WITH stale AS (
            SELECT wait_ref FROM runtime_delegation_waiters WHERE expires_at<=clock_timestamp()
            ORDER BY expires_at LIMIT 512 FOR UPDATE SKIP LOCKED
        ) DELETE FROM runtime_delegation_waiters w USING stale WHERE w.wait_ref=stale.wait_ref`)
		if err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT a.authorization_ref FROM runtime_delegation_authorizations a
            LEFT JOIN runtime_delegation_batches b USING(preview_ref)
            LEFT JOIN runtime_delegation_joins j ON j.batch_ref=b.batch_ref AND j.settled_at IS NULL
            WHERE a.deployment_id=$1 AND a.parent_run_id IS NOT NULL
            AND ((b.batch_ref IS NOT NULL AND b.finished_at IS NULL)
                OR (b.batch_ref IS NULL AND a.state='consumed' AND a.finish_by<=clock_timestamp()))
            ORDER BY (j.check_by<=clock_timestamp()) DESC NULLS LAST,b.checked_at NULLS FIRST,a.preview_ref LIMIT 32`, s.cfg.WorkDeploymentID)
		if err != nil {
			return err
		}
		refs, err = pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
		return err
	})
	if err != nil {
		return err
	}
	var result error
	for _, ref := range refs {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err = s.reconcileBatchAuthorization(ctx, ref); err != nil && result == nil {
			result = err
		}
	}
	return result
}

func (s *Service) reconcileBatchAuthorization(ctx context.Context, ref uuid.UUID) error {
	type stop struct{ Run, Actor uuid.UUID }
	var stops []stop
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := batchMode(ctx, tx, s.cfg.WorkDeploymentID); err != nil {
			return err
		}
		var run *uuid.UUID
		err := tx.QueryRow(ctx, `SELECT parent_run_id FROM runtime_delegation_authorizations WHERE authorization_ref=$1
            AND deployment_id=$2`, ref, s.cfg.WorkDeploymentID).Scan(&run)
		if err != nil || run == nil {
			return err
		}
		if _, err = tx.Exec(ctx, `SELECT id FROM runs WHERE id=$1 FOR UPDATE`, *run); err != nil {
			return err
		}
		a, err := lockBatchAuthorization(ctx, tx, "a.authorization_ref=$1", ref)
		if err != nil {
			return err
		}
		var approved *batchPolicy
		if a.state == "consumed" {
			p, e := batchPolicyFor(ctx, tx, a.deployment, a.actor)
			if e == nil && a.attempt != nil {
				e = batchParentLive(ctx, tx, a)
			}
			if e == nil {
				if !a.allows(p) {
					e = errBatchDenied
				} else {
					var agent batchAgent
					agent, e = batchAgentFor(ctx, tx, p.actor, a.parent, uuid.Nil, false, nil, "", agentWorking)
					if e == nil && agent.Operator != a.operator {
						e = errBatchDenied
					}
				}
			}
			if e != nil && !batchDenied(e) {
				return e
			}
			if e != nil {
				_, err = tx.Exec(ctx, `UPDATE runtime_delegation_authorizations SET state='revoked',closed_at=clock_timestamp(),revision=revision+1
                    WHERE preview_ref=$1 AND state='consumed'`, a.preview)
				if err != nil {
					return err
				}
				a.state = "revoked"
			} else {
				approved = &p
				if !p.now.Before(a.finish) {
					_, err = tx.Exec(ctx, `UPDATE runtime_delegation_authorizations a SET state='closed',closed_at=clock_timestamp(),revision=revision+1
                        WHERE preview_ref=$1 AND state='consumed' AND NOT EXISTS(
                            SELECT FROM runtime_delegation_batches b WHERE b.preview_ref=a.preview_ref)`, a.preview)
					if err != nil {
						return err
					}
				}
			}
		}
		if err = reconcileBatch(ctx, tx, a, approved); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT s.child_run_id,a.actor_id FROM runtime_delegation_slots s
            JOIN runtime_delegation_authorizations a USING(preview_ref)
            JOIN runtime_delegation_capacity c ON c.work_ref=s.work_ref AND c.child_run_id=s.child_run_id AND c.active
            JOIN run_delegations d ON d.child_run_id=s.child_run_id AND d.parent_run_id=a.parent_run_id AND d.caller_agent_id=a.parent_agent_id
            JOIN runs r ON r.id=d.child_run_id AND r.user_id=a.actor_id AND r.agent_id=s.target_agent_id
            WHERE a.preview_ref=$1 AND s.state='stop_requested' AND r.status='running'
            AND r.cancel_request_id IS NULL ORDER BY s.ordinal`, a.preview)
		if err != nil {
			return err
		}
		stops, err = pgx.CollectRows(rows, pgx.RowToStructByPos[stop])
		return err
	})
	if err != nil {
		return err
	}
	coordinator := NewRuntimeCancellationCoordinator(s.pool)
	for _, child := range stops {
		_, err = coordinator.cancelOwnedRun(ctx, child.Actor, child.Run, "delegation closed", func(ctx context.Context, tx pgx.Tx) error {
			if err := batchMode(ctx, tx, s.cfg.WorkDeploymentID); err != nil {
				return err
			}
			var allowed bool
			err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM runtime_delegation_slots s
                JOIN runtime_delegation_authorizations a USING(preview_ref)
                JOIN run_delegations d ON d.child_run_id=s.child_run_id AND d.parent_run_id=a.parent_run_id AND d.caller_agent_id=a.parent_agent_id
                WHERE a.authorization_ref=$1 AND s.child_run_id=$2 AND s.state='stop_requested' AND a.actor_id=$3)`,
				ref, child.Run, child.Actor).Scan(&allowed)
			if err == nil && !allowed {
				return ErrRuntimeCancellationRunEnded
			}
			return err
		})
		if err != nil && !errors.Is(err, ErrRuntimeCancellationRunEnded) {
			return err
		}
	}
	return nil
}

func (s *Service) stopBatchOnCancel(ctx context.Context, runID uuid.UUID) error {
	if s.cfg == nil || s.cfg.WorkDeploymentID == "" || s.pool == nil {
		return nil
	}
	installed, err := batchInstalled(ctx, s.pool)
	if err != nil || !installed {
		return err
	}
	var ref uuid.UUID
	err = s.pool.QueryRow(ctx, `SELECT authorization_ref FROM runtime_delegation_authorizations
        WHERE parent_run_id=$1 AND deployment_id=$2`, runID, s.cfg.WorkDeploymentID).Scan(&ref)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return s.reconcileBatchAuthorization(ctx, ref)
}
