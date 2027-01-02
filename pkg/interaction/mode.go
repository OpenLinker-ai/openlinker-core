package interaction

import (
	"context"
	"errors"

	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
	"github.com/jackc/pgx/v5"
)

type modeGate struct {
	mode       string
	epoch      int64
	deployment string
}

type modeReader interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func (s *Service) databaseMode(ctx context.Context, q modeReader) (modeGate, error) {
	return s.modeState(ctx, q, true)
}

func (s *Service) modeState(ctx context.Context, q modeReader, lock bool) (modeGate, error) {
	var gate modeGate
	var verified, ready bool
	var clause string
	if lock {
		clause = " FOR SHARE"
	}
	err := q.QueryRow(ctx, `SELECT verified,ready,deployment::text,control_epoch,COALESCE(extensions->>'interactions','disabled')
FROM work_mode WHERE singleton AND mode<>'blocked'`+clause).Scan(&verified, &ready, &gate.deployment, &gate.epoch, &gate.mode)
	if errors.Is(err, pgx.ErrNoRows) {
		return modeGate{}, ErrStale
	}
	if err != nil {
		return modeGate{}, err
	}
	if !verified || !ready || gate.epoch < 1 || s.options.DeploymentID != "" && gate.deployment != s.options.DeploymentID {
		return modeGate{}, ErrStale
	}
	if tx, ok := q.(pgx.Tx); ok && workauthority.CheckWrite(ctx, tx) != nil {
		return modeGate{}, httpx.ServiceUnavailable("interaction service unavailable")
	}
	if gate.mode != "on" && gate.mode != "finishing" {
		gate.mode = "disabled"
	}
	return gate, nil
}

func (s *Service) requireMode(ctx context.Context, q modeReader) (modeGate, error) {
	if !s.Enabled() {
		return modeGate{}, ErrStale
	}
	gate, err := s.databaseMode(ctx, q)
	if err != nil {
		return modeGate{}, err
	}
	if gate.mode == "disabled" {
		return modeGate{}, ErrStale
	}
	if s.mode == "finishing" {
		gate.mode = "finishing"
	}
	return gate, nil
}

func CloseDisabled(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, `UPDATE interaction_requests i
SET status=CASE WHEN i.status='answered' THEN 'ineffective' WHEN i.status='pending' THEN 'aborted' ELSE i.status END,
closed_reason='authority_changed'
FROM work_mode w WHERE w.singleton AND w.verified AND w.ready
AND (i.status IN ('pending','answered') OR (i.status IN ('execution_unknown','delivered','started') AND i.closed_reason IS NULL))
AND (COALESCE(w.extensions->>'interactions','disabled') NOT IN ('on','finishing')
OR (i.body->>'_control_epoch') IS DISTINCT FROM w.control_epoch::text)`)
	return err
}
