package runtime

import (
	"context"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/interaction"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func (s *Service) PendingInteractions(ctx context.Context, tx pgx.Tx, actor uuid.UUID, after *interaction.PendingKey, limit int, at ...time.Time) ([]interaction.PendingRef, *interaction.PendingKey, error) {
	return s.interactions.Pending(ctx, tx, actor, after, limit, nil, at...)
}

func (s *Service) PendingInteraction(ctx context.Context, tx pgx.Tx, actor, id uuid.UUID, at ...time.Time) (interaction.PendingRef, error) {
	rows, _, err := s.interactions.Pending(ctx, tx, actor, nil, 1, []uuid.UUID{id}, at...)
	if err != nil {
		return interaction.PendingRef{}, err
	}
	if len(rows) != 1 {
		return interaction.PendingRef{}, pgx.ErrNoRows
	}
	return rows[0], nil
}

func (s *Service) PendingInteractionsByID(ctx context.Context, tx pgx.Tx, actor uuid.UUID, ids []uuid.UUID, at time.Time) ([]interaction.PendingRef, error) {
	if len(ids) == 0 {
		return []interaction.PendingRef{}, nil
	}
	rows, _, err := s.interactions.Pending(ctx, tx, actor, nil, len(ids), ids, at)
	return rows, err
}

func (s *Service) UnsettledInteractions(ctx context.Context, tx pgx.Tx, actor uuid.UUID, after *interaction.PendingKey, limit int, ids []uuid.UUID, at time.Time) ([]interaction.PendingRef, *interaction.PendingKey, error) {
	return s.interactions.Unsettled(ctx, tx, actor, after, limit, ids, at)
}
