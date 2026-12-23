package alertmirror

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const (
	DefaultBatchSize = 500
	MaxBatchSize     = 10000

	batchTimeout       = 30 * time.Second
	maxBatchRetries    = 5
	batchRetryInterval = 100 * time.Millisecond
	maxPasses          = 16
)

var ErrNotConverged = errors.New("alert notification mirror did not converge")

type Querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type Options struct {
	BatchSize int
	Progress  func(Result)
}

type Result struct {
	Inserted int64
	Scanned  int64
	Batches  int
	Passes   int
}

const mirrorMissingAlerts = `
WITH batch AS MATERIALIZED (
    SELECT alert.id, alert.creator_id, alert.agent_id, alert.alert_type, alert.severity,
           alert.availability_status, alert.consecutive_failures, alert.read_at,
           alert.created_at, alert.updated_at
    FROM agent_availability_alerts alert
    WHERE alert.id > $1
      AND NOT EXISTS (
          SELECT 1 FROM notifications mirrored WHERE mirrored.source_alert_id = alert.id
      )
    ORDER BY alert.id
    LIMIT $2
    FOR KEY SHARE OF alert SKIP LOCKED
), inserted AS (
    INSERT INTO notifications (
        user_id, kind, resource_type, resource_id, merge_key, payload,
        occurrence_count, last_occurred_at, read_at, source_alert_id, created_at
    )
    SELECT batch.creator_id,
           'agent_' || batch.alert_type,
           'agent',
           batch.agent_id,
           'alert:' || batch.id::text,
           jsonb_build_object(
               'alert_type', batch.alert_type,
               'severity', batch.severity,
               'availability_status', batch.availability_status,
               'consecutive_failures', batch.consecutive_failures
           ),
           1,
           CASE WHEN batch.read_at IS NULL THEN batch.updated_at ELSE batch.created_at END,
           batch.read_at,
           batch.id,
           batch.created_at
    FROM batch
    ON CONFLICT (source_alert_id) DO NOTHING
    RETURNING source_alert_id
)
SELECT (SELECT count(*) FROM batch)::int AS scanned,
       (SELECT count(*) FROM inserted)::int AS inserted,
       (SELECT batch.id FROM batch ORDER BY batch.id DESC LIMIT 1) AS last_id`

type batchOutcome struct {
	scanned  int
	inserted int
	lastID   uuid.UUID
}

func Backfill(ctx context.Context, queries Querier, options Options) (Result, error) {
	var result Result
	size := options.BatchSize
	if size == 0 {
		size = DefaultBatchSize
	}
	if size < 1 || size > MaxBatchSize {
		return result, fmt.Errorf("alert notification mirror batch size must be between 1 and %d", MaxBatchSize)
	}
	if queries == nil {
		return result, errors.New("alert notification mirror needs a database")
	}
	for result.Passes < maxPasses {
		result.Passes++
		scanned, err := backfillPass(ctx, queries, size, options.Progress, &result)
		if err != nil {
			return result, err
		}
		if scanned == 0 {
			return result, nil
		}
	}
	return result, ErrNotConverged
}

func backfillPass(ctx context.Context, queries Querier, size int, progress func(Result), result *Result) (int64, error) {
	var scanned int64
	cursor := uuid.Nil
	for {
		if err := ctx.Err(); err != nil {
			return scanned, err
		}
		outcome, err := mirrorBatch(ctx, queries, cursor, size)
		if err != nil {
			return scanned, err
		}
		if outcome.scanned == 0 {
			return scanned, nil
		}
		scanned += int64(outcome.scanned)
		result.Batches++
		result.Scanned += int64(outcome.scanned)
		result.Inserted += int64(outcome.inserted)
		if progress != nil {
			progress(*result)
		}
		if outcome.scanned < size {
			return scanned, nil
		}
		cursor = outcome.lastID
	}
}

func mirrorBatch(ctx context.Context, queries Querier, cursor uuid.UUID, size int) (batchOutcome, error) {
	var lastErr error
	for attempt := 0; attempt < maxBatchRetries; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return batchOutcome{}, ctx.Err()
			case <-time.After(batchRetryInterval):
			}
		}
		outcome, err := mirrorBatchOnce(ctx, queries, cursor, size)
		if err == nil {
			return outcome, nil
		}
		if !retryable(err) {
			return batchOutcome{}, err
		}
		lastErr = err
	}
	return batchOutcome{}, fmt.Errorf("alert notification mirror batch kept conflicting: %w", lastErr)
}

func mirrorBatchOnce(ctx context.Context, queries Querier, cursor uuid.UUID, size int) (batchOutcome, error) {
	batchCtx, cancel := context.WithTimeout(ctx, batchTimeout)
	defer cancel()
	var outcome batchOutcome
	var lastID *uuid.UUID
	if err := queries.QueryRow(batchCtx, mirrorMissingAlerts, cursor, size).Scan(&outcome.scanned, &outcome.inserted, &lastID); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return batchOutcome{}, ctxErr
		}
		return batchOutcome{}, err
	}
	if lastID != nil {
		outcome.lastID = *lastID
	}
	return outcome, nil
}

func retryable(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	switch pgErr.Code {
	case "40P01", "40001", "23503":
		return true
	default:
		return false
	}
}
