package workauthority

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type recoveryContextKey struct{}

type generation struct {
	deployment string
	epoch      int64
}

type queryer interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

var errUnverified = errors.New("database recovery is not verified")

func current(ctx context.Context, q queryer) (generation, error) {
	read, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var g generation
	err := q.QueryRow(read, `SELECT deployment::text,control_epoch FROM public.work_mode
		WHERE singleton AND verified AND NOT pg_catalog.pg_is_in_recovery()`).Scan(&g.deployment, &g.epoch)
	if err != nil || g.epoch < 1 || g.deployment == "" {
		return generation{}, errUnverified
	}
	if bound, ok := ctx.Value(recoveryContextKey{}).(generation); ok && bound != g {
		return generation{}, errUnverified
	}
	return g, nil
}

func Admit(ctx context.Context, pool *pgxpool.Pool) (context.Context, error) {
	if pool == nil {
		return nil, errUnverified
	}
	g, err := current(ctx, pool)
	if err != nil {
		return nil, err
	}
	return context.WithValue(ctx, recoveryContextKey{}, g), nil
}

func CheckWrite(ctx context.Context, tx pgx.Tx) error {
	var granted bool
	if err := tx.QueryRow(ctx, "SELECT pg_catalog.pg_try_advisory_xact_lock_shared(182086,105)").Scan(&granted); err != nil || !granted {
		return errUnverified
	}
	_, err := current(ctx, tx)
	return err
}

func Isolate(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, "SELECT pg_catalog.pg_advisory_xact_lock(182086,105)")
	return err
}
