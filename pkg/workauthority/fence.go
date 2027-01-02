package workauthority

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const offRefresh = time.Second

type Fence struct {
	pool *pgxpool.Pool
	off  atomic.Pointer[generation]
}

func NewFence(pool *pgxpool.Pool) *Fence {
	if pool == nil {
		return nil
	}
	return &Fence{pool: pool}
}

func (f *Fence) Admit(ctx context.Context) (context.Context, error) {
	if f == nil {
		return nil, errUnverified
	}
	g := f.off.Load()
	if g == nil {
		return Admit(ctx, f.pool)
	}
	if !g.admits(ctx) {
		return nil, errUnverified
	}
	return g.bind(ctx), nil
}

func (f *Fence) RelaxWhileOff(ctx context.Context) {
	if f == nil {
		return
	}
	f.refresh(ctx)
	go func() {
		defer f.off.Store(nil)
		tick := time.NewTicker(offRefresh)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				f.refresh(ctx)
			}
		}
	}()
}

func (f *Fence) refresh(ctx context.Context) {
	read, cancel := context.WithTimeout(ctx, stateTimeout)
	defer cancel()
	var g generation
	var off bool
	if err := f.pool.QueryRow(read, `SELECT deployment::text,control_epoch,
		mode='off' AND extensions='{}' AND verified AND NOT pg_catalog.pg_is_in_recovery()
		FROM public.work_mode WHERE singleton`).Scan(&g.deployment, &g.epoch, &off); err != nil {
		return
	}
	if !off {
		f.off.Store(nil)
		return
	}
	f.off.Store(&g)
}
