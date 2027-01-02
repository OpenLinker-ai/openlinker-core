package collaboration

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
	"github.com/jackc/pgx/v5"
	"github.com/labstack/echo/v4"
	"github.com/rs/zerolog/log"
)

type nextLifecycle struct {
	once         sync.Once
	mu           sync.Mutex
	work         sync.WaitGroup
	ctx          context.Context
	stopping     bool
	drained      chan struct{}
	registration nextRegistration
}

type nextRegistration struct {
	started    time.Time
	deployment string
	epoch      int64
}

func (h *Handler) acceptTraffic(next echo.HandlerFunc) echo.HandlerFunc {
	return func(ec echo.Context) error {
		l := h.life
		if l == nil {
			return next(ec)
		}
		l.mu.Lock()
		if l.stopping || l.ctx != nil && l.ctx.Err() != nil {
			l.mu.Unlock()
			return commandError(ec, fail(503, "unavailable"))
		}
		l.work.Add(1)
		l.mu.Unlock()
		defer l.work.Done()
		return next(ec)
	}
}

func (h *Handler) Start(ctx context.Context) {
	h.start(ctx, false)
}

func (h *Handler) StartManaged(ctx context.Context) {
	h.start(ctx, true)
}

func (h *Handler) start(ctx context.Context, managed bool) {
	if h.pool == nil || h.life == nil || ctx.Err() != nil {
		return
	}
	l := h.life
	l.once.Do(func() {
		l.mu.Lock()
		l.ctx = ctx
		l.mu.Unlock()
		h.launchWorkers(ctx)
		go func() {
			<-ctx.Done()
			l.mu.Lock()
			l.stopping = true
			l.mu.Unlock()
			l.work.Wait()
			close(l.drained)
			if !managed {
				end, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if h.Retire(end) != nil {
					log.Warn().Msg("collaboration instance retirement deferred")
				}
			}
		}()
	})
}

func (h *Handler) Retire(ctx context.Context) error {
	if h.pool == nil || h.life == nil || h.cfg == nil {
		return nil
	}
	l := h.life
	l.mu.Lock()
	started := l.ctx != nil
	l.mu.Unlock()
	if !started {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-l.drained:
	}
	reg := l.registration
	if reg.started.IsZero() {
		return nil
	}
	return pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		if e := workauthority.CheckWrite(ctx, tx); e != nil {
			return e
		}
		c := &command{ctx: ctx, tx: tx, cfg: h.cfg, pool: h.pool}
		if e := c.loadMode(" FOR UPDATE", true); e != nil {
			return e
		}
		if reg.deployment != c.deployment || reg.epoch != c.controlEpoch {
			return errors.New("collaboration instance generation changed")
		}
		tag, e := tx.Exec(ctx, `UPDATE work_next_instances SET retired_at=COALESCE(retired_at,clock_timestamp())
    WHERE instance_id=$1 AND started_at=$2 AND heartbeat_at<=clock_timestamp()
      AND protocol=2 AND features=$3 AND pilot_digest=$4`, h.nextID, reg.started, h.cfg.WorkNextModes(), c.nextPilotDigest())
		if e == nil && tag.RowsAffected() != 1 {
			return errors.New("collaboration instance retirement not confirmed")
		}
		return e
	})
}
