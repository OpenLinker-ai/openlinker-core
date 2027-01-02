package collaboration

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

const hostLockWaits = 5

type hostLockHeld struct{ cause error }

func (e *hostLockHeld) Error() string { return "agent host is being updated" }
func (e *hostLockHeld) Unwrap() error { return e.cause }

func hostLockFailure(err error) error {
	var pg *pgconn.PgError
	if errors.As(err, &pg) && pg.Code == "55P03" {
		return &hostLockHeld{cause: err}
	}
	return err
}

func waitForHost(ctx context.Context, err error, waits int) bool {
	var held *hostLockHeld
	if waits >= hostLockWaits || !errors.As(err, &held) {
		return false
	}
	timer := time.NewTimer(10 * time.Millisecond << waits)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
