package runtime_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"
)

func (f *nextSessionWeb) holdHost(node bool, hold time.Duration) *atomic.Int32 {
	f.t.Helper()
	var held atomic.Int32
	var releases sync.WaitGroup
	f.t.Cleanup(releases.Wait)
	p := f.workerFixture.principal
	query, id := "SELECT 1 FROM runtime_sessions WHERE runtime_session_id=$1 FOR UPDATE", p.RuntimeSessionID
	if node {
		query, id = "SELECT 1 FROM runtime_nodes WHERE node_id=$1 FOR UPDATE", p.NodeID
	}
	f.echo.Use(func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			if c.Request().Method != http.MethodPost {
				return next(c)
			}
			tx, err := f.pool.Begin(context.Background())
			if err != nil {
				return err
			}
			var one int
			if err = tx.QueryRow(context.Background(), query, id).Scan(&one); err != nil {
				_ = tx.Rollback(context.Background())
				return err
			}
			held.Add(1)
			releases.Go(func() {
				time.Sleep(hold)
				_ = tx.Rollback(context.Background())
			})
			return next(c)
		}
	})
	return &held
}

func TestWorkSessionNextHostHeartbeatWaitHTTP(t *testing.T) {
	for name, node := range map[string]bool{"session": false, "node": true} {
		t.Run(name, func(t *testing.T) {
			f := nextSessionTest(t, "fresh_session.v1", "readonly_input.v1")
			held := f.holdHost(node, 40*time.Millisecond)
			f.fresh()
			f.add(f.observer, "observer")
			f.seal()
			turn := f.sendFresh(nextText("during heartbeats"))
			require.GreaterOrEqual(t, held.Load(), int32(10))
			require.Equal(t, 1, f.count("SELECT count(*) FROM work_sessions WHERE owner_id=$1", f.owner))
			require.Equal(t, 1, f.count("SELECT count(*) FROM work_session_members WHERE session_id=$1", f.session))
			require.Equal(t, 1, f.count("SELECT count(*) FROM work_session_turns WHERE session_id=$1", f.session))
			require.Equal(t, 1, f.count("SELECT count(*) FROM runs r JOIN work_session_turns t ON t.run_id=r.id WHERE t.id=$1", turn))
		})
	}
}

func TestWorkSessionNextHostWaitIsBoundedHTTP(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		name := map[bool]string{false: "held", true: "canceled"}[canceled]
		t.Run(name, func(t *testing.T) {
			f := nextSessionTest(t, "fresh_session.v1", "readonly_input.v1")
			f.fresh()
			scope := f.scope()
			issue := f.command(f.owner, "invite", f.path()+"/invitations", f.target(), scope["revision"].(string), sessionJSON{"role": "observer", "share_history": true})
			if canceled {
				f.echo.Use(func(next echo.HandlerFunc) echo.HandlerFunc {
					return func(c echo.Context) error {
						ctx, cancel := context.WithTimeout(c.Request().Context(), 50*time.Millisecond)
						defer cancel()
						c.SetRequest(c.Request().WithContext(ctx))
						return next(c)
					}
				})
			}
			var elapsed time.Duration
			rec := f.duringHostLock(false, func() *httptest.ResponseRecorder {
				started := time.Now()
				defer func() { elapsed = time.Since(started) }()
				return issue()
			})
			require.Equal(t, http.StatusServiceUnavailable, rec.Code)
			require.Equal(t, "temporary_failure", decodePresenceObject(t, rec.Body.Bytes())["error"].(sessionJSON)["details"].(sessionJSON)["reason"])
			require.Less(t, elapsed, 2*time.Second)
			require.Zero(t, f.count("SELECT count(*) FROM work_session_members WHERE session_id=$1", f.session))
			if canceled {
				require.Less(t, elapsed, 250*time.Millisecond)
				return
			}
			require.GreaterOrEqual(t, elapsed, 300*time.Millisecond)
			require.Equal(t, http.StatusCreated, issue().Code)
			require.Equal(t, 1, f.count("SELECT count(*) FROM work_session_members WHERE session_id=$1", f.session))
		})
	}
}
