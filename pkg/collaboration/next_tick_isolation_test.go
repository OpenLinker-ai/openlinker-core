package collaboration

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
)

func TestNextTickIsolationPG(t *testing.T) {
	for _, relation := range []string{"work_limits", "work_desk_refs"} {
		t.Run(relation, func(t *testing.T) {
			deskTestDatabase(t)
			f := inboxHTTPFixture(t)
			ctx := t.Context()
			cfg := f.p.Config()
			cfg.ConnConfig.RuntimeParams["lock_timeout"] = "150ms"
			pool, err := pgxpool.NewWithConfig(ctx, cfg)
			require.NoError(t, err)
			defer pool.Close()
			h := NewHandler(pool, f.cfg, nil)
			entry, ref := id(), id()
			_, err = f.p.Exec(ctx, `INSERT INTO work_limits(id,scope,subject,at) VALUES($1,'tick.isolated',$2,clock_timestamp()-interval '4 hours')`, entry, f.users["a"])
			require.NoError(t, err)
			_, err = f.p.Exec(ctx, `INSERT INTO work_desk_refs(action_ref,user_id,epoch,source,source_key,purpose,created_at,expires_at)
   VALUES($1,$2,1,'work',$3,'desk',clock_timestamp()-interval '4 hours',clock_timestamp()-interval '3 hours')`, ref, f.users["a"], entry)
			require.NoError(t, err)
			read := func() (bool, bool) {
				var older, newer bool
				require.NoError(t, f.p.QueryRow(ctx, `SELECT EXISTS(SELECT FROM work_limits WHERE id=$1),
    EXISTS(SELECT FROM work_desk_refs WHERE action_ref=$2)`, entry, ref).Scan(&older, &newer))
				return older, newer
			}
			guard, err := f.p.Begin(ctx)
			require.NoError(t, err)
			defer guard.Rollback(context.Background())
			_, err = guard.Exec(ctx, "LOCK TABLE "+pgx.Identifier{"public", relation}.Sanitize()+" IN ACCESS EXCLUSIVE MODE")
			require.NoError(t, err)
			require.ErrorContains(t, h.Tick(ctx), "55P03")
			require.NoError(t, guard.Rollback(ctx))
			older, newer := read()
			t.Logf("lock=%s previous_pending=%t desk_pending=%t", relation, older, newer)
			require.Equal(t, relation == "work_limits", older)
			require.Equal(t, relation == "work_desk_refs", newer)
			require.NoError(t, h.Tick(ctx))
			older, newer = read()
			require.False(t, older || newer)
		})
	}
}

func TestNextTickFailureKeepsFileScans(t *testing.T) {
	f := filesNewFixture(t)
	fid := f.upload([]byte("scan me"))
	saved := tickCallbacks
	t.Cleanup(func() { tickCallbacks = saved })
	broken := errors.New("synthetic hook failure")
	tickCallbacks = []func(*command) error{func(*command) error { return broken }}
	h := NewHandler(f.pool, &config.Config{JWTSecret: id(), WorkItemsMode: "on", WorkExtensions: "files:on"}, nil)
	require.ErrorIs(t, h.Tick(t.Context()), broken)
	require.Equal(t, "ready", str(f.getFile(fid), "status"))
}
