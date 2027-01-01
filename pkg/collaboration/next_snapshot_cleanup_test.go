package collaboration

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNextSnapshotNoWorkNoSourceWaitPG(t *testing.T) {
	deskTestDatabase(t)
	f := newInboxFixture(t)
	c := f.c
	f.exec("UPDATE work_mode SET ready=true,verified=true WHERE singleton")
	c.deployment = id()
	for _, table := range []string{"work_share_invitations", "work_share_previews", "work_share_snapshots", "work_source_rights", "work_source_declarations"} {
		require.Zero(t, f.count("SELECT count(*) FROM "+table+" WHERE deployment=$1", c.deployment))
	}
	f.exec("SET LOCAL statement_timeout='350ms'")
	began := time.Now()
	for range 3 {
		require.NoError(t, nextSnapshotTick(c))
	}
	t.Logf("empty cycles=3 latency=%s", time.Since(began))
	tx, err := c.pool.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	_, err = tx.Exec(t.Context(), "LOCK TABLE work_session_turns IN ACCESS EXCLUSIVE MODE")
	require.NoError(t, err)
	f.exec("SET LOCAL lock_timeout='50ms'")
	require.NoError(t, nextSnapshotTick(c))
}
