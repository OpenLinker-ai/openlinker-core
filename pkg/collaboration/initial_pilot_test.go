package collaboration

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
)

func TestWorkPilotAfterIndependentInteractions(t *testing.T) {
	for _, path := range []string{"startup", "change", "admin", "existing", "reopen"} {
		t.Run(path, func(t *testing.T) {
			pool := workTestPool(t)
			ctx := t.Context()
			tx, err := pool.Begin(ctx)
			require.NoError(t, err)
			defer tx.Rollback(context.Background())
			seed, err := tx.Exec(ctx, `WITH initial AS (DELETE FROM work_mode WHERE singleton RETURNING deployment)
				INSERT INTO work_mode(singleton,deployment,ready) SELECT true,deployment,true FROM initial`)
			require.NoError(t, err)
			require.EqualValues(t, 1, seed.RowsAffected())
			member, other := workTestUser(t, tx), workTestUser(t, tx)
			cfg := &config.Config{WorkItemsMode: "off", WorkExtensions: "interactions:on", WorkBindingSecret: uuid.NewString()}
			require.NoError(t, configureModeTx(ctx, pool, tx, cfg, true))
			var configured bool
			require.NoError(t, tx.QueryRow(ctx, `SELECT mode='off' AND mode_epoch>1 AND extensions->>'interactions'='on' FROM work_mode WHERE singleton`).Scan(&configured))
			require.True(t, configured)
			cfg.WorkItemsMode = "on"
			cfg.WorkPilotUsers = member
			if path == "existing" {
				_, err = tx.Exec(ctx, `UPDATE work_mode SET pilot_users=ARRAY[$1::uuid] WHERE singleton`, other)
				require.NoError(t, err)
				_, err = tx.Exec(ctx, `UPDATE work_accounts SET pilot=false,eligible=false WHERE user_id=$1`, member)
				require.NoError(t, err)
				member, other = other, member
			}
			if path == "reopen" {
				_, err = tx.Exec(ctx, `UPDATE work_mode SET mode='on'; UPDATE work_mode SET mode='drain'; UPDATE work_mode SET mode='off'`)
				require.NoError(t, err)
			}
			if path == "admin" {
				c, err := governanceCommand(ctx, tx, pool, cfg)
				require.NoError(t, err)
				session := governanceSession{command: c}
				_, err = session.changeMode(M{"mode": "on"})
				require.NoError(t, err)
			} else {
				require.NoError(t, configureModeTx(ctx, pool, tx, cfg, path == "startup" || path == "reopen"))
			}
			later := workTestUser(t, tx)
			for _, user := range []string{member, other, later} {
				var eligible, pilot bool
				require.NoError(t, tx.QueryRow(ctx, `SELECT eligible,pilot FROM work_accounts WHERE user_id=$1`, user).Scan(&eligible, &pilot))
				want := user == member || path == "reopen"
				require.Equal(t, want, pilot)
				require.Equal(t, want, eligible)
			}
			var mode string
			require.NoError(t, tx.QueryRow(ctx, "SELECT mode FROM work_mode WHERE singleton").Scan(&mode))
			if path == "reopen" || path == "startup" {
				require.Equal(t, "off", mode)
			} else {
				require.Equal(t, "on", mode)
			}
		})
	}
}
