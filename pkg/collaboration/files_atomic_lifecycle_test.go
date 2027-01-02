package collaboration

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFilesAtomicInvalidationPrioritizesReviewerOverStorage(t *testing.T) {
	for _, first := range []string{"file", "reviewer"} {
		t.Run(first, func(t *testing.T) {
			f := filesNewFixture(t)
			fid := f.upload([]byte("one atomic transaction"))
			require.NoError(t, RunFileScans(t.Context(), f.pool))
			sent := f.submit(fid)
			tx, err := f.pool.Begin(t.Context())
			require.NoError(t, err)
			defer tx.Rollback(context.Background())
			loseFile := func() {
				_, err := tx.Exec(t.Context(), "UPDATE work_files SET availability='missing' WHERE id=$1", fid)
				require.NoError(t, err)
			}
			loseSeat := func() {
				_, err := tx.Exec(t.Context(), "UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", f.reviewer)
				require.NoError(t, err)
			}
			if first == "file" {
				loseFile()
				loseSeat()
			} else {
				loseSeat()
				loseFile()
			}
			require.NoError(t, tx.Commit(t.Context()))
			for range 2 {
				c := f.command(f.owner)
				c.normalizing = true
				i, err := c.item(f.itemID)
				require.NoError(t, err)
				require.Nil(t, i.seat("R1"))
				require.Equal(t, "working", i.State)
				require.NoError(t, c.finishChanges())
				require.NoError(t, c.tx.Commit(c.ctx))
			}
			require.Equal(t, 1, f.count(`SELECT count(*) FROM work_reviews q JOIN work_files f ON f.id=$1
            JOIN work_invalidations v ON v.user_id=$2 AND v.fact_order=f.fact_order
            WHERE q.delivery_id=$3 AND q.void_reason='reviewer_ended' AND q.closed_at=greatest(v.effective_at,f.unavailable_at)`, fid, f.reviewer, sent))
			require.Zero(t, f.count("SELECT count(*) FROM work_decisions WHERE item_id=$1", f.itemID))
			require.Equal(t, 1, f.count("SELECT count(*) FROM work_files WHERE id=$1 AND availability='missing' AND released_at IS NOT NULL", fid))
		})
	}
}
