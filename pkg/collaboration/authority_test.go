package collaboration

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func workTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("COLLABORATION_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("requires isolated migrated PostgreSQL via COLLABORATION_TEST_DATABASE_URL")
	}
	p, err := pgxpool.New(t.Context(), url)
	require.NoError(t, err)
	t.Cleanup(p.Close)
	return p
}

func workTestUser(t *testing.T, tx pgx.Tx) string {
	t.Helper()
	u := uuid.NewString()
	_, err := tx.Exec(t.Context(), "INSERT INTO users(id,email,display_name,password_hash) VALUES ($1,$2,'test','synthetic')", u, u+"@example.invalid")
	require.NoError(t, err)
	return u
}

func TestWorkAccountAuthority(t *testing.T) {
	p := workTestPool(t)
	ctx := t.Context()
	tx, err := p.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	u := workTestUser(t, tx)
	var old string
	for _, tc := range []struct {
		q        string
		want     int64
		eligible bool
	}{
		{"", 1, true},
		{"UPDATE users SET display_name='名字改变' WHERE id=$1", 1, true},
		{"UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", 2, false},
		{"UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", 2, false},
		{"UPDATE users SET disabled_at=NULL WHERE id=$1", 2, true},
		{"UPDATE users SET deleted_at=clock_timestamp() WHERE id=$1", 3, false},
		{"UPDATE users SET deleted_at=NULL WHERE id=$1", 3, true},
		{"DELETE FROM users WHERE id=$1", 4, false},
	} {
		if tc.q != "" {
			_, e := tx.Exec(ctx, tc.q, u)
			require.NoError(t, e)
		}
		var epoch, count int64
		var eligible bool
		var ref string
		var at *time.Time
		err = tx.QueryRow(ctx, "SELECT epoch,eligible,applicant_ref,invalidated_at,(SELECT count(*) FROM work_invalidations WHERE user_id=$1) FROM work_accounts WHERE user_id=$1", u).Scan(&epoch, &eligible, &ref, &at, &count)
		require.NoError(t, err)
		require.Equal(t, tc.want, epoch)
		require.Equal(t, tc.want-1, count)
		require.Equal(t, tc.eligible, eligible)
		require.Equal(t, !eligible, at != nil)
		if old == "" {
			old = ref
		}
		if tc.want == 1 {
			require.Equal(t, old, ref)
		}
	}
	_, err = tx.Exec(ctx, "INSERT INTO users(id,email,display_name,password_hash) VALUES ($1,$2,'recreated','synthetic')", u, u+"@example.invalid")
	require.Error(t, err)
}

func TestWorkDatabaseProtectsIndependentSeats(t *testing.T) {
	p := workTestPool(t)
	ctx := t.Context()
	tx, e := p.Begin(ctx)
	require.NoError(t, e)
	defer tx.Rollback(context.Background())
	owner := workTestUser(t, tx)
	lead := workTestUser(t, tx)
	itemID := uuid.NewString()
	_, e = tx.Exec(ctx, "INSERT INTO work_items (id,item_code,owner_id,brief,brief_ref) VALUES($1,$2,$3,'{}',$2)", itemID, itemID, owner)
	require.NoError(t, e)
	for n, slot := range []string{"O", "L", "R1"} {
		u := owner
		if n > 0 {
			u = lead
		}
		_, e = tx.Exec(ctx, "INSERT INTO work_terms(item_id,slot,user_id,epoch,term_code,person_ref,from_seq) VALUES ($1,$2,$3,1,$4,$5,1)", itemID, slot, u, uuid.NewString(), u)
		if n < 2 {
			require.NoError(t, e)
		} else {
			require.Error(t, e)
		}
	}
}
