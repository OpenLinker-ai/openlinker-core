package runtime_test

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func waitForRuntimeDatabaseDeadline(t *testing.T, pool *pgxpool.Pool, deadline time.Time) {
	t.Helper()
	require.Eventually(t, func() bool {
		var due bool
		err := pool.QueryRow(t.Context(), `SELECT clock_timestamp() >= $1::timestamptz`, deadline).Scan(&due)
		return err == nil && due
	}, 5*time.Second, 10*time.Millisecond)
}
