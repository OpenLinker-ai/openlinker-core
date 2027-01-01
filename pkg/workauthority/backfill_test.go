package workauthority

import (
	"context"
	"errors"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"testing"
)

type unavailable struct{ err error }

func (u unavailable) Begin(context.Context) (pgx.Tx, error) { return nil, u.err }
func TestBackfillReportsUnavailableDatabase(t *testing.T) {
	e := errors.New("unavailable")
	require.ErrorIs(t, BackfillAccounts(t.Context(), unavailable{e}), e)
}
