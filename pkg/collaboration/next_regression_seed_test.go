package collaboration

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func SeedCheckPolicyLab(t *testing.T, h *Handler, itemID, owner, lead string, selection M, connection string) string {
	t.Helper()
	require.True(t, strings.HasSuffix(h.pool.Config().ConnConfig.Database, "_checks_test"))
	ctx := t.Context()
	tx, e := h.pool.Begin(ctx)
	require.NoError(t, e)
	defer tx.Rollback(context.Background())
	c, e := checkBackground(h, ctx, tx, h.nextID)
	require.NoError(t, e)
	require.NoError(t, checkAssume(c, owner, 1))
	require.True(t, c.nextState.synthetic)
	require.Equal(t, "on", c.nextMode("regression"))
	require.Equal(t, "disabled", c.nextMode("required_checks"))
	installed, e := requiredInstalled(c)
	require.NoError(t, e)
	require.False(t, installed)
	i, e := c.item(itemID)
	require.NoError(t, e)
	require.NotNil(t, c.mine(i, "O"))
	require.True(t, i.inProgress())
	policy, e := nextCheckPolicy(c, i, selection, false)
	require.NoError(t, e)
	group, e := nextCreateRequired(c, i, selection, str(policy, "fingerprint"))
	require.NoError(t, e)
	command, e := checkBackground(h, ctx, tx, h.nextID)
	require.NoError(t, e)
	require.NoError(t, checkAssume(command, lead, 1))
	require.NotNil(t, command.mine(i, "L"))
	command.condition = "X1"
	eligible, e := nextCheckEligibility(command, group, connection)
	require.NoError(t, e)
	revision, e := nextBindRequired(command, i, group, connection, str(eligible, "fingerprint"))
	require.NoError(t, e)
	require.EqualValues(t, 2, revision)
	require.NoError(t, tx.Commit(ctx))
	return group
}

func CheckRestoreFenceLab(t *testing.T, h *Handler, run string, issued bool) {
	t.Helper()
	require.True(t, strings.HasSuffix(h.pool.Config().ConnConfig.Database, "_checks_test"))
	ctx := t.Context()
	tx, e := h.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	require.NoError(t, e)
	defer tx.Rollback(context.Background())
	var lease int64
	require.NoError(t, tx.QueryRow(ctx, "SELECT lease_generation FROM work_regression_runs WHERE id=$1 AND cleared_at IS NULL", run).Scan(&lease))
	require.NoError(t, nextCheckRestore(ctx, tx))
	var fenced, stopped, closed, permit, detached, cleared bool
	var reserved, used int
	var state string
	require.NoError(t, tx.QueryRow(ctx, `SELECT r.lease_generation>$2 AND r.lease_until IS NULL AND NOT r.applicable AND r.superseded_at IS NOT NULL,
 r.stop_requested_at IS NOT NULL,r.cleared_at IS NOT NULL,r.permitted_at IS NOT NULL,x.detached_at IS NOT NULL,x.cleared_at IS NOT NULL,b.reserved,b.used,r.status
 FROM work_regression_runs r JOIN work_regression_budgets b ON b.group_id=r.group_id
 JOIN work_regression_custody x ON r.business_key=x.business_key JOIN work_check_groups g ON g.id=r.group_id
 WHERE r.id=$1 AND g.connection_ref IS NULL AND g.binding_digest IS NULL`, run, lease).Scan(&fenced, &stopped, &closed, &permit, &detached, &cleared, &reserved, &used, &state))
	require.True(t, fenced && stopped)
	require.Equal(t, !issued, closed)
	require.Equal(t, !issued, cleared)
	require.Equal(t, issued, permit)
	require.False(t, detached)
	require.Zero(t, used)
	if issued {
		require.Equal(t, 1, reserved)
		require.Equal(t, "stop_requested", state)
	} else {
		require.Zero(t, reserved)
		require.Equal(t, "canceled", state)
	}
	require.NoError(t, nextCheckRestore(ctx, tx))
	var active int
	require.NoError(t, tx.QueryRow(ctx, `SELECT count(*) FROM work_check_connections WHERE revoked_at IS NULL OR credential_ref IS NOT NULL`).Scan(&active))
	require.Zero(t, active)
	require.NoError(t, tx.Rollback(ctx))
}

func SeedLegacyRegressionCustodyLab(t *testing.T, h *Handler, provider string) {
	t.Helper()
	require.True(t, strings.HasSuffix(h.pool.Config().ConnConfig.Database, "_checks_test"))
	ctx := t.Context()
	tx, e := h.pool.Begin(ctx)
	require.NoError(t, e)
	defer tx.Rollback(context.Background())
	c, e := checkBackground(h, ctx, tx, h.nextID)
	require.NoError(t, e)
	require.NoError(t, c.loadNextPolicy())
	require.True(t, c.nextState.synthetic)
	cat, e := checkCatalogLoad(c.cfg)
	require.NoError(t, e)
	svc := cat.services[provider]
	require.NotNil(t, svc)
	require.True(t, strings.HasPrefix(str(svc, "endpoint"), "http://127.0.0.1:"))
	old := c.digest("regression.custody", checkSubset(svc, "provider_ref", "endpoint", "custody_env", "admission_ref"))
	_, e = tx.Exec(ctx, `INSERT INTO work_regression_custody(business_key,provider_ref,authority_ref,detached_at)
SELECT gen_random_uuid()::text,$1,$2,clock_timestamp() FROM generate_series(1,5)`, provider, old)
	require.NoError(t, e)
	require.NoError(t, tx.Commit(ctx))
}
