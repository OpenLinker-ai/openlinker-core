package agent_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/agent"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
)

func TestOwnerSettingsFieldFollowsItsSwitch(t *testing.T) {
	pool := setupTestDB(t)
	ctx := context.Background()
	ownerID := insertCreator(t, pool)
	on := agent.NewService(pool, &config.Config{AgentPresenceEnabled: true})
	off := agent.NewService(pool, &config.Config{})
	created, err := on.CreateAgent(ctx, ownerID, validCreateReq(freshSlug("owner-settings")))
	require.NoError(t, err)
	agentID := uuid.MustParse(created.ID)
	seconds := int32(900)
	request := &agent.UpdateOwnerSettingsRequest{OfflineWaitSeconds: &seconds}
	stored := func() int {
		var count int
		require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM agent_owner_settings WHERE agent_id = $1`, agentID).Scan(&count))
		return count
	}
	requireStatus := func(err error, status int) {
		t.Helper()
		var httpErr *httpx.HTTPError
		require.True(t, errors.As(err, &httpErr), "error = %v", err)
		require.Equal(t, status, httpErr.Status)
	}

	_, err = off.UpdateOwnerSettings(ctx, agentID, ownerID, request)
	requireStatus(err, 403)
	require.Zero(t, stored(), "a field whose switch is off must not be written")
	hidden, err := off.GetOwnerSettings(ctx, agentID, ownerID)
	require.NoError(t, err)
	require.Nil(t, hidden.OfflineWaitSeconds, "a field whose switch is off is not reported")

	updated, err := on.UpdateOwnerSettings(ctx, agentID, ownerID, request)
	require.NoError(t, err)
	require.EqualValues(t, 900, *updated.OfflineWaitSeconds)
	require.Equal(t, 1, stored())

	_, err = off.UpdateOwnerSettings(ctx, agentID, ownerID, request)
	requireStatus(err, 403)
	hidden, err = off.GetOwnerSettings(ctx, agentID, ownerID)
	require.NoError(t, err)
	require.Nil(t, hidden.OfflineWaitSeconds)
	require.Equal(t, 1, stored(), "switching off keeps the stored value")

	_, err = on.UpdateOwnerSettings(ctx, agentID, ownerID, &agent.UpdateOwnerSettingsRequest{})
	requireStatus(err, 422)
	_, err = on.UpdateOwnerSettings(ctx, agentID, ownerID, nil)
	requireStatus(err, 422)
	stranger := insertCreator(t, pool)
	_, err = on.UpdateOwnerSettings(ctx, agentID, stranger, request)
	requireStatus(err, 404)
	_, err = on.GetOwnerSettings(ctx, agentID, stranger)
	requireStatus(err, 404)
	_, err = off.UpdateOwnerSettings(ctx, agentID, stranger, request)
	requireStatus(err, 404)
}
