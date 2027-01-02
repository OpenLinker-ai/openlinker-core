package coreapi

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/discovery"
)

func TestWorkDiscoveryTracksCurrentAuthorityAndLocalCeiling(t *testing.T) {
	url := os.Getenv("WORK_DISCOVERY_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("requires dedicated local migrated WORK_DISCOVERY_TEST_DATABASE_URL")
	}
	ctx := t.Context()
	pool, err := pgxpool.New(ctx, url)
	require.NoError(t, err)
	defer pool.Close()
	cfg, err := loadAgentPresenceConfig(t, "false", true)
	require.NoError(t, err)
	cfg.AgentSharingMode = "on"
	cfg.WorkItemsMode = "on"
	cfg.WorkBindingSecret = uuid.NewString()
	cfg.WorkExtensions = "files:finishing,parts:on"
	cfg.WorkNoticesEnabled = true
	cfg.WorkSourcesEnabled = true
	require.NoError(t, collaboration.BackfillAccounts(ctx, pool))
	require.NoError(t, collaboration.ChangeMode(ctx, pool, cfg))
	life, stop := context.WithCancel(ctx)
	stop()
	server := echo.New()
	Register(life, server, pool, cfg, Options{})
	get := func() discovery.ManifestFeatures {
		rec := httptest.NewRecorder()
		server.ServeHTTP(rec, httptest.NewRequest("GET", "/.well-known/openlinker.json", nil))
		require.Equal(t, 200, rec.Code)
		require.Contains(t, rec.Header().Get("Cache-Control"), "no-store")
		var m discovery.OpenLinkerManifest
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &m))
		return m.Features
	}
	first := get()
	require.Equal(t, "on", first.WorkItems)
	require.True(t, first.WorkNotices && first.WorkSources)
	change := *cfg
	change.WorkExtensions = "files:on,parts:finishing,flows:on"
	change.WorkNoticesEnabled = false
	require.Error(t, collaboration.ChangeMode(ctx, pool, &change))
	require.Equal(t, first, get())
	change.WorkExtensions += ",sessions:on"
	require.NoError(t, collaboration.ChangeMode(ctx, pool, &change))
	limited := get()
	require.Equal(t, map[string]string{"files": "finishing", "parts": "finishing"}, limited.WorkExtensions)
	require.False(t, limited.WorkNotices)
	change.WorkItemsMode = "drain"
	require.NoError(t, collaboration.ChangeMode(ctx, pool, &change))
	drained := get()
	require.Equal(t, "drain", drained.WorkItems)
	require.False(t, drained.WorkSources)
	change.WorkItemsMode = "blocked"
	require.NoError(t, collaboration.ChangeMode(ctx, pool, &change))
	blocked := get()
	require.NotEqual(t, "on", blocked.WorkItems)
	require.Empty(t, blocked.WorkExtensions)
	require.Equal(t, "on", blocked.AgentSharing)
	change.WorkItemsMode = "drain"
	require.NoError(t, collaboration.ChangeMode(ctx, pool, &change))
	require.NoError(t, collaboration.ChangeMode(ctx, pool, cfg))
	require.Equal(t, first, get())
	cfg.WorkDeploymentID = uuid.NewString()
	require.Empty(t, get().WorkExtensions)
	require.NotEqual(t, "on", get().WorkItems)
}

func TestInteractionOnlyDiscoveryTracksAuthority(t *testing.T) {
	url := os.Getenv("WORK_DISCOVERY_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("requires dedicated local migrated WORK_DISCOVERY_TEST_DATABASE_URL")
	}
	ctx := t.Context()
	pool, err := pgxpool.New(ctx, url)
	require.NoError(t, err)
	defer pool.Close()
	cfg, err := loadAgentPresenceConfig(t, "false", true)
	require.NoError(t, err)
	cfg.WorkItemsMode = "off"
	cfg.AgentSharingMode = "off"
	cfg.WorkExtensions = "interactions:on,files:on"
	require.NoError(t, collaboration.BackfillAccounts(ctx, pool))
	var current string
	require.NoError(t, pool.QueryRow(ctx, "SELECT mode FROM work_mode WHERE singleton").Scan(&current))
	if current != "off" {
		drain := *cfg
		drain.WorkItemsMode = "drain"
		drain.WorkBindingSecret = uuid.NewString()
		require.NoError(t, collaboration.ChangeMode(ctx, pool, &drain))
	}
	require.NoError(t, collaboration.ChangeMode(ctx, pool, cfg))
	life, stop := context.WithCancel(ctx)
	stop()
	e := echo.New()
	Register(life, e, pool, cfg, Options{})
	read := func() map[string]string {
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, httptest.NewRequest("GET", "/.well-known/openlinker.json", nil))
		require.Equal(t, 200, rec.Code)
		require.Contains(t, rec.Header().Get("Cache-Control"), "no-store")
		var m discovery.OpenLinkerManifest
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &m))
		require.Empty(t, m.Features.WorkItems)
		require.Empty(t, m.Features.AgentSharing)
		return m.Features.WorkExtensions
	}
	require.Equal(t, map[string]string{"interactions": "on"}, read())
	change := *cfg
	change.WorkExtensions = "interactions:finishing"
	require.NoError(t, collaboration.ChangeMode(ctx, pool, &change))
	require.Equal(t, map[string]string{"interactions": "finishing"}, read())
	change.WorkExtensions = ""
	require.NoError(t, collaboration.ChangeMode(ctx, pool, &change))
	require.Empty(t, read())
	require.NoError(t, collaboration.ChangeMode(ctx, pool, cfg))
	cfg.WorkExtensions = "interactions:finishing"
	require.Equal(t, map[string]string{"interactions": "finishing"}, read())
	cfg.WorkDeploymentID = uuid.NewString()
	require.Empty(t, read())
}
