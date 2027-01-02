package config

import (
	"github.com/stretchr/testify/require"
	"testing"
)

func TestCollaborationSwitches(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://example.invalid/db")
	t.Setenv("JWT_SECRET", "test-test")
	for _, key := range []string{"AGENT_SHARING_MODE", "WORK_ITEMS_MODE", "WORK_EXTENSIONS", "WORK_SOURCES_ENABLED", "WORK_P1_SOURCES_ENABLED", "WORK_NOTICES_ENABLED"} {
		unsetEnv(t, key)
	}
	cfg, e := Load()
	require.NoError(t, e)
	require.False(t, cfg.SharedPhaseEndpointsEnabled())
	require.Equal(t, "off", cfg.WorkItemsMode)
	require.Equal(t, "off", cfg.AgentSharingMode)
	require.False(t, cfg.WorkSourcesEnabled || cfg.WorkNoticesEnabled || cfg.WorkP1SourcesEnabled)
	for _, bad := range []struct{ k, v string }{{"AGENT_SHARING_MODE", "blocked"}, {"WORK_ITEMS_MODE", "enabled"}, {"WORK_EXTENSIONS", "typo:on"}, {"WORK_EXTENSIONS", "parts:bad"}, {"WORK_EXTENSIONS", "parts:on,parts:disabled"}, {"WORK_P1_SOURCES_ENABLED", "true"}} {
		t.Run(bad.k+bad.v, func(t *testing.T) { t.Setenv(bad.k, bad.v); _, err := Load(); require.Error(t, err) })
	}
	t.Setenv("AGENT_SHARING_MODE", "on")
	t.Setenv("WORK_ITEMS_MODE", "on")
	t.Setenv("WORK_SOURCES_ENABLED", "true")
	t.Setenv("WORK_P1_SOURCES_ENABLED", "true")
	t.Setenv("WORK_EXTENSIONS", "parts:on,files:finishing")
	cfg, e = Load()
	require.NoError(t, e)
	require.True(t, cfg.SharedPhaseEndpointsEnabled())
	require.False(t, cfg.AgentPresenceOn())
	require.Equal(t, "finishing", cfg.WorkExtension("files"))
	require.Equal(t, "disabled", cfg.WorkExtension("plans"))
}

func TestCollaborationRequiresSessionsForActiveFlows(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://example.invalid/db")
	t.Setenv("JWT_SECRET", "test-test")
	t.Setenv("WORK_ITEMS_MODE", "on")
	for _, pair := range []struct {
		value string
		valid bool
	}{
		{"flows:on", false}, {"sessions:disabled,flows:on", false},
		{"flows:on,sessions:finishing", false}, {"flows:finishing", true},
		{"flows:on,sessions:on", true}, {"sessions:on", true},
	} {
		t.Run(pair.value, func(t *testing.T) {
			t.Setenv("WORK_EXTENSIONS", pair.value)
			_, err := Load()
			if pair.valid {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "sessions:on")
			}
		})
	}
}

func TestCollaborationAdminValidation(t *testing.T) {
	for _, tc := range []struct {
		extensions string
		valid      bool
	}{
		{"plans:on", true}, {"plans:finishing", true}, {"plans:disabled", true},
		{"plans:on,plans:disabled", false}, {"plans:on,misspelled:on", false},
		{"plans:on,flows:on", false}, {"plans:on,sessions:on,flows:on", true},
		{"plans:on,", false}, {"plans:ON", false}, {" plans:on", false},
	} {
		t.Run(tc.extensions, func(t *testing.T) {
			cfg := &Config{AgentSharingMode: "off", WorkItemsMode: "on", WorkExtensions: tc.extensions}
			err := cfg.ValidateCollaboration()
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestCollaborationOffRequiresEverySwitchOff(t *testing.T) {
	var missing *Config
	require.False(t, missing.CollaborationOff())
	for name, cfg := range map[string]Config{
		"unset":                {},
		"explicit":             {AgentSharingMode: "off", WorkItemsMode: "off"},
		"disabled features":    {WorkExtensions: "files:disabled", WorkNextFeatures: "desk:disabled"},
		"names without switch": {WorkPilotUsers: "*", WorkNextPilotUsers: "*", WorkBindingSecret: "synthetic"},
		"other switches":       {AgentPresenceEnabled: true},
	} {
		require.True(t, cfg.CollaborationOff(), name)
	}
	for name, cfg := range map[string]Config{
		"sharing on":         {AgentSharingMode: "on"},
		"sharing drain":      {AgentSharingMode: "drain"},
		"items on":           {WorkItemsMode: "on"},
		"items drain":        {WorkItemsMode: "drain"},
		"items blocked":      {WorkItemsMode: "blocked"},
		"sources":            {WorkSourcesEnabled: true},
		"shared sources":     {WorkP1SourcesEnabled: true},
		"notices":            {WorkNoticesEnabled: true},
		"interactions":       {WorkExtensions: "interactions:on"},
		"finishing feature":  {WorkExtensions: "files:disabled,plans:finishing"},
		"desk":               {WorkNextFeatures: "desk:on"},
		"finishing desk":     {WorkNextFeatures: "desk:finishing"},
		"batch delegation":   {WorkDeploymentID: "4bd60f02-2ad5-4f5b-9f6c-6c2c5f0f4a11"},
		"unrecognized value": {WorkItemsMode: "enabled"},
	} {
		require.False(t, cfg.CollaborationOff(), name)
	}
}
