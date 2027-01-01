package config

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestNextConfiguration(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://example.invalid/db")
	t.Setenv("JWT_SECRET", uuid.NewString())
	t.Setenv("WORK_ITEMS_MODE", "on")
	t.Setenv("WORK_PILOT_USERS", "*")
	t.Setenv("WORK_BINDING_SECRET", uuid.NewString())
	t.Setenv("WORK_NEXT_PILOT_USERS", "*")
	t.Setenv("WORK_NEXT_FEATURES", "desk:on,handover:on,tracking:on,annotations:finishing")
	for _, name := range []string{"WORK_PUSH_GENERATION", "WORK_LOGIN_ALLOWED_ORIGINS", "PUBLIC_CORE_WEB_URL"} {
		unsetEnv(t, name)
	}
	_, err := Load()
	require.NoError(t, err)
	u := uuid.NewString()
	for _, pair := range [][2]string{
		{"WORK_NEXT_FEATURES", "deks:on"}, {"WORK_NEXT_FEATURES", "desk:ON"}, {"WORK_NEXT_FEATURES", "desk:drain"}, {"WORK_NEXT_FEATURES", "desk:on,desk:disabled"}, {"WORK_NEXT_FEATURES", "tracking:on"}, {"WORK_NEXT_FEATURES", "desk:on,regression:on"}, {"WORK_NEXT_FEATURES", "desk:on,snapshots:on,proposal_files:on"}, {"WORK_NEXT_FEATURES", "desk:on,unknown:disabled"}, {"WORK_NEXT_FEATURES", "desk:on,"},
		{"WORK_NEXT_PILOT_USERS", ""}, {"WORK_NEXT_PILOT_USERS", "*," + u}, {"WORK_NEXT_PILOT_USERS", uuid.Nil.String()}, {"WORK_NEXT_PILOT_USERS", u + "," + u}, {"WORK_NEXT_PILOT_USERS", "invalid"}, {"WORK_PUSH_GENERATION", "-1"}, {"WORK_EXTENSIONS", "desk:on"},
	} {
		t.Run(pair[0]+"_"+pair[1], func(t *testing.T) {
			t.Setenv(pair[0], pair[1])
			_, err := Load()
			require.Error(t, err)
		})
	}
	t.Setenv("PUBLIC_CORE_WEB_URL", "https://self.example.test")
	cfg, err := Load()
	require.NoError(t, err)
	require.Equal(t, "https://self.example.test", cfg.WorkLoginAllowedOrigins)
	require.Equal(t, "on", cfg.WorkNextFeature("desk"))
	require.Equal(t, "disabled", cfg.WorkNextFeature("fresh_sessions"))
	require.Equal(t, "disabled", cfg.WorkExtension("desk"))
	t.Setenv("WORK_LOGIN_ALLOWED_ORIGINS", "https://different.example.test")
	cfg, err = Load()
	require.NoError(t, err)
	require.Equal(t, "https://different.example.test", cfg.WorkLoginAllowedOrigins)
	t.Setenv("WORK_NEXT_FEATURES", "")
	t.Setenv("WORK_NEXT_PILOT_USERS", "")
	cfg, err = Load()
	require.NoError(t, err)
	require.Equal(t, "disabled", cfg.WorkNextFeature("desk"))
}
